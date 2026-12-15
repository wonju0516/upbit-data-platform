"""일일 배치 다시 쓰기의 멱등성 시험(notes/09 5절 4번): gold_recompute·compact_gold를 두 번.

운영 표는 읽기만 한다. 운영 Gold의 D-1·D·D+1 칸(캔들·호가)과 차원 표를 시험 경로(hdfs /tmp)에
복사하고, Silver는 운영 것을 읽어(--source와 같음) D를 날짜 단위로 두 번 다시 계산한다. 이어 D 칸을
OPTIMIZE(compact_gold와 같은 WHERE)로 두 번 합친다. 통과 기준:
- 복사본 D 칸의 한 행 값을 일부러 틀리게 바꾸고 작은 파일 여러 개로 써 둔다
  (시험이 실제로 일하는지 보려고)
- 첫 다시 계산이 그 행을 고쳐 D 칸이 운영 값과 같아짐(고친 행 1 이상)
- 두 번째 다시 계산은 넣기·고치기·지우기 0행, 칸별 내용 해시가 첫 번째 뒤와 같음
- D-1·D+1 칸과 호가 표는 처음 복사한 해시 그대로
- 첫 합치기는 파일을 실제로 합치고, 두 번째 합치기는 지우고 더한 파일 0, 전후 해시 같음
끝나면 시험 경로를 지운다. 첫 다시 계산이 운영 복사본을 얼마나 바꿨는지(운영 Gold가 Silver와 다른
정도)는 참고로만 낸다.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date, datetime, timedelta, timezone

# Spark·gold_stream은 실행할 때만 읽는다: 단위 시험(judge)은 Spark 없이 돈다
sys.path.insert(0, "/app/pipelines")

UTC = timezone.utc
FACT_TABLES = ("fact_candle_1m", "fact_orderbook_1m")
KEEP_PROPS = ("delta.enableDeletionVectors", "delta.deletedFileRetentionDuration")
MERGE_COUNTS = ("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted")


def day_hash(spark, path: str, day: date, skip=()) -> list:
    """그 날 칸의 (행 수, 칸 xxhash64 합). compact.py --verify와 같은 방식. skip 칸은 뺀다."""
    from pyspark.sql import functions as F

    df = spark.read.format("delta").load(path).where(F.col("event_date") == F.lit(day))
    h = F.xxhash64(*sorted(c for c in df.columns if c not in skip)).cast("decimal(38,0)")
    n, s = df.agg(F.count("*"), F.sum(h)).first()
    return [int(n), str(s)]


def hashes(spark, lake: str, days) -> dict:
    import gold_stream as gs

    return {
        f"{t}/{d}": day_hash(spark, gs.gold_path(lake, t), d) for t in FACT_TABLES for d in days
    }


def last_metrics(spark, path: str) -> dict:
    r = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()
    m = r["operationMetrics"] or {}
    return {"version": r["version"], "operation": r["operation"], **{k: m.get(k) for k in m}}


def judge(
    h0: dict, h1: dict, h2: dict, m2: dict, day: date, o1: dict, o2: dict, oh: list,
    prod: list | None = None, m1: dict | None = None,
) -> list:  # fmt: skip
    """(통과, 무엇) 목록. 순수 함수(단위 시험).

    prod는 [운영 D 칸, 틀리게 바꾼 뒤, 첫 다시 계산 뒤]의 해시(revision·computed_by 뺌: 고친 행은
    G-007대로 revision이 올라 전체 해시는 달라진다). m1·m2는 다시 계산 뒤 마지막 커밋 기록. 바꿀
    것이 없으면 Delta가 커밋하지 않으므로, m2 버전이 m1과 같으면 두 번째는 0행이다.
    """
    d_key = f"fact_candle_1m/{day}"
    others = [k for k in h0 if k != d_key]
    m1 = m1 or {}
    second_committed = m2.get("version") != m1.get("version")
    changed2 = sum(int(m2.get(k) or 0) for k in MERGE_COUNTS) if second_committed else 0
    prod = prod or [None, None, None]
    return [
        (prod[1] != prod[0] and prod[2] == prod[0], "첫 다시 계산이 틀린 행을 운영 값으로 고침"),
        (int(m1.get("numTargetRowsUpdated") or 0) >= 1, "첫 다시 계산이 실제로 행을 고침"),
        (int(o1.get("numFilesRemoved") or 0) > 1, "첫 합치기는 실제로 파일을 합침"),
        (h2 == h1, "두 번째 다시 계산 뒤 모든 칸 해시가 첫 번째 뒤와 같음"),
        (changed2 == 0, "두 번째 다시 계산이 넣거나 고치거나 지운 행 0"),
        (all(h1[k] == h0[k] and h2[k] == h0[k] for k in others), "다른 날·호가 표 칸은 그대로"),
        (int(o2.get("numFilesRemoved") or 0) == 0 and int(o2.get("numFilesAdded") or 0) == 0,
         "두 번째 합치기는 바꾼 파일 0"),
        (oh[0] == oh[1] == oh[2], "합치기 전·첫째 뒤·둘째 뒤 D 칸 해시 같음"),
    ]  # fmt: skip


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lake", required=True, help="운영 lake(읽기만)")
    ap.add_argument("--date", type=date.fromisoformat, required=True, help="다시 계산할 UTC 날짜")
    ap.add_argument("--contracts", default="/contracts")
    ap.add_argument("--out", default="", help="시험 lake (기본 hdfs:///tmp/gold_idem_<시각>)")
    a = ap.parse_args()
    import gold_stream as gs
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    out = a.out or f"hdfs://upbit/tmp/gold_idem_{int(time.time())}"
    day = a.date
    days = [day - timedelta(days=1), day, day + timedelta(days=1)]
    spark = SparkSession.builder.appName("gold-idempotency-cases").getOrCreate()
    dic = gs.ss.read_dictionary(a.contracts)
    gs.SOURCE[out] = a.lake
    res: dict = {"date": str(day), "out": out}
    checks: list = []
    try:
        gs.create_tables(spark, out, dic)
        lo_d, hi_d = days[0], days[-1]
        for t in (*FACT_TABLES, "dim_market"):
            src = spark.read.format("delta").load(gs.gold_path(a.lake, t))
            if t in FACT_TABLES:
                src = src.where(F.col("event_date").between(F.lit(lo_d), F.lit(hi_d)))
            # 작은 파일 여러 개로: 첫 합치기가 실제로 일하게(운영도 스트림이 작은 파일을 만듦)
            src.repartition(16).write.format("delta").mode("overwrite").save(gs.gold_path(out, t))
            got = spark.sql(f"SHOW TBLPROPERTIES delta.`{gs.gold_path(a.lake, t)}`").collect()
            props = ", ".join(f"'{p[0]}' = '{p[1]}'" for p in got if p[0] in KEEP_PROPS)
            if props:
                spark.sql(f"ALTER TABLE delta.`{gs.gold_path(out, t)}` SET TBLPROPERTIES ({props})")
        path = gs.gold_path(out, "fact_candle_1m")
        prod = [day_hash(spark, path, day, gs.META)]
        # 한 행을 일부러 틀리게: 그날 거래가 있는 첫 분의 종가 + 1
        one = (
            spark.read.format("delta").load(path)
            .where((F.col("event_date") == F.lit(day)) & (F.col("trade_count") > 0))
            .orderBy("market", "minute_start").select("market", "minute_start").first()
        )  # fmt: skip
        spark.sql(
            f"UPDATE delta.`{path}` SET close = close + 1 WHERE event_date = DATE'{day}' "
            f"AND market = '{one.market}' AND minute_start = timestamp_seconds("
            f"{int(gs.utc(one.minute_start).timestamp())})"
        )
        res["broken"] = [one.market, str(one.minute_start)]
        prod.append(day_hash(spark, path, day, gs.META))
        h0 = hashes(spark, out, days)
        lo = datetime(day.year, day.month, day.day, tzinfo=UTC)
        runs = []
        for _ in range(2):
            t0 = time.time()
            gs.write_range(
                spark,
                "fact_candle_1m",
                out,
                dic,
                lo,
                lo + timedelta(days=1),
                "daily_recompute",
                True,
            )
            runs.append(
                {"secs": round(time.time() - t0, 1), **last_metrics(spark, path),
                 "hash": hashes(spark, out, days)}
            )  # fmt: skip
            if len(runs) == 1:
                prod.append(day_hash(spark, path, day, gs.META))
        where = f"event_date >= '{day}' AND event_date < '{day + timedelta(days=1)}'"
        oh, opt = [day_hash(spark, path, day)], []
        for _ in range(2):
            m = spark.sql(f"OPTIMIZE delta.`{path}` WHERE {where}").first()["metrics"]
            opt.append(
                {"numFilesRemoved": m["numFilesRemoved"], "numFilesAdded": m["numFilesAdded"]}
            )
            oh.append(day_hash(spark, path, day))
        checks = judge(
            h0, runs[0]["hash"], runs[1]["hash"], runs[1], day, opt[0], opt[1], oh, prod, runs[0]
        )
        res.update(
            prod=prod,
            before=h0,
            recompute=[{k: v for k, v in r.items() if k != "hash"} for r in runs],
            after1=runs[0]["hash"],
            after2=runs[1]["hash"],
            optimize=opt,
            optimize_hash=oh,
        )
    finally:
        hp = spark._jvm.org.apache.hadoop.fs.Path(out)
        hp.getFileSystem(spark._jsc.hadoopConfiguration()).delete(hp, True)
    print("RESULT " + json.dumps(res, default=str), flush=True)
    for ok, what in checks:
        print("PASS" if ok else "FAIL", what, flush=True)
    return 0 if checks and all(ok for ok, _ in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
