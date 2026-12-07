"""Gold 삭제 벡터 시험: 하루 칸을 매분 MERGE할 때 쓰는 바이트를 삭제 벡터 끔/켬으로 비교(T-023).

운영 표는 읽기만 한다. 실제 하루치 캔들을 시험 경로 두 곳에 복사하고, 운영 스트림처럼 매분
'직전 분 값이 바뀜(늦은 체결) + 새 분 추가'를 gold_stream.merge로 되풀이한다.
끝나면 두 표의 내용이 같은지 보고 시험 경로를 지운다.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, "/app/pipelines")
import gold_stream as gs  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

UTC = timezone.utc
KEYS = ["market", "minute_start"]
# 늦은 데이터로 바뀐다고 볼 칸(표마다)
COL = {"fact_candle_1m": "vwap", "fact_orderbook_1m": "spread_bps_avg"}


def added_bytes(spark, path: str, version: int) -> tuple[int, int, int]:
    """그 버전 커밋이 더한 파일 바이트·파일 수·삭제 벡터 수."""
    log = spark.read.json(f"{path}/_delta_log/{version:020d}.json")
    if "add" not in log.columns:
        return 0, 0, 0
    adds = log.where("add IS NOT NULL").select("add.*")
    dv = adds.where("deletionVector IS NOT NULL").count() if "deletionVector" in adds.columns else 0
    row = adds.agg(F.sum("size"), F.count("*")).first()
    return int(row[0] or 0), int(row[1]), dv


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--date", type=date.fromisoformat, required=True, help="복사할 끝난 UTC 날짜")
    ap.add_argument("--minutes", type=int, default=20)
    ap.add_argument("--table", default="fact_candle_1m", choices=sorted(COL))
    ap.add_argument("--out", default="hdfs://upbit/tmp/gold_dv")
    a = ap.parse_args()
    spark = SparkSession.builder.appName("gold-dv-cases").getOrCreate()
    try:
        return run(spark, a)
    finally:
        cleanup(spark, a.out)


def run(spark, a):
    day = a.date
    end = datetime(day.year, day.month, day.day, tzinfo=UTC) + timedelta(days=1)
    first = end - timedelta(minutes=a.minutes)
    src = gs.gold(spark, a.lake, a.table).where(F.col("event_date") == F.lit(day))
    names = src.columns
    base = src.where(F.col("minute_start") < F.lit(first))
    tail = src.where(F.col("minute_start") >= F.lit(first - timedelta(minutes=1))).cache()
    print(f"base rows {base.count()}, replay minutes {a.minutes}", flush=True)

    result, fails = {}, []
    for mode in ("off", "on"):
        lake = f"{a.out}/{mode}"
        path = gs.gold_path(lake, a.table)
        # 운영 Gold처럼 날짜 칸, 그날 칸은 파일 하나
        base.coalesce(1).write.format("delta").partitionBy("event_date").mode("overwrite").save(
            path
        )
        spark.sql(
            f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES "
            f"('delta.enableDeletionVectors' = '{'true' if mode == 'on' else 'false'}')"
        )
        per = []
        for i in range(a.minutes):
            m = first + timedelta(minutes=i)
            prev = m - timedelta(minutes=1)
            # 직전 분은 늦은 체결로 vwap가 조금 바뀌었다고 보고, 새 분은 원래 값 그대로 더함
            changed = tail.where(F.col("minute_start") == F.lit(prev)).withColumn(
                COL[a.table], F.col(COL[a.table]) + F.lit(0.00000001)
            )
            new = tail.where(F.col("minute_start") == F.lit(m))
            df = changed.unionByName(new)
            span = (
                f"t.event_date = DATE'{day}' AND t.minute_start >= timestamp_seconds("
                f"{int(prev.timestamp())}) AND t.minute_start < timestamp_seconds("
                f"{int((m + timedelta(minutes=1)).timestamp())})"
            )
            t0 = time.time()
            gs.merge(spark, df, a.table, lake, names, KEYS, span)
            secs = time.time() - t0
            ver = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["version"]
            b, n, dv = added_bytes(spark, path, ver)
            per.append({"secs": round(secs, 2), "bytes": b, "files": n, "dv": dv})
        tot = sum(p["bytes"] for p in per)
        result[mode] = {
            "merge_bytes_total": tot,
            "merge_bytes_avg": tot // a.minutes,
            "merge_secs_avg": round(sum(p["secs"] for p in per) / a.minutes, 2),
            "files_added": sum(p["files"] for p in per),
            "dv_added": sum(p["dv"] for p in per),
            "per": per,
        }
        print(mode, json.dumps({k: v for k, v in result[mode].items() if k != "per"}), flush=True)

    def digest(mode):
        df = gs.gold(spark, f"{a.out}/{mode}", a.table)
        cols = [F.col(c).cast("string") for c in names]
        # 해시 합이 long을 넘으므로(ANSI) 소수로 더함
        h = F.xxhash64(*cols).cast("decimal(38,0)")
        return df.count(), df.select(F.sum(h)).first()[0]

    off, on = digest("off"), digest("on")
    ok_same = off == on
    print("PASS" if ok_same else "FAIL", "두 표 내용 같음", off, on, flush=True)
    if not ok_same:
        fails.append("same")
    ok_dv = result["on"]["dv_added"] > 0 and result["off"]["dv_added"] == 0
    print("PASS" if ok_dv else "FAIL", "삭제 벡터는 켠 표에서만 생김", flush=True)
    if not ok_dv:
        fails.append("dv")
    ratio = result["on"]["merge_bytes_total"] / max(1, result["off"]["merge_bytes_total"])
    print(
        "RESULT",
        json.dumps(
            {
                "ratio_on_off": round(ratio, 4),
                **{m: {k: v for k, v in r.items() if k != "per"} for m, r in result.items()},
            }
        ),
        flush=True,
    )
    return 1 if fails else 0


def cleanup(spark, out):
    fs = spark._jvm.org.apache.hadoop.fs
    fs.FileSystem.get(spark._jvm.java.net.URI(out), spark._jsc.hadoopConfiguration()).delete(
        fs.Path(out), True
    )
    print("cleanup", out, flush=True)


if __name__ == "__main__":
    sys.exit(main())
