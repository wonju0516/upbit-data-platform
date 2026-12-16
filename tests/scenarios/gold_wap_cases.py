"""다시 계산 WAP 시험(notes/09 5절 5번): 망가진 결과가 운영 표에 안 들어가는지.

운영 표는 읽기만 한다. 운영 Gold 12월 D-1·D·D+1 칸과 dim_market을 시험 lake(hdfs /tmp)에 복사하고
Silver는 운영 것을 읽어 gold_stream.recompute_wap을 네 번 돌린다.
A 복사본 D 칸의 한 행을 틀리게 → publish, 그 행이 운영 값으로 돌아오고 다른 날은 그대로
B 바로 한 번 더 → same, 표 버전 그대로
C 임시 표에 같은 행을 하나 더 넣음 → refused(키 중복), 표 버전·D 칸 해시 그대로
D 임시 표의 한 행 trade_count를 +1 → refused(G-010), 표 버전·D 칸 해시 그대로
E 임시 표의 한 행 volume을 NULL로 → NOT NULL 제약이 쓰기를 막고 실패, 표 버전·D 칸 해시 그대로
F 임시 표의 한 행 high를 시가·종가보다 낮게 → refused(G-002 규칙), 표 버전·D 칸 해시 그대로
매번 임시 경로가 지워졌는지도 본다. 끝나면 시험 lake를 지운다.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date, timedelta

sys.path.insert(0, "/app/pipelines")

KEEP_PROPS = ("delta.enableDeletionVectors", "delta.deletedFileRetentionDuration")
META = ("revision", "computed_by")


def judge(r: dict) -> list:
    """(통과, 무엇). r은 시나리오가 모은 값. 순수 함수(단위 시험)."""
    return [
        (r["A"]["wap"] == "publish" and r["A"]["fixed"], "A 틀린 행을 고쳐 반영, 운영 값과 같음"),
        (r["A"]["others_same"], "A 다른 날·호가 칸 그대로"),
        (r["B"]["wap"] == "same" and r["B"]["version_same"], "B 바뀐 것 없으면 표를 안 건드림"),
        (r["C"]["wap"] == "refused" and "키 중복" in r["C"]["problems"], "C 키 중복을 거절"),
        (r["C"]["version_same"] and r["C"]["hash_same"], "C 거절 뒤 표 그대로"),
        (
            r["D"]["wap"] == "refused" and any("G-010" in p for p in r["D"]["problems"]),
            "D 체결 수 불일치를 거절",
        ),
        (r["D"]["version_same"] and r["D"]["hash_same"], "D 거절 뒤 표 그대로"),
        (r["E"]["wap"] == "error" and r["E"]["not_null"], "E 빈 값 쓰기를 NOT NULL이 막음"),
        (r["E"]["version_same"] and r["E"]["hash_same"], "E 막힌 뒤 표 그대로"),
        (
            r["F"]["wap"] == "refused" and any("고가" in p for p in r["F"]["problems"]),
            "F 고가가 시가·종가보다 낮은 행을 거절",
        ),
        (r["F"]["version_same"] and r["F"]["hash_same"], "F 거절 뒤 표 그대로"),
        (all(r[k]["staging_gone"] for k in "ABCDEF"), "매번 임시 경로를 지움"),
    ]


def main() -> int:
    import gold_stream as gs
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lake", required=True, help="운영 lake(읽기만)")
    ap.add_argument("--date", type=date.fromisoformat, required=True)
    ap.add_argument("--contracts", default="/contracts")
    a = ap.parse_args()
    out = f"hdfs://upbit/tmp/gold_wap_{int(time.time())}"
    day = a.date
    spark = SparkSession.builder.appName("gold-wap-cases").getOrCreate()
    dic = gs.ss.read_dictionary(a.contracts)
    gs.SOURCE[out] = a.lake
    hconf = spark._jsc.hadoopConfiguration()
    hpath = spark._jvm.org.apache.hadoop.fs.Path

    def hsum(t, d, skip=()):
        df = (
            spark.read.format("delta")
            .load(gs.gold_path(out, t))
            .where(F.col("event_date") == F.lit(d))
        )
        h = F.xxhash64(*sorted(c for c in df.columns if c not in skip)).cast("decimal(38,0)")
        return [str(x) for x in df.agg(F.count("*"), F.sum(h)).first()]

    def version():
        p = gs.gold_path(out, "fact_candle_1m")
        return spark.sql(f"DESCRIBE HISTORY delta.`{p}` LIMIT 1").first()["version"]

    def staging_gone():
        p = hpath(f"{out}/{gs.STAGING}")
        fs = p.getFileSystem(hconf)
        return not fs.exists(p) or len(fs.listStatus(p)) == 0

    days = [day - timedelta(days=1), day, day + timedelta(days=1)]
    r: dict = {"date": str(day), "out": out}
    checks: list = []
    try:
        gs.create_tables(spark, out, dic)
        for t in ("fact_candle_1m", "fact_orderbook_1m", "dim_market"):
            src = spark.read.format("delta").load(gs.gold_path(a.lake, t))
            if t != "dim_market":
                src = src.where(F.col("event_date").between(F.lit(days[0]), F.lit(days[-1])))
            src.write.format("delta").mode("overwrite").save(gs.gold_path(out, t))
            got = spark.sql(f"SHOW TBLPROPERTIES delta.`{gs.gold_path(a.lake, t)}`").collect()
            props = ", ".join(f"'{p[0]}' = '{p[1]}'" for p in got if p[0] in KEEP_PROPS)
            if props:
                spark.sql(f"ALTER TABLE delta.`{gs.gold_path(out, t)}` SET TBLPROPERTIES ({props})")
        path = gs.gold_path(out, "fact_candle_1m")
        others = {
            (t, str(d)): hsum(t, d)
            for t in ("fact_candle_1m", "fact_orderbook_1m")
            for d in days
            if (t, d) != ("fact_candle_1m", day)
        }
        prod = hsum("fact_candle_1m", day, META)
        one = (
            spark.read.format("delta").load(path)
            .where((F.col("event_date") == F.lit(day)) & (F.col("trade_count") > 0))
            .orderBy("market", "minute_start").select("market", "minute_start").first()
        )  # fmt: skip
        key = (
            f"market = '{one.market}' AND minute_start = "
            f"timestamp_seconds({int(gs.utc(one.minute_start).timestamp())})"
        )
        spark.sql(
            f"UPDATE delta.`{path}` SET close = close + 1 WHERE event_date = DATE'{day}' AND {key}"
        )
        r["broken"] = [one.market, str(one.minute_start)]

        def run(name, hook=None):
            v0, h0 = version(), hsum("fact_candle_1m", day)
            try:
                res = gs.recompute_wap(spark, "fact_candle_1m", out, dic, day, name, hook)
            except Exception as e:  # E: 제약이 막으면 예외로 끝나야 한다
                msg = str(e)
                res = {"wap": "error", "not_null": "NOT_NULL" in msg or "NOT NULL" in msg,
                       "error": msg[:300]}  # fmt: skip
            r[name] = {
                **res,
                "version_same": version() == v0,
                "hash_same": hsum("fact_candle_1m", day) == h0,
                "staging_gone": staging_gone(),
            }

        run("A")
        r["A"]["fixed"] = hsum("fact_candle_1m", day, META) == prod
        r["A"]["others_same"] = all(
            hsum(t, date.fromisoformat(d)) == h for (t, d), h in others.items()
        )
        run("B")

        def dup(sp):
            df = spark.read.format("delta").load(sp)
            df.where(F.col("event_date") == F.lit(day)).limit(1).write.format("delta").mode(
                "append"
            ).save(sp)

        def bump(sp):
            spark.sql(f"UPDATE delta.`{sp}` SET trade_count = trade_count + 1 WHERE {key}")

        def null(sp):
            spark.sql(f"UPDATE delta.`{sp}` SET volume = NULL WHERE {key}")

        def low_high(sp):
            spark.sql(f"UPDATE delta.`{sp}` SET high = least(open, close) - 1 WHERE {key}")

        run("C", dup)
        run("D", bump)
        run("E", null)
        run("F", low_high)
        checks = judge(r)
    finally:
        p = hpath(out)
        p.getFileSystem(hconf).delete(p, True)
    print("RESULT " + json.dumps(r, default=str, ensure_ascii=False), flush=True)
    for ok, what in checks:
        print("PASS" if ok else "FAIL", what, flush=True)
    return 0 if checks and all(ok for ok, _ in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
