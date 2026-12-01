"""Silver 검사: 실제로 쓴 표가 Bronze와 맞는지 본다 (G-010, M-002, M-011, M-019).

처리한 곳까지(칸마다 네 표의 최대 오프셋)를 Bronze에서 잘라 비교한다.
- 건수 대사: Bronze = Silver + 중복 + 격리 + 제외, 위치(칸·오프셋)가 겹치거나 빠지지 않음
- 키 유일
- --recompute: 잘라 낸 Bronze를 한꺼번에 다시 계산한 결과와 모든 칸이 같은지
"""

from __future__ import annotations

import argparse
import sys

import silver_stream as ss
import silver_transform as st


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--source", default="")
    ap.add_argument("--contracts", default="/app/contracts")
    ap.add_argument("--tables", default=",".join(st.TRANSFORMS))
    ap.add_argument("--recompute", action="store_true")
    a = ap.parse_args()

    from pyspark import StorageLevel
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.appName("upbit-silver-check").getOrCreate()
    dic = ss.read_dictionary(a.contracts)
    fails = 0

    def say(ok: bool, *msg) -> None:
        nonlocal fails
        fails += not ok
        print("PASS" if ok else "FAIL", *msg, flush=True)

    def pinned(path: str):
        # 검사 도중 새 배치가 들어와도 세는 대상이 바뀌지 않게 버전을 고정한다
        v = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["version"]
        return spark.read.format("delta").option("versionAsOf", v).load(path)

    def load(name: str):
        return pinned(f"{a.lake}/delta/silver/{name}")

    def total(df):
        return tuple(df.agg(F.count("*"), F.sum(F.col("h").cast("decimal(38,0)"))).first())

    def mark(df, names):
        return total(df.select(F.xxhash64(*names).alias("h")))

    for t in a.tables.split(","):
        bronze, fn = st.TRANSFORMS[t]
        parts = {"silver": load(t)}
        for s in ss.SIDE:
            parts[s[7:]] = load(s).where(F.col("source_table") == bronze)
        n = {k: v.count() for k, v in parts.items()}
        pos = None
        for v in parts.values():
            p = v.select(*st.TRACE)
            pos = p if pos is None else pos.unionByName(p)
        end = pos.groupBy("src_partition").agg(F.max("src_offset").alias("end"))
        b = (
            pinned(f"{a.source or a.lake}/delta/bronze/{bronze}")
            .join(F.broadcast(end), F.col("kafka_partition") == F.col("src_partition"))
            .where("kafka_offset <= end")
            .drop("src_partition", "end")
        )
        n_b = b.count()
        n_u = pos.distinct().count()
        say(sum(n.values()) == n_b, t, f"건수 대사: Bronze {n_b} = {n}")
        say(n_u == n_b, t, f"위치 겹침·빠짐: 서로 다른 위치 {n_u}")
        keys = st.KEYS[t]
        dup = parts["silver"].groupBy(*keys).count().where("count > 1").count()
        say(dup == 0, t, f"키 유일: 중복 {dup}")
        if a.recompute:
            names = [c["column"] for c in dic[t]]
            # 원문은 한 번만 푼다: 모든 칸은 해시로 줄이고 키·위치와 함께 디스크에 둔 뒤 나눠 센다
            base = (
                fn(b)
                .select(
                    *dict.fromkeys([*keys, *st.TRACE, "producer_id", "_status", "_reason"]),
                    F.xxhash64(*sorted(names)).alias("_h"),
                )
                .withColumn("value_json", F.lit(""))
                .persist(StorageLevel.DISK_ONLY)
            )
            dups = st.side_tables(st.mark_duplicates(base, t), t, bronze)["silver_duplicate"]
            dups = dups.drop("raw_value").persist()
            src = F.lit(bronze).alias("source_table")
            ok = base.where("_status='ok'").join(F.broadcast(dups), st.TRACE, "left_anti")
            x = total(ok.select(F.col("_h").alias("h")))
            y = mark(parts["silver"], sorted(names))
            say(x == y, t, f"다시 계산 = 저장된 값 silver: {x} / {y}")
            want = {
                "duplicate": dups,
                "quarantine": base.where("_status='quarantine'").select(
                    src, F.col("_reason").alias("reason_code"), *st.TRACE
                ),
                "excluded": base.where("_status='excluded'").select(src, "producer_id", *st.TRACE),
            }
            for k, df in want.items():
                cols = sorted(df.columns)
                x, y = mark(df, cols), mark(parts[k], cols)
                say(x == y, t, f"다시 계산 = 저장된 값 {k}: {x} / {y}")
            raw = b.select(
                F.col("value_json"),
                F.col("kafka_topic").alias("src_topic"),
                F.col("kafka_partition").alias("src_partition"),
                F.col("kafka_offset").alias("src_offset"),
            )
            for k in ("duplicate", "quarantine", "excluded"):
                if n[k]:
                    side = parts[k].select(*st.TRACE, F.xxhash64("raw_value").alias("h"))
                    same = raw.join(F.broadcast(side), st.TRACE)
                    same = same.where(F.xxhash64("value_json") == F.col("h")).count()
                    say(same == n[k], t, f"빠진 행 원문 {k}: {same} / {n[k]}")
            dups.unpersist()
            base.unpersist()
    print("Silver 검사:", "FAIL" if fails else "PASS")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
