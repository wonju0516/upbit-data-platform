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

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.appName("upbit-silver-check").getOrCreate()
    dic = ss.read_dictionary(a.contracts)
    fails = 0

    def say(ok: bool, *msg) -> None:
        nonlocal fails
        fails += not ok
        print("PASS" if ok else "FAIL", *msg, flush=True)

    def load(name: str):
        return spark.read.format("delta").load(f"{a.lake}/delta/silver/{name}")

    def mark(df, names):
        h = F.xxhash64(*names).cast("decimal(38,0)")
        r = df.select(h.alias("h")).agg(F.count("*"), F.sum("h")).first()
        return r[0], r[1]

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
            spark.read.format("delta")
            .load(f"{a.source or a.lake}/delta/bronze/{bronze}")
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
            done = st.mark_duplicates(fn(b), t)
            names = [c["column"] for c in dic[t]]
            x, y = (
                mark(done.where("_status='ok'").select(*names), names),
                mark(parts["silver"], names),
            )
            say(x == y, t, f"다시 계산 = 저장된 값: {x} / {y}")
            for s, df in st.side_tables(done, t, bronze).items():
                names = [c["column"] for c in dic[s]]
                x, y = mark(df, names), mark(parts[s[7:]], names)
                say(x == y, t, f"다시 계산 = 저장된 값 {s}: {x} / {y}")
    print("Silver 검사:", "FAIL" if fails else "PASS")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
