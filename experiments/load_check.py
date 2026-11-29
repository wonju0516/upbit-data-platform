"""부하 시험 확인: 시험용 Bronze의 빠짐·중복, 보낸 건수와 비교, 단계별 저장 지연.

    spark-submit ... /exp/load_check.py --stages '[{"stage":"5x","start_ms":..,"end_ms":..}, ...]'

저장 지연 = ingested_at(배치 시작) - kafka_ts. 1분마다 배치라 트리거 대기를 포함하고,
배치 처리 시간은 포함하지 않는다.
"""

from __future__ import annotations

import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--lake", default="hdfs://upbit/tmp/lt")
ap.add_argument("--stages", required=True)
a = ap.parse_args()
stages = json.loads(a.stages)
spark = SparkSession.builder.appName("load-check").getOrCreate()
for k in ("trade", "orderbook", "ticker"):
    d = spark.read.format("delta").load(f"{a.lake}/delta/bronze/bronze_{k}_raw")
    for r in (
        d.groupBy("kafka_partition")
        .agg(
            F.count("*").alias("n"),
            F.countDistinct("kafka_offset").alias("u"),
            F.min("kafka_offset").alias("lo"),
            F.max("kafka_offset").alias("hi"),
        )
        .orderBy("kafka_partition")
        .collect()
    ):
        ok = r.n == r.u == r.hi + 1 and r.lo == 0
        print("LOADCHECK", json.dumps([k, r.kafka_partition, r.n, r.n - r.u, r.hi + 1 - r.u, ok]))
    for s in stages:
        ms = F.unix_millis("kafka_ts")
        w = d.where(ms.between(s["start_ms"], s["end_ms"]))
        x = (
            w.select((F.unix_millis("ingested_at") - ms).alias("l"))
            .agg(F.count("*"), F.percentile_approx("l", [0.5, 0.95, 0.99]), F.max("l"))
            .first()
        )
        print("LOADLAT", json.dumps([s["stage"], k, x[0], x[1], x[2]]), flush=True)
