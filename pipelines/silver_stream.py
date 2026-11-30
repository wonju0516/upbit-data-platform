"""Silver 잡: Bronze 표를 이어 읽어 변환하고 Silver와 빠진 행 표에 쓴다 (docs/11 매핑규칙서).

배치 하나를 쓰는 순서는 ① 본 표 MERGE(없는 키만 넣음) ② 중복 ③ 격리 ④ 제외다.
어디서 죽어도 같은 배치를 다시 실행하면 같은 결과가 된다.
- 본 표: 이미 있는 키는 다시 들어가지 않는다.
- 중복: 본 표에 남은 행의 (칸, 오프셋)과 다른 행이라 다시 계산해도 같다.
- 빠진 행 표: Delta의 txnAppId·txnVersion으로 같은 배치를 한 번만 쓴다.
체크포인트를 지우고 처음부터 다시 만들 때는 표도 함께 비운다(txnVersion이 다시 0부터 시작한다).
"""

from __future__ import annotations

import argparse
import csv
import json

import silver_transform as st

SIDE = ["silver_duplicate", "silver_quarantine", "silver_excluded"]
# MERGE가 볼 범위를 좁히는 시각. 키에 들어 있거나(호가·현재가·마켓·공백)
# 키로 정해지는 값(체결: 체결 번호 앞 13자리 = 체결 시각, M-006)만 쓴다
RANGE = {
    "silver_trade": "event_at",
    "silver_orderbook": "event_at",
    "silver_ticker": "event_at",
    "silver_market_status": "polled_at",
    "silver_ingest_gap": "gap_start",
}


def read_dictionary(path: str) -> dict[str, list[dict[str, str]]]:
    with open(f"{path}/columns.tsv", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE))
    out: dict[str, list] = {}
    for r in rows:
        out.setdefault(r["table"], []).append(r)
    return out


def create_sql(path: str, cols: list[dict[str, str]]) -> str:
    """데이터 사전대로 빈 표를 만든다. 뜻은 칸 설명으로 넣는다."""
    body = []
    for c in cols:
        null = " NOT NULL" if c["nullable"] == "N" else ""
        meaning = c["meaning"].replace("\\", "\\\\").replace("'", "\\'")
        body.append(f"`{c['column']}` {c['type']}{null} COMMENT '{meaning}'")
    part = ", ".join(c["column"] for c in cols if c["key"] == "P")
    part = f" PARTITIONED BY ({part})" if part else ""
    return f"CREATE TABLE IF NOT EXISTS delta.`{path}` ({', '.join(body)}) USING delta{part}"


def write_batch(batch, batch_id: int, table: str, lake: str, dic) -> dict[str, int]:
    from pyspark.sql import functions as F

    spark = batch.sparkSession
    bronze, fn = st.TRANSFORMS[table]
    names = [c["column"] for c in dic[table]]
    keys, rng = st.KEYS[table], RANGE[table]
    target = f"{lake}/delta/silver/{table}"
    # 원문(호가는 건당 약 3KB)은 캐시·셔플에 싣지 않는다. 실으면 힙 1.5GB에서 메모리 부족으로
    # 죽었다(09 M29). 빠진 행에만 필요하므로 쓸 때 위치로 붙인다
    judged = fn(batch).select(*names, "_status", "_reason")
    done = st.mark_duplicates(judged, table).persist()
    raw = batch.select(
        F.col("value_json").alias("raw_value"),
        F.col("kafka_topic").alias("src_topic"),
        F.col("kafka_partition").alias("src_partition"),
        F.col("kafka_offset").alias("src_offset"),
    )
    try:
        ok = F.col("_status") == "ok"
        stat = done.agg(
            F.count("*").alias("bronze"),
            *[
                F.count(F.when(F.col("_status") == s, 1)).alias(s)
                for s in ("ok", "duplicate", "quarantine", "excluded")
            ],
            F.min(F.when(ok, F.unix_micros(rng))).alias("lo"),
            F.max(F.when(ok, F.unix_micros(rng))).alias("hi"),
        ).first()
        n = {k: stat[k] for k in ("bronze", "quarantine", "excluded")}
        n["duplicate"] = 0
        txn = {"txnAppId": f"silver.{table}", "txnVersion": batch_id}

        def append(df, side: str) -> None:
            df = df.withColumn("source_table", F.lit(bronze))
            df = raw.join(F.broadcast(df), st.TRACE)
            df.select(*[c["column"] for c in dic[side]]).write.format("delta").mode(
                "append"
            ).options(**txn).save(f"{lake}/delta/silver/{side}")

        if stat["ok"]:
            near = (
                f"t.`{rng}` BETWEEN timestamp_micros({stat['lo']}) "
                f"AND timestamp_micros({stat['hi']})"
            )
            if "event_date" in names:
                d = done.where(ok).agg(F.min("event_date"), F.max("event_date")).first()
                near += f" AND t.event_date BETWEEN DATE'{d[0]}' AND DATE'{d[1]}'"
            on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
            view = f"src_{table}"
            done.where(ok).select(*names).createOrReplaceTempView(view)
            spark.sql(
                f"MERGE INTO delta.`{target}` t USING {view} s ON {on} AND {near} "
                "WHEN NOT MATCHED THEN INSERT *"
            )
            kept = (
                spark.read.format("delta")
                .load(target)
                .alias("t")
                .where(near)
                .select(
                    *keys,
                    F.col("src_partition").alias("kept_partition"),
                    F.col("src_offset").alias("kept_offset"),
                )
            )
            key_text = F.concat_ws("|", *[F.col(k).cast("string") for k in keys])
            dup = (
                done.where("_status IN ('ok','duplicate')")
                .join(kept, keys)
                .where("src_offset != kept_offset OR src_partition != kept_partition")
                .select(key_text.alias("key_text"), "kept_offset", *st.TRACE)
                .persist()
            )
            try:
                n["duplicate"] = dup.count()
                if n["duplicate"]:
                    append(dup, "silver_duplicate")
            finally:
                dup.unpersist()
        if n["quarantine"]:
            bad = done.where("_status='quarantine'")
            append(
                bad.select(F.col("_reason").alias("reason_code"), *st.TRACE), "silver_quarantine"
            )
        if n["excluded"]:
            out = done.where("_status='excluded'")
            append(out.select("producer_id", *st.TRACE), "silver_excluded")
        n["silver"] = n["bronze"] - n["duplicate"] - n["quarantine"] - n["excluded"]
        line = json.dumps({"table": table, "batch": batch_id, **n})
        # 쿼리 여러 개가 함께 찍으므로 한 번에 쓴다
        print(f"SILVER {line}\n", end="", flush=True)
        return n
    finally:
        done.unpersist()


def create_tables(spark, lake: str, dic, tables) -> None:
    for t in [*tables, *SIDE]:
        spark.sql(create_sql(f"{lake}/delta/silver/{t}", dic[t]))


def start(spark, table: str, lake: str, dic, trigger: dict, max_files: int, max_bytes: str, src=""):
    bronze = st.TRANSFORMS[table][0]
    return (
        spark.readStream.format("delta")
        .option("maxFilesPerTrigger", max_files)
        .option("maxBytesPerTrigger", max_bytes)
        .load(f"{src or lake}/delta/bronze/{bronze}")
        .writeStream.foreachBatch(lambda b, i: write_batch(b, i, table, lake, dic) and None)
        .option("checkpointLocation", f"{lake}/checkpoints/silver/{table}")
        .trigger(**trigger)
        .queryName(table)
        .start()
    )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lake", required=True, help="Silver와 체크포인트를 쓸 곳")
    ap.add_argument("--source", default="", help="Bronze를 읽을 곳 (기본: --lake)")
    ap.add_argument("--contracts", default="/app/contracts")
    ap.add_argument("--tables", default=",".join(st.TRANSFORMS))
    ap.add_argument("--trigger", default="1 minute")
    ap.add_argument("--once", action="store_true", help="지금 있는 것만 처리하고 끝남")
    ap.add_argument("--max-files", type=int, default=1000)
    ap.add_argument("--max-bytes", default="64m")
    a = ap.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("upbit-silver").getOrCreate()
    tables = a.tables.split(",")
    dic = read_dictionary(a.contracts)
    create_tables(spark, a.lake, dic, tables)
    trigger = {"availableNow": True} if a.once else {"processingTime": a.trigger}
    qs = [start(spark, t, a.lake, dic, trigger, a.max_files, a.max_bytes, a.source) for t in tables]
    if a.once:
        for q in qs:
            q.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
