"""Bronze → Silver 변환 (docs/11 매핑규칙서). 쓰기는 하지 않는 순수 변환이다.

각 변환은 사전의 칸 + `_status`(ok / excluded / quarantine) + `_reason`을 돌려준다.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# M-003: 본 수집기 A와, A가 끊긴 구간만 운영 토픽으로 옮겨지는 B(M-022, pipelines/gap_fill_b.py)
PRODUCTION = ["producer-a", "producer-b"]
PRIMARY = "producer-a"  # 같은 키면 A를 남긴다(M-011)
RAW = "decimal(38,18)"
PRICE, SIZE, SUM = "decimal(24,8)", "decimal(28,12)", "decimal(36,12)"
KEYS = {  # M-011
    "silver_trade": ["market", "sequential_id"],
    "silver_orderbook": ["market", "event_at"],
    "silver_ticker": ["market", "event_at", "content_hash"],
    "silver_market_status": ["market", "polled_at"],
    "silver_ingest_gap": ["producer_id", "msg_type", "gap_start", "gap_end"],
}
TRACE = ["src_topic", "src_partition", "src_offset"]


def _ts(ms):
    return F.timestamp_millis(ms)


def _utc_date(ms):
    """세션 시간대와 무관한 UTC 날짜 (M-006)."""
    return F.date_add(F.to_date(F.lit("1970-01-01")), F.floor(ms / 86_400_000).cast("int"))


def _parse(df: DataFrame, payload: str) -> DataFrame:
    env = (
        "struct<source:string,producer_id:string,market:string,received_at_ms:bigint,"
        f"payload:struct<{payload}>>"
    )
    return df.select(
        "value_json",
        F.col("kafka_topic").alias("src_topic"),
        F.col("kafka_partition").alias("src_partition"),
        F.col("kafka_offset").alias("src_offset"),
        F.from_json("value_json", env).alias("e"),
    ).select(
        "value_json",
        *TRACE,
        "e.source",
        "e.producer_id",
        "e.received_at_ms",
        F.col("e.market").alias("env_market"),
        "e.payload",
    )


def _judge(df: DataFrame, required: list[str], checks: list[tuple[str, object]]) -> DataFrame:
    """시험 제외(M-003) → 필수 칸 → 품질 규칙 순서로 첫 사유를 정한다 (M-018)."""
    missing = F.lit(False)
    for c in required:
        missing = missing | F.col(c).isNull()
    reason = F.when(missing, F.lit("SCHEMA_INVALID"))
    for code, bad in checks:
        reason = reason.when(F.coalesce(bad, F.lit(False)), F.lit(code))
    # 봉투를 못 읽어 수집기를 알 수 없으면 제외가 아니라 격리
    excluded = F.col("producer_id").isNotNull() & ~F.col("producer_id").isin(PRODUCTION)
    return df.withColumn("_reason", F.when(~excluded, reason)).withColumn(
        "_status",
        F.when(excluded, "excluded")
        .when(F.col("_reason").isNotNull(), "quarantine")
        .otherwise("ok"),
    )


def _market_bad():
    return (F.col("market") != F.col("env_market")) | ~F.col("market").startswith("KRW-")


def _late_bad():
    return F.col("_event_ms") > F.col("received_at_ms") + 600_000


def trade(df: DataFrame) -> DataFrame:
    p = _parse(
        df,
        "code:string,market:string,sequential_id:bigint,trade_timestamp:bigint,timestamp:bigint,"
        f"trade_price:{RAW},trade_volume:{RAW},ask_bid:string,"
        f"best_ask_price:{PRICE},best_bid_price:{PRICE},stream_type:string",
    )
    rest = F.col("source") == "upbit_rest"
    ms = F.when(rest, F.col("payload.timestamp")).otherwise(F.col("payload.trade_timestamp"))
    price, vol = F.col("payload.trade_price"), F.col("payload.trade_volume")
    np, nv = price.cast("decimal(16,6)"), vol.cast("decimal(21,8)")  # M-008
    out = p.select(
        F.coalesce("payload.code", "payload.market").alias("market"),
        F.col("payload.sequential_id").alias("sequential_id"),
        _ts(ms).alias("event_at"),
        F.when(~rest, _ts(F.col("payload.timestamp"))).alias("sent_at"),
        _ts(F.col("received_at_ms")).alias("received_at"),
        price.cast(PRICE).alias("price"),
        vol.cast(SIZE).alias("volume"),
        (np * nv).cast("decimal(38,14)").alias("notional"),
        F.col("payload.ask_bid").alias("side"),
        F.col("payload.best_ask_price").alias("best_ask_price"),
        F.col("payload.best_bid_price").alias("best_bid_price"),
        F.when(rest, F.lit("REST")).otherwise(F.col("payload.stream_type")).alias("stream_type"),
        "source",
        "producer_id",
        _utc_date(ms).alias("event_date"),
        *TRACE,
        "value_json",
        "env_market",
        "received_at_ms",
        ms.alias("_event_ms"),
        price.alias("_p"),
        vol.alias("_v"),
        np.alias("_np"),
        nv.alias("_nv"),
    )
    need = [
        "market",
        "sequential_id",
        "event_at",
        "received_at",
        "_p",
        "_v",
        "side",
        "stream_type",
        "source",
        "producer_id",
    ]
    return _judge(
        out,
        need,
        [
            ("UNKNOWN_MARKET", _market_bad()),
            ("TIMESTAMP_INVALID", _late_bad()),
            ("PRICE_NON_POSITIVE", F.col("_p") <= 0),
            ("VOLUME_NON_POSITIVE", F.col("_v") <= 0),
            ("SIDE_INVALID", ~F.col("side").isin("BID", "ASK")),
            (
                "PRECISION_LOSS",
                ~(F.col("_np").eqNullSafe(F.col("_p")) & F.col("_nv").eqNullSafe(F.col("_v"))),
            ),
        ],
    )


def orderbook(df: DataFrame) -> DataFrame:
    unit = f"ask_price:{PRICE},bid_price:{PRICE},ask_size:{SIZE},bid_size:{SIZE}"
    p = _parse(
        df,
        f"code:string,timestamp:bigint,total_ask_size:{SIZE},total_bid_size:{SIZE},"
        f"stream_type:string,orderbook_units:array<struct<{unit}>>",
    ).withColumn("u", F.col("payload.orderbook_units"))
    ms = F.col("payload.timestamp")

    def rng(side: str, a: int, b: int):
        return F.expr(
            f"aggregate(slice(u,{a},{b - a + 1}), cast(0 as {SUM}), (s,x) -> "
            f"cast(s + if(x.{side}_price > 0, x.{side}_size, 0) as {SUM}))"
        )

    cols = [
        F.col("payload.code").alias("market"),
        _ts(ms).alias("event_at"),
        _ts(F.col("received_at_ms")).alias("received_at"),
        F.col("payload.total_ask_size").alias("total_ask_size"),
        F.col("payload.total_bid_size").alias("total_bid_size"),
    ]
    for s in ("ask", "bid"):
        cols.append(
            F.expr(f"if(u[0].{s}_price > 0, u[0].{s}_price, null)").alias(f"best_{s}_price")
        )
    for s in ("ask", "bid"):
        cols.append(F.expr(f"if(u[0].{s}_price > 0, u[0].{s}_size, null)").alias(f"{s}_size_l1"))
        for a, b in ((1, 5), (6, 10), (11, 20), (21, 30)):
            cols.append(rng(s, a, b).alias(f"{s}_size_l{a}_{b}"))
    for s in ("ask", "bid"):
        cols.append(F.expr(f"size(filter(u, x -> x.{s}_price > 0))").alias(f"n_{s}_levels"))
        # 빈 줄이 중간에 있어도 위치(1~30)를 지키려고 거르지 않고 수량만 null로 본다
        arr = f"transform(u, x -> if(x.{s}_price > 0, x.{s}_size, null))"
        cols.append(F.expr(f"array_max({arr})").alias(f"{s}_max_size"))
        cols.append(
            F.expr(f"nullif(array_position({arr}, array_max({arr})), 0)")
            .cast("int")
            .alias(f"{s}_max_level")
        )
        agg = "array_max" if s == "ask" else "array_min"
        cols.append(
            F.expr(f"{agg}(transform(filter(u, x -> x.{s}_price > 0), x -> x.{s}_price))").alias(
                f"_{s}_last"
            )
        )
    q = p.select(
        *cols,
        F.col("payload.stream_type").alias("stream_type"),
        "source",
        "producer_id",
        _utc_date(ms).alias("event_date"),
        *TRACE,
        "value_json",
        "env_market",
        "received_at_ms",
        ms.alias("_event_ms"),
        F.size("u").alias("_len"),
    )
    a1, b1 = F.col("best_ask_price").cast("double"), F.col("best_bid_price").cast("double")
    mid = (a1 + b1) / 2
    sa = sum(F.col(f"ask_size_l{r}") for r in ("1_5", "6_10", "11_20", "21_30")).cast("double")
    sb = sum(F.col(f"bid_size_l{r}") for r in ("1_5", "6_10", "11_20", "21_30")).cast("double")
    q = (
        q.withColumn("spread_bps", (a1 - b1) / mid * 10000)
        .withColumn("imbalance_30", F.when(sa + sb > 0, (sb - sa) / (sb + sa)))
        .withColumn("ask_width_bps", (F.col("_ask_last").cast("double") - a1) / mid * 10000)
        .withColumn("bid_width_bps", (b1 - F.col("_bid_last").cast("double")) / mid * 10000)
    )
    need = [
        "market",
        "event_at",
        "received_at",
        "total_ask_size",
        "total_bid_size",
        "stream_type",
        "producer_id",
    ]
    return _judge(
        q,
        need,
        [
            ("LEVELS_INVALID", F.col("_len") != 30),
            ("UNKNOWN_MARKET", _market_bad()),
            ("TIMESTAMP_INVALID", _late_bad()),
            ("CROSSED_BOOK", F.col("best_ask_price") <= F.col("best_bid_price")),
        ],
    )


TICKER = {
    "trade_price": PRICE,
    "opening_price": PRICE,
    "high_price": PRICE,
    "low_price": PRICE,
    "prev_closing_price": PRICE,
    "signed_change_rate": "decimal(18,10)",
    "acc_trade_volume": SIZE,
    "acc_trade_price": "decimal(38,14)",
    "acc_trade_volume_24h": SIZE,
    "acc_trade_price_24h": "decimal(38,14)",
    "market_state": "string",
    "market_warning": "string",
    "is_trading_suspended": "boolean",
}


# M-020: 상장 뒤 첫 거래 전에는 비어 있음
PRE_TRADE_NULL = {
    "trade_price",
    "opening_price",
    "high_price",
    "low_price",
    "prev_closing_price",
}


def ticker(df: DataFrame) -> DataFrame:
    fields = ",".join(f"{k}:{v}" for k, v in TICKER.items())
    p = _parse(
        df,
        "code:string,timestamp:bigint,trade_timestamp:bigint,stream_type:string,"
        f"{fields},"
        "delisting_date:struct<year:int,month:int,day:int>",
    )
    ms = F.col("payload.timestamp")
    d = F.col("payload.delisting_date")
    out = p.select(
        F.col("payload.code").alias("market"),
        _ts(ms).alias("event_at"),
        _ts(F.col("payload.trade_timestamp")).alias("trade_at"),
        _ts(F.col("received_at_ms")).alias("received_at"),
        *[F.col(f"payload.{k}").alias(k) for k in TICKER],
        F.make_date(d["year"], d["month"], d["day"]).alias("delisting_date"),
        F.col("payload.stream_type").alias("stream_type"),
        "source",
        "producer_id",
        _utc_date(ms).alias("event_date"),
        *TRACE,
        "value_json",
        "env_market",
        "received_at_ms",
        ms.alias("_event_ms"),
    )
    parts = [F.coalesce(F.col(k).cast("string"), F.lit("")) for k in TICKER]
    parts += [
        F.coalesce(F.col("_event_ms").cast("string"), F.lit("")),
        F.coalesce(F.unix_millis("trade_at").cast("string"), F.lit("")),
        F.coalesce(F.col("delisting_date").cast("string"), F.lit("")),
    ]
    out = out.withColumn("content_hash", F.sha2(F.concat_ws("|", *parts), 256))
    need = ["market", "event_at", "received_at", "stream_type", "producer_id"]
    need += [k for k in TICKER if k not in PRE_TRADE_NULL]
    return _judge(
        out,
        need,
        [
            ("UNKNOWN_MARKET", _market_bad()),
            ("TIMESTAMP_INVALID", _late_bad()),
            ("PRICE_NON_POSITIVE", F.col("trade_price") <= 0),
        ],
    )


CAUTION = [
    "price_fluctuations",
    "trading_volume_soaring",
    "deposit_amount_soaring",
    "global_price_differences",
    "concentration_of_small_accounts",
]


def market_status(df: DataFrame) -> DataFrame:
    ca = ",".join(f"{c.upper()}:boolean" for c in CAUTION)
    p = _parse(
        df,
        "market:string,korean_name:string,english_name:string,"
        f"market_event:struct<warning:boolean,caution:struct<{ca}>>",
    )
    ms = F.col("received_at_ms")
    flags = [
        F.col(f"payload.market_event.caution.{c.upper()}").alias(f"caution_{c}") for c in CAUTION
    ]
    out = p.select(
        F.col("payload.market").alias("market"),
        _ts(ms).alias("polled_at"),
        F.col("payload.korean_name").alias("korean_name"),
        F.col("payload.english_name").alias("english_name"),
        F.col("payload.market_event.warning").alias("is_warning"),
        *flags,
        "source",
        "producer_id",
        _utc_date(ms).alias("event_date"),
        *TRACE,
        "value_json",
        "env_market",
        "received_at_ms",
    )
    body = ["korean_name", "english_name", "is_warning", *[f"caution_{c}" for c in CAUTION]]
    h = F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in body])
    out = out.withColumn("status_hash", F.sha2(h, 256))
    return _judge(
        out, ["market", "polled_at", *body, "producer_id"], [("UNKNOWN_MARKET", _market_bad())]
    )


def ingest_gap(df: DataFrame) -> DataFrame:
    g = (
        "producer_id:string,connection_id:string,msg_type:string,"
        "gap_start_ms:bigint,gap_end_ms:bigint,"
        "gap_ms:bigint,reason:string,fault_side:string,restart_cause:string,pong_ok:boolean,"
        "others_stalled:int,"
        "probe_upbit_ok:boolean,probe_external_ok:boolean,close_code_rcvd:string,"
        "close_code_sent:string,server_ip:string,reconnect_attempts:int,recoverable:boolean,"
        "backfilled_trades:int,backfill_failed_markets:int"
    )
    out = df.select(
        F.from_json("value_json", f"struct<{g}>").alias("g"),
        "value_json",
        F.col("kafka_topic").alias("src_topic"),
        F.col("kafka_partition").alias("src_partition"),
        F.col("kafka_offset").alias("src_offset"),
    ).select("g.*", "value_json", *TRACE)
    out = out.withColumn("gap_start", _ts(F.col("gap_start_ms"))).withColumn(
        "gap_end", _ts(F.col("gap_end_ms"))
    )
    need = [
        "producer_id",
        "msg_type",
        "gap_start",
        "gap_end",
        "gap_ms",
        "reason",
        "fault_side",
        "others_stalled",
        "reconnect_attempts",
        "recoverable",
    ]
    return _judge(out, need, [])


TRANSFORMS = {
    "silver_trade": ("bronze_trade_raw", trade),
    "silver_ticker": ("bronze_ticker_raw", ticker),
    "silver_market_status": ("bronze_market_raw", market_status),
    "silver_ingest_gap": ("bronze_ingest_gap", ingest_gap),
    "silver_orderbook": ("bronze_orderbook_raw", orderbook),
}


def _keep_order():
    """같은 키에서 남길 행의 순서: 본 수집기 → 칸 → 오프셋 (M-011)."""
    primary_first = F.when(F.col("producer_id") == PRIMARY, 0).otherwise(1)
    return [primary_first, F.col("src_partition"), F.col("src_offset")]


def mark_duplicates(df: DataFrame, table: str) -> DataFrame:
    """ok 행 중 같은 키에서 A 먼저, 그다음 (칸, 오프셋)이 가장 작은 것만 남긴다 (M-011)."""
    w = Window.partitionBy("_status", *KEYS[table]).orderBy(*_keep_order())
    ok = F.col("_status") == "ok"
    first = F.when(ok, F.row_number().over(w))
    return df.withColumn(
        "_status", F.when(ok & (first > 1), "duplicate").otherwise(F.col("_status"))
    )


def side_tables(df: DataFrame, table: str, bronze: str) -> dict[str, DataFrame]:
    """mark_duplicates 결과에서 Silver에 못 들어간 행을 사유별 표로 나눈다 (M-021)."""
    src = F.lit(bronze).alias("source_table")
    raw = F.col("value_json").alias("raw_value")
    key = F.concat_ws("|", *[F.col(c).cast("string") for c in KEYS[table]])
    kept = df.where("_status IN ('ok','duplicate')").withColumn(
        "kept_offset",
        F.first("src_offset").over(
            Window.partitionBy(*KEYS[table])
            .orderBy(*_keep_order())
            .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
        ),
    )
    return {
        "silver_duplicate": kept.where("_status='duplicate'").select(
            src, key.alias("key_text"), "kept_offset", raw, *TRACE
        ),
        "silver_quarantine": df.where("_status='quarantine'").select(
            src, F.col("_reason").alias("reason_code"), raw, *TRACE
        ),
        "silver_excluded": df.where("_status='excluded'").select(src, "producer_id", raw, *TRACE),
    }
