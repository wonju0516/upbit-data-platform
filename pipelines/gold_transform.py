"""Silver → Gold 변환 (docs/11 G- 규칙). 쓰기는 하지 않는다.

스트리밍과 다시 계산이 같은 함수를 쓴다. 시간대 설정과 실행 순서에 상관없이 같은 값이 나오게
시각은 UTC 초로 계산하고, 실수 평균은 십진수 합으로 구한다(더하는 순서에 따라 값이 달라지지 않음).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from silver_transform import CAUTION

KST = 9 * 3600
PRICE = "decimal(24,8)"
UNKNOWN_MARKET = -1  # 마켓 목록에서 아직 못 본 마켓
DELISTED = "30 minutes"  # 마켓 목록에서 이만큼 안 보이면 상장 폐지로 본다 (목록은 5분마다 받음)


def minute(ts: str):
    return F.expr(f"timestamp_seconds(unix_seconds({ts}) div 60 * 60)")


def with_keys(df: DataFrame) -> DataFrame:
    """minute_start → event_date(UTC), date_sk·minute_sk(KST) (G-001, G-006)."""
    s = F.unix_seconds("minute_start")
    kst_day = F.date_add(F.lit(date(1970, 1, 1)), F.floor((s + KST) / 86400).cast("int"))
    return (
        df.withColumn(
            "event_date", F.date_add(F.lit(date(1970, 1, 1)), F.floor(s / 86400).cast("int"))
        )
        .withColumn(
            "date_sk", F.year(kst_day) * 10000 + F.month(kst_day) * 100 + F.dayofmonth(kst_day)
        )
        .withColumn("minute_sk", F.floor(((s + KST) % 86400) / 60).cast("int"))
    )


def dim_market(status: DataFrame) -> DataFrame:
    """status_hash가 바뀔 때만 새 행 (SCD2, G-005)."""
    w = Window.partitionBy("market").orderBy("polled_at")
    flags = F.array(*[F.when(F.col(f"caution_{c}"), F.lit(c)) for c in CAUTION])
    runs = (
        status.withColumn("_prev", F.lag("status_hash").over(w))
        .where("_prev IS NULL OR _prev != status_hash")
        .withColumn("valid_from", F.col("polled_at"))
        .withColumn("valid_to", F.lead("polled_at").over(w))
    )
    return runs.select(
        F.xxhash64("market", "valid_from").alias("market_sk"),
        "market",
        F.split("market", "-")[1].alias("base_asset"),
        F.split("market", "-")[0].alias("quote_currency"),
        "korean_name",
        "english_name",
        "is_warning",
        F.array_sort(F.array_compact(flags)).alias("caution_flags"),
        "valid_from",
        "valid_to",
        F.col("valid_to").isNull().alias("is_current"),
    )


def dim_date(spark, first: date, last: date) -> DataFrame:
    rows = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    return spark.createDataFrame(
        [
            (
                d.year * 10000 + d.month * 100 + d.day,
                d,
                d.isoweekday(),
                d.isoweekday() >= 6,
                d.year,
                d.month,
                d.day,
            )
            for d in rows
        ],
        "date_sk int, date_kst date, day_of_week int, is_weekend boolean, "
        "year int, month int, day int",
    )


def dim_time_minute(spark) -> DataFrame:
    part = ("새벽", "오전", "오후", "저녁")
    return spark.createDataFrame(
        [(m, m // 60, m % 60, part[m // 360]) for m in range(1440)],
        "minute_sk int, hour_kst int, minute_of_hour int, time_bucket string",
    )


def with_market_sk(df: DataFrame, dim: DataFrame) -> DataFrame:
    """그 분이 시작할 때 유효하던 마켓 행. 처음 본 때보다 앞선 분에는 가장 이른 행 (G-005)."""
    w = Window.partitionBy("market").orderBy("valid_from")
    d = dim.select(
        F.col("market").alias("_m"),
        "market_sk",
        F.when(F.row_number().over(w) == 1, F.lit(None)).otherwise(F.col("valid_from")).alias("_f"),
        F.col("valid_to").alias("_t"),
    )
    on = (
        (F.col("market") == F.col("_m"))
        & (F.col("_f").isNull() | (F.col("minute_start") >= F.col("_f")))
        & (F.col("_t").isNull() | (F.col("minute_start") < F.col("_t")))
    )
    return (
        df.join(F.broadcast(d), on, "left")
        .withColumn("market_sk", F.coalesce("market_sk", F.lit(UNKNOWN_MARKET).cast("bigint")))
        .drop("_m", "_f", "_t")
    )


def last_listed(status: DataFrame) -> DataFrame:
    """목록에서 사라진 마켓과 마지막으로 보인 시각. 그 뒤로는 빈 분을 채우지 않는다 (G-003)."""
    s = status.groupBy("market").agg(F.max("polled_at").alias("_last"))
    top = s.agg(F.max("_last").alias("_top"))
    return (
        s.crossJoin(F.broadcast(top))
        .where(f"_last < _top - INTERVAL {DELISTED}")
        .select(F.col("market"), "_last")
    )


def gap_minutes(gaps: DataFrame, lo: datetime, hi: datetime) -> DataFrame:
    """체결 공백이 걸친 분. REST로 빠짐없이 채운 것이 확인된 공백은 뺀다 (G-004)."""
    open_gap = gaps.where("msg_type = 'trade'").where(
        "NOT (recoverable AND coalesce(backfill_failed_markets, 1) = 0)"
    )
    return (
        open_gap.where((F.col("gap_end") > F.lit(lo)) & (F.col("gap_start") < F.lit(hi)))
        .select(
            F.explode(
                F.sequence(
                    F.greatest(minute("gap_start"), F.lit(lo)),
                    F.least(minute("gap_end"), F.lit(hi)),
                    F.expr("INTERVAL 1 MINUTE"),
                )
            ).alias("minute_start")
        )
        .distinct()
    )


def candles(
    trades: DataFrame,
    prev: DataFrame,
    gaps: DataFrame,
    delisted: DataFrame,
    dim: DataFrame,
    lo: datetime,
    hi: datetime,
    started: datetime,
    computed_by: str,
) -> DataFrame:
    """[lo, hi)의 1분 캔들. prev는 lo 바로 앞 분의 (market, close), started는 수집을 시작한 시각."""
    spark = trades.sparkSession
    t = trades.where((F.col("event_at") >= F.lit(lo)) & (F.col("event_at") < F.lit(hi)))
    k = F.struct("event_at", "sequential_id")
    zero = F.lit(0).cast("decimal(28,12)")
    bars = t.groupBy("market", minute("event_at").alias("minute_start")).agg(
        F.min_by("price", k).alias("open"),
        F.max("price").alias("high"),
        F.min("price").alias("low"),
        F.max_by("price", k).alias("close"),
        F.sum("volume").alias("volume"),
        F.sum("notional").alias("notional"),
        F.sum(F.when(F.col("side") == "BID", F.col("volume")).otherwise(zero)).alias("buy_volume"),
        F.sum(F.when(F.col("side") == "ASK", F.col("volume")).otherwise(zero)).alias("sell_volume"),
        F.count("*").cast("int").alias("trade_count"),
        F.min("event_at").alias("src_min_event_at"),
        F.max("event_at").alias("src_max_event_at"),
    )
    minutes = spark.range(int(lo.timestamp()) // 60, int(hi.timestamp()) // 60).select(
        F.timestamp_seconds(F.col("id") * 60).alias("minute_start")
    )
    seed = prev.select("market", F.col("close").alias("_seed"))
    markets = bars.select("market").union(seed.select("market")).distinct()
    grid = markets.crossJoin(F.broadcast(minutes))
    w = Window.partitionBy("market").orderBy("minute_start")
    full = (
        grid.join(bars, ["market", "minute_start"], "left")
        .join(F.broadcast(seed), "market", "left")
        .withColumn("_last_close", F.coalesce(F.last("close", True).over(w), F.col("_seed")))
        .where("_last_close IS NOT NULL")
        .withColumn("is_filled", F.col("close").isNull())
        .join(F.broadcast(delisted), "market", "left")
        .where("NOT is_filled OR _last IS NULL OR minute_start < _last")
    )
    for c in ("open", "high", "low", "close"):
        full = full.withColumn(c, F.coalesce(c, "_last_close").cast(PRICE))
    for c, ty in (
        ("volume", "decimal(38,12)"),
        ("notional", "decimal(38,14)"),
        ("buy_volume", "decimal(38,12)"),
        ("sell_volume", "decimal(38,12)"),
        ("trade_count", "int"),
    ):
        full = full.withColumn(c, F.coalesce(F.col(c), F.lit(0)).cast(ty))
    vwap = F.col("notional").cast("decimal(32,14)") / F.col("volume").cast("decimal(22,8)")
    gm = F.broadcast(gap_minutes(gaps, lo, hi).withColumn("_gap", F.lit(True)))
    out = (
        full.join(gm, "minute_start", "left")
        .withColumn(
            "has_gap",
            F.coalesce(F.col("_gap"), F.lit(False)) | (F.col("minute_start") < F.lit(started)),
        )
        .withColumn("vwap", F.when(F.col("volume") > 0, vwap).cast(PRICE))
        .withColumn("revision", F.lit(0))
        .withColumn("computed_by", F.lit(computed_by))
    )
    return with_keys(with_market_sk(out, dim))


def orderbook_1m(book: DataFrame, dim: DataFrame, lo: datetime, hi: datetime) -> DataFrame:
    """[lo, hi)의 호가 1분 요약. 호가가 온 분만 만든다 (G-009)."""
    b = book.where((F.col("event_at") >= F.lit(lo)) & (F.col("event_at") < F.lit(hi)))

    def avg(c: str, ty: str):
        return (F.sum(F.col(c).cast(ty)).cast("double") / F.count(c)).alias(f"{c}")

    out = b.groupBy("market", minute("event_at").alias("minute_start")).agg(
        avg("spread_bps", "decimal(18,8)").alias("spread_bps_avg"),
        F.max("spread_bps").alias("spread_bps_max"),
        F.max_by("imbalance_30", "event_at").alias("imbalance_close"),
        avg("imbalance_30", "decimal(18,12)").alias("imbalance_avg"),
        F.max_by("bid_size_l1_5", "event_at").alias("bid_size_l1_5_close"),
        F.max_by("ask_size_l1_5", "event_at").alias("ask_size_l1_5_close"),
        F.count("*").cast("int").alias("snapshot_count"),
        F.max("event_at").alias("last_event_at"),
    )
    return with_keys(with_market_sk(out, dim))
