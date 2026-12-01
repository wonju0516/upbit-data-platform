"""Gold 손계산 시험: 작은 입력의 답을 손으로 정해 두고 비교한다. Spark가 있어야 돈다.

docker run --rm -v <repo>/pipelines:/app/pipelines:ro -v <repo>/contracts:/app/contracts:ro
  -v <repo>/tests:/tests:ro upbit-spark:local /opt/spark/bin/spark-submit (Delta 설정)
  /tests/scenarios/gold_cases.py
"""

import sys
from datetime import date, datetime, timezone
from decimal import Decimal

sys.path.insert(0, "/app/pipelines")
import gold_stream as gs  # noqa: E402
import gold_transform as gt  # noqa: E402
import silver_transform as st  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

UTC = timezone.utc
DAY = date(2026, 11, 30)
CANDLE, BOOK = "fact_candle_1m", "fact_orderbook_1m"
spark = SparkSession.builder.getOrCreate()
fails = 0


def at(h, m, s=0):
    return datetime(2026, 11, 30, h, m, s, tzinfo=UTC)


def say(ok, name, got=""):
    global fails
    fails += not ok
    print("PASS" if ok else "FAIL", name, "" if ok else got, flush=True)


def ranges(name, table, times, last, want):
    """칸마다 들어온 시각과 Gold가 만든 마지막 분 → 이번에 만들 [시작, 끝)."""
    lake = f"/tmp/gold_cases/{name}"
    rows = [(t, p) for p, ts in times.items() for t in ts]
    df = spark.createDataFrame(rows, "event_at timestamp, src_partition int")
    df = df.withColumn("event_date", F.lit(DAY)).write.format("delta").partitionBy("event_date")
    df.save(f"{lake}/delta/silver/{gs.FACTS[table]}")
    made = spark.createDataFrame([(last, DAY)], "minute_start timestamp, event_date date")
    made.write.format("delta").save(gs.gold_path(lake, table))
    r = gs.next_range(spark, table, lake)
    say((r and r[1:]) == want, f"끝난 분: {name}", r)


def check_ranges():
    end = {0: [at(9, 0)], 1: [at(9, 0)], 2: [at(9, 0)]}
    far = {1: [at(9, 1), at(9, 30)], 2: [at(9, 2), at(9, 30)]}
    ranges(
        "가장_늦은_칸까지",
        CANDLE,
        {0: [at(1, 12, 30)], 1: [at(1, 15)], 2: [at(1, 14)]},
        at(1, 9),
        (at(1, 10), at(1, 12)),
    )
    ranges(
        "10초_기다림",
        CANDLE,
        {0: [at(1, 12, 5)], 1: [at(1, 15)], 2: [at(1, 14)]},
        at(1, 9),
        (at(1, 10), at(1, 11)),
    )
    late = {0: [at(1, 5)], 1: [at(1, 30)], 2: [at(1, 31)]}
    ranges("늦은_칸을_기다림", CANDLE, late, at(1, 11), None)
    late = {0: [at(1, 5)], 1: [at(1, 50)], 2: [at(2, 0)]}
    ranges("30분_넘으면_나아감", CANDLE, late, at(1, 11), (at(1, 12), at(1, 29)))
    ranges("한_번에_2시간", CANDLE, end, at(1, 11), (at(1, 12), at(3, 12)))
    jump = {0: [at(9, 0), at(9, 30)], **far}
    ranges("호가_없는_구간_건너뜀", BOOK, jump, at(1, 11), (at(9, 0), at(9, 29)))
    ranges(
        "늦은_칸이_있으면_안_건너뜀",
        BOOK,
        {0: [at(1, 0)], **far},
        at(1, 11),
        (at(1, 12), at(3, 12)),
    )
    ranges("새_데이터_없음", CANDLE, {0: [at(1, 0)]}, at(1, 11), None)


def check_candles():
    d = Decimal
    trades = spark.createDataFrame(
        [
            ("KRW-A", at(1, 0, 1), 1, d(10), d(1), d(10), "BID"),
            ("KRW-A", at(1, 0, 1), 2, d(12), d(2), d(24), "ASK"),
            ("KRW-A", at(1, 3, 0), 3, d(8), d(1), d(8), "ASK"),
        ],
        "market string, event_at timestamp, sequential_id bigint, price decimal(24,8), "
        "volume decimal(28,12), notional decimal(38,14), side string",
    )
    status = spark.createDataFrame(
        [
            ("KRW-A", at(1, 1, 30), "h1", False),
            ("KRW-A", at(1, 2, 30), "h1", False),
            ("KRW-A", at(1, 3, 0), "h2", True),
            ("KRW-A", at(1, 4, 0), "h1", False),
        ],
        "market string, polled_at timestamp, status_hash string, is_warning boolean",
    )
    status = status.withColumns({"korean_name": F.lit("x"), "english_name": F.lit("x")})
    for i, c in enumerate(st.CAUTION):
        status = status.withColumn(f"caution_{c}", F.lit(i == 0) & F.col("is_warning"))
    dim = gt.dim_market(status)
    rows = dim.orderBy("valid_from").collect()
    got = [(r.valid_from.astimezone(UTC), r.is_current, r.caution_flags) for r in rows]
    want = [
        (at(1, 1, 30), False, []),
        (at(1, 3), False, ["price_fluctuations"]),
        (at(1, 4), True, []),
    ]
    say(got == want, "마켓 차원: 바뀔 때만 새 행", got)

    prev = spark.createDataFrame([("KRW-B", d(5))], "market string, close decimal(24,8)")
    delisted = spark.createDataFrame([("KRW-B", at(1, 2))], "market string, _last timestamp")
    gaps = spark.createDataFrame(
        [
            ("trade", at(1, 1, 10), at(1, 1, 20), True, 0),
            ("trade", at(1, 2, 10), at(1, 2, 20), True, None),
            ("orderbook", at(1, 3, 0), at(1, 3, 20), False, None),
            ("trade", at(1, 4, 0), at(1, 4, 20), True, 1),
        ],
        "msg_type string, gap_start timestamp, gap_end timestamp, recoverable boolean, "
        "backfill_failed_markets int",
    )
    out = gt.candles(trades, prev, gaps, delisted, dim, at(1, 0), at(1, 5), at(1, 0), "x")
    rows = out.orderBy("market", "minute_start").collect()
    got = [
        (r.market[-1], r.minute_start.astimezone(UTC).minute)
        + tuple(float(x) for x in (r.open, r.high, r.low, r.close, r.volume))
        + (r.trade_count, r.is_filled, r.has_gap, None if r.vwap is None else float(r.vwap))
        for r in rows
    ]
    want = [
        ("A", 0, 10, 12, 10, 12, 3, 2, False, False, 11.33333333),
        ("A", 1, 12, 12, 12, 12, 0, 0, True, False, None),
        ("A", 2, 12, 12, 12, 12, 0, 0, True, True, None),
        ("A", 3, 8, 8, 8, 8, 1, 1, False, False, 8),
        ("A", 4, 8, 8, 8, 8, 0, 0, True, True, None),
        ("B", 0, 5, 5, 5, 5, 0, 0, True, False, None),
        ("B", 1, 5, 5, 5, 5, 0, 0, True, False, None),
    ]
    say(got == want, "캔들: 값·빈 분·공백·상장 폐지", got)
    a, b, c = [r.market_sk for r in dim.orderBy("valid_from").collect()]
    say([r.market_sk for r in rows] == [a, a, a, b, c, -1, -1], "캔들: 그때의 마켓 행")
    say((rows[0].date_sk, rows[0].minute_sk) == (20261130, 600), "캔들: KST 날짜·분")


check_ranges()
check_candles()
print("Gold 손계산 시험:", "FAIL" if fails else "PASS")
sys.exit(1 if fails else 0)
