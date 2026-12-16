"""Gold → ai_ready feat_market_1m (11 A-001~A-005·A-010, 12 데이터 사전). 하루 단위, PC Spark.

피처 계산은 features/v2를 그대로 쓴다(학습셋·실시간 판과 같은 코드, A-009). 마켓 하나의 계산은
Python 작업자에서 하고, 시장 중앙값(mkt_rv_15m)만 분마다 모아 구한다. 결과는
v2.market_features + v2.cross_market(전체 마켓)과 같다(tests/unit/test_ai_ready.py).
같은 날을 다시 돌리면 그날 분만 덮어쓴다(replaceWhere). 판다스 없이 표준 라이브러리만 쓴다.
"""

from __future__ import annotations

import argparse
import statistics
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

for _p in ("/app/features", str(Path(__file__).resolve().parents[1] / "features")):
    sys.path.insert(0, _p)
import v1  # noqa: E402
import v2  # noqa: E402

UTC = timezone.utc
KST = timezone(timedelta(hours=9))
# 가장 긴 피처가 60분(+1)을 보므로 넉넉히 앞 3시간을 함께 읽는다. 피처는 위치(앞 행)로 세므로
# Gold가 빈 분을 채운 행(G-003)이 있어야 시간과 위치가 같다.
WARMUP = timedelta(minutes=180)
TABLE = "feat_market_1m"
# 데이터 사전 순서(contracts/columns.tsv). 바꾸면 사전도 함께 고친다
COLUMNS = (
    ("market", "STRING"),
    ("minute_start", "TIMESTAMP"),
    ("ret_1m", "DOUBLE"),
    ("ret_5m", "DOUBLE"),
    ("ret_15m", "DOUBLE"),
    ("rv_15m", "DOUBLE"),
    ("range_1m", "DOUBLE"),
    ("vol_ratio_60", "DOUBLE"),
    ("trade_count_ratio_60", "DOUBLE"),
    ("buy_ratio_1m", "DOUBLE"),
    ("buy_ratio_5m", "DOUBLE"),
    ("spread_bps_avg", "DOUBLE"),
    ("imbalance_close", "DOUBLE"),
    ("btc_ret_1m", "DOUBLE"),
    ("btc_rv_15m", "DOUBLE"),
    ("mkt_rv_15m", "DOUBLE"),
    ("corr_btc_60", "DOUBLE"),
    ("hour_kst", "INT"),
    ("is_weekend", "BOOLEAN"),
    ("ob_age_sec", "DOUBLE"),
    ("ob_missing", "BOOLEAN"),
    ("is_valid", "BOOLEAN"),
    ("feature_version", "STRING"),
    ("active_minutes_60", "INT"),
    *((c, "DOUBLE") for c in v2.EXTRA_COLUMNS),
    ("day_checked", "BOOLEAN"),
)


def btc_index(btc_rows: list[dict]) -> dict:
    """BTC의 v2 피처 행 → 분마다 (ret_1m, rv_15m, is_valid). cross_market이 보는 값과 같다."""
    return {r["minute_start"]: (r["ret_1m"], r["rv_15m"], r["is_valid"]) for r in btc_rows}


def market_rows(candles: list[dict], books: list[dict] | None, btc: dict) -> list[dict]:
    """마켓 하나: v2 피처에 BTC 칸·상관을 v1.cross_market과 같은 계산으로 채운다.

    mkt_rv_15m은 모든 마켓이 있어야 해서 비워 두고, 그 계산에 쓰는 BTC로 거르기 전
    is_valid를 valid_pre로 남긴다(cross_market은 거르기 전 값으로 중앙값을 구함).
    """
    rows = v2.market_features(candles, books)
    for i, r in enumerate(rows):
        r["valid_pre"] = r["is_valid"]
        b = btc.get(r["minute_start"])
        ok = b is not None and b[2]
        r["btc_ret_1m"] = b[0] if ok else None
        r["btc_rv_15m"] = b[1] if ok else None
        corr = None
        if ok and i >= v1.LOOKBACK - 1:
            pairs = []
            for p in rows[i - v1.LOOKBACK + 1 : i + 1]:
                q = btc.get(p["minute_start"])
                if q is None or p["ret_1m"] is None or q[0] is None:
                    pairs = []
                    break
                pairs.append((p["ret_1m"], q[0]))
            if len(pairs) == v1.LOOKBACK:
                corr = v1._corr([a for a, _ in pairs], [c for _, c in pairs])
        r["corr_btc_60"] = corr
        r["mkt_rv_15m"] = None
        if not ok:
            r["is_valid"] = False
    return rows


def median_or_none(values) -> float | None:
    vals = [v for v in values if v is not None]
    return statistics.median(vals) if vals else None


def market_medians(rows) -> dict:
    """분마다 rv_15m 중앙값(거르기 전 유효한 행만). cross_market의 mkt_rv_15m과 같다."""
    at: dict = {}
    for r in rows:
        if r["valid_pre"] and r["rv_15m"] is not None:
            at.setdefault(r["minute_start"], []).append(r["rv_15m"])
    return {t: median_or_none(v) for t, v in at.items()}


def day_bounds(day: date) -> tuple[datetime, datetime]:
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return start, start + timedelta(days=1)


def finished(day: date, now: datetime) -> bool:
    """그날(UTC)이 끝나고 1시간이 지났는가. 덜 끝난 날은 Gold에 분이 더 들어온다(12-11 실측)."""
    return now >= day_bounds(day)[1] + timedelta(hours=1)


def in_day(r: dict, day: date) -> bool:
    lo, hi = day_bounds(day)
    return lo <= r["minute_start"] < hi


def replace_where(lo, hi) -> str:
    """그날 UTC 0~24시만 바꾸는 조건. 시간대를 글에 박아 세션 시간대와 상관없게 한다.

    전에는 KST 글자로 써 run_checks의 세션 시간대(Asia/Seoul)에 기댔다(14 T-045).
    """
    u_lo, u_hi = (x.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S+00:00") for x in (lo, hi))
    return f"minute_start >= TIMESTAMP '{u_lo}' AND minute_start < TIMESTAMP '{u_hi}'"


PROBES = "/app/data/probes"
CONTRACTS = "/contracts/columns.tsv"


def required(path: str, table: str) -> list[str]:
    """데이터 사전에서 그 표의 빈 값이 안 되는(nullable N) 칸."""
    import csv

    with open(path, encoding="utf-8", newline="") as f:
        rows = csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        return [r["column"] for r in rows if r["table"] == table and r["nullable"] == "N"]


def double_cols() -> list[str]:
    """실수형 칸. NaN은 isNull로 안 잡혀 따로 본다(Gemini 검토 12-15, 14 T-049)."""
    return [c for c, t in COLUMNS if t == "DOUBLE"]


def frame_problems(got: int, n: int, dup: bool, nulls: dict, nans: dict) -> list[str]:
    """세어 둔 값으로 문제 목록. 순수 함수(단위 시험)."""
    out = []
    if got != n:
        out.append(f"행 수 {got} != {n}")
    if dup:
        out.append("(market, minute_start) 중복")
    bad = {c: v for c, v in nulls.items() if v}
    if bad:
        out.append(f"필수 칸 빈 값 {bad}")
    bad = {c: v for c, v in nans.items() if v}
    if bad:
        out.append(f"NaN {bad}")
    return out


def df_problems(d, n: int, req: list[str]) -> list[str]:
    """d: 행 수 = n, (market, minute_start) 중복 0, 필수 칸 빈 값 0, 실수형 칸 NaN 0."""
    from pyspark.sql import functions as F

    got = d.count()
    dup = bool(d.groupBy("market", "minute_start").count().where("count > 1").limit(1).count())
    dbl = double_cols()
    aggs = [F.sum(F.col(c).isNull().cast("int")).alias(f"n_{c}") for c in req]
    aggs += [F.sum(F.isnan(F.col(c)).cast("int")).alias(f"x_{c}") for c in dbl]
    row = d.agg(*aggs).first() if aggs else None
    nulls = {c: row[f"n_{c}"] or 0 for c in req} if row else {}
    nans = {c: row[f"x_{c}"] or 0 for c in dbl} if row else {}
    return frame_problems(got, n, dup, nulls, nans)


def written_problems(spark, path: str, lo, hi, n: int, req: list[str]) -> list[str]:
    """쓴 그날 칸을 다시 읽어 df_problems."""
    from pyspark.sql import functions as F

    d = (
        spark.read.format("delta")
        .load(path)
        .where(
            (F.col("minute_start") >= F.lit(int(lo.timestamp())).cast("timestamp"))
            & (F.col("minute_start") < F.lit(int(hi.timestamp())).cast("timestamp"))
        )
    )
    return df_problems(d, n, req)


def record(r: dict, day_checked: bool) -> tuple:
    """사전 타입으로 한 행. 값이 없으면 None."""
    out = []
    for c, t in COLUMNS:
        v = day_checked if c == "day_checked" else r.get(c)
        if v is None or t in ("STRING", "TIMESTAMP"):
            out.append(v)
        elif t == "INT":
            out.append(int(v))
        elif t == "BOOLEAN":
            out.append(bool(v))
        else:
            out.append(float(v))
    return tuple(out)


def _candle(d: dict) -> dict:
    d["minute_start"] = datetime.fromtimestamp(d["minute_start"], UTC)
    d["has_gap"] = bool(d["has_gap"])
    d["trade_count"] = int(d["trade_count"] or 0)
    return d


def _book(d: dict) -> dict:
    d["last_event_at"] = datetime.fromtimestamp(d["last_event_at"], UTC)
    return d


def _market_job(item, btc, day):
    _, (cs, bs) = item
    candles = sorted((_candle(c.asDict()) for c in cs), key=lambda c: c["minute_start"])
    books = [_book(b.asDict()) for b in bs if b["last_event_at"] is not None]
    return [r for r in market_rows(candles, books, btc) if in_day(r, day)]


def main() -> int:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--date", type=date.fromisoformat, required=True)
    ap.add_argument(
        "--checked",
        action="store_true",
        help="그날 건수 대사·공식 캔들 대사·contract가 통과했으면 day_checked=true(A-010)",
    )
    a = ap.parse_args()
    t0 = time.time()
    day = a.date
    lo, hi = day_bounds(day)
    if not finished(day, datetime.now(UTC)):
        print(f"FAIL {day}: UTC 날짜가 끝나고 1시간이 지나지 않음", flush=True)
        return 1
    if a.checked:
        # run_checks 밖에서 직접 돌려도 검사 결과 파일을 다시 본다(14 T-046)
        import checked_days

        bad = checked_days.not_passed(str(day), probes=Path(PROBES))
        if bad:
            print(f"FAIL {day}: 검사 통과 기록 없음 {bad} — day_checked=true를 못 붙임", flush=True)
            return 1
    spark = SparkSession.builder.appName("upbit-ai-ready").getOrCreate()
    sc = spark.sparkContext
    for f in ("v1.py", "v2.py"):
        sc.addPyFile(f"/app/features/{f}")

    def epoch(x: datetime):
        return F.lit(int(x.timestamp())).cast("timestamp")

    win = (F.col("minute_start") >= epoch(lo - WARMUP)) & (F.col("minute_start") < epoch(hi))
    dates = [str(day - timedelta(days=1)), str(day)]
    gold = f"{a.lake}/delta/gold"
    # 개수 세기와 피처 계산이 같은 시점을 보게 버전을 고정한다(A-005: 원천 버전을 남김)
    src = {}
    for t in ("fact_candle_1m", "fact_orderbook_1m"):
        src[t] = spark.sql(f"DESCRIBE HISTORY delta.`{gold}/{t}` LIMIT 1").first()["version"]
    cand, ob = (
        spark.read.format("delta").option("versionAsOf", src[t]).load(f"{gold}/{t}")
        for t in ("fact_candle_1m", "fact_orderbook_1m")
    )
    num = ["high", "low", "close", "volume", "buy_volume"]
    cand = cand.where(F.col("event_date").isin(dates) & win).select(
        "market",
        F.unix_timestamp("minute_start").alias("minute_start"),
        *[F.col(c).cast("double").alias(c) for c in num],
        "trade_count",
        "has_gap",
    )
    obn = ["spread_bps_max", "imbalance_avg", "bid_size_l1_5_close", "ask_size_l1_5_close"]
    ob = ob.where(F.col("event_date").isin(dates) & win).select(
        "market",
        F.unix_timestamp("last_event_at").alias("last_event_at"),
        "spread_bps_avg",
        "imbalance_close",
        *[F.col(c).cast("double").alias(c) for c in obn],
    )
    day_candles = cand.where(F.col("minute_start") >= int(lo.timestamp())).count()

    btc_c = sorted(
        (_candle(r.asDict()) for r in cand.where(F.col("market") == v1.BTC).collect()),
        key=lambda c: c["minute_start"],
    )
    btc_b = [
        _book(r.asDict())
        for r in ob.where(F.col("market") == v1.BTC).collect()
        if r["last_event_at"] is not None
    ]
    btc = sc.broadcast(btc_index(v2.market_features(btc_c, btc_b)))

    keyed_c = cand.rdd.map(lambda r: (r["market"], r))
    keyed_b = ob.rdd.map(lambda r: (r["market"], r))
    rows = keyed_c.cogroup(keyed_b).flatMap(lambda kv: _market_job(kv, btc.value, day))
    rows.cache()
    # 분 키는 파이썬 시각 그대로 묶는다(DataFrame으로 돌리면 시간대 없는 시각이 돌아옴)
    med = (
        rows.filter(lambda r: r["valid_pre"] and r["rv_15m"] is not None)
        .map(lambda r: (r["minute_start"], r["rv_15m"]))
        .groupByKey()
        .mapValues(median_or_none)
        .collectAsMap()
    )
    meds = sc.broadcast(med)

    def finish(r):
        r["mkt_rv_15m"] = meds.value.get(r["minute_start"])
        return record(r, a.checked)

    stype = {
        "STRING": T.StringType(),
        "TIMESTAMP": T.TimestampType(),
        "INT": T.IntegerType(),
        "BOOLEAN": T.BooleanType(),
        "DOUBLE": T.DoubleType(),
    }
    out_schema = T.StructType([T.StructField(c, stype[t]) for c, t in COLUMNS])
    df = spark.createDataFrame(rows.map(finish), out_schema)
    n = df.count()
    # A-008: 캔들 행 수 = 피처 행 수
    if n != day_candles:
        print(f"FAIL A-008 {day} 캔들 {day_candles} != 피처 {n}", flush=True)
        return 1
    # 쓰기 전에 검사: 전에는 운영 표에 먼저 쓰고 검사해, 걸려도 그날 칸이 남았다(14 T-049)
    req = required(CONTRACTS, TABLE)
    pre = df_problems(df, n, req)
    for p in pre:
        print(f"FAIL ai_ready {TABLE} {day} 쓰기 전 {p}", flush=True)
    if pre:
        return 1
    path = f"{a.lake}/delta/ai_ready/{TABLE}"
    w = df.write.format("delta").mode("overwrite")
    # 이미지에 delta 파이썬 꾸러미가 없어 JVM 쪽으로 묻는다
    if spark._jvm.io.delta.tables.DeltaTable.isDeltaTable(spark._jsparkSession, path):
        w = w.option("replaceWhere", replace_where(lo, hi))
    w.save(path)
    # 쓴 그날 칸을 바로 검사: contract는 ai_ready보다 먼저 돌아 그날 표를 못 본다(14 T-046)
    bad = written_problems(spark, path, lo, hi, n, req)
    for p in bad:
        print(f"FAIL ai_ready {TABLE} {day} {p}", flush=True)
    if bad:
        return 1
    print(
        f"PASS ai_ready {TABLE} {day} rows={n} checked={a.checked} source_versions={src} "
        f"btc_rows={len(btc_c)} minutes_with_median={len(med)} {time.time() - t0:.1f}s",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
