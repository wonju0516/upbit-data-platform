"""Gold 검사: 끝난 날짜의 Gold가 Silver와 맞는지 본다 (G-001~G-010).

- 건수 대사: Silver 체결 수·수량·대금 = 캔들 합, Silver 호가 수 = 호가 요약 합 (G-010)
- 키 유일, 필수 칸, 차원 연결, 빈 분 없이 이어짐, 값의 앞뒤(저가 ≤ 시가·종가 ≤ 고가 등)
- --fingerprint: 날짜별 내용 해시 (다시 계산해도 같은지 비교할 때)
"""

from __future__ import annotations

import argparse
import sys
from datetime import date

import gold_stream as gs
import silver_stream as ss
from silver_check import pinned


def date_scope(first: date, last: date) -> str:
    """기존 Gold 검사 그대로 UTC event_date의 양 끝 날짜를 포함한다."""
    return f"event_date BETWEEN DATE'{first}' AND DATE'{last}'"


def by_day(df, *aggs):
    return {r[0]: tuple(r[1:]) for r in df.groupBy("event_date").agg(*aggs).collect()}


def count_totals(trades, books, candles, orderbooks):
    """기존 Gold 검사의 건수·수량·대금 계산을 검사와 저장 배치가 공유한다."""
    from pyspark.sql import functions as F

    n, v, w = F.count("*"), F.sum("volume"), F.sum("notional")
    return {
        "fact_candle_1m": (
            by_day(trades, n, v, w),
            by_day(candles.where("trade_count > 0"), F.sum("trade_count"), v, w),
        ),
        "fact_orderbook_1m": (by_day(books, n), by_day(orderbooks, F.sum("snapshot_count"))),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--source", default="")
    ap.add_argument("--contracts", default="/app/contracts")
    ap.add_argument("--from", dest="first", type=date.fromisoformat, required=True)
    ap.add_argument("--to", dest="last", type=date.fromisoformat, required=True)
    ap.add_argument("--fingerprint", action="store_true")
    ap.add_argument("--partial", action="store_true", help="아직 만드는 날: Gold가 만든 분까지만")
    a = ap.parse_args()

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    spark = SparkSession.builder.appName("upbit-gold-check").getOrCreate()
    dic = ss.read_dictionary(a.contracts)
    gs.SOURCE[a.lake] = a.source or a.lake
    days = date_scope(a.first, a.last)
    fails = 0

    def say(ok: bool, *msg) -> None:
        nonlocal fails
        fails += not ok
        print("PASS" if ok else "FAIL", *msg, flush=True)

    versions: dict = {}

    def read(path):
        return pinned(spark, path, versions)

    def silver(t: str):
        return read(f"{gs.SOURCE[a.lake]}/delta/silver/{t}").where(days)

    g = {t: read(gs.gold_path(a.lake, t)) for t in [*gs.DIMS, *gs.FACTS]}
    cd, ob = g["fact_candle_1m"].where(days), g["fact_orderbook_1m"].where(days)

    def made(df, fact):
        # 끝난 날은 뒤쪽이 빠진 것도 잡아야 하므로 자르지 않는다
        if not a.partial:
            return df
        top = fact.agg(F.max("minute_start")).first()[0]
        return df.where(F.col("event_at") < F.lit(top) + F.expr("INTERVAL 1 MINUTE"))

    totals = count_totals(
        made(silver("silver_trade"), cd), made(silver("silver_orderbook"), ob), cd, ob
    )
    want, got = totals["fact_candle_1m"]
    say(want == got, "체결 건수·수량·대금", {str(k): x[0] for k, x in sorted(want.items())})
    if want != got:
        print("  캔들 쪽", {str(k): x for k, x in sorted(got.items())})
    want, got = totals["fact_orderbook_1m"]
    say(want == got, "호가 건수", {str(k): x[0] for k, x in sorted(want.items())})

    for t in g:
        df = g[t].where(days) if t in gs.FACTS else g[t]
        keys = gs.cols(dic, t, "K")
        req = [c["column"] for c in dic[t] if c["nullable"] == "N"]
        rows = df.count()
        dup = rows - df.select(*keys).distinct().count()
        r = df.agg(*[F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in req]).first().asDict()
        nulls = {k: x for k, x in r.items() if x}
        say(dup == 0 and not nulls, t, f"행 {rows}, 키 중복 {dup}, 빈 필수 칸 {nulls}")

    for t, df in (("fact_candle_1m", cd), ("fact_orderbook_1m", ob)):
        miss = {
            k: df.join(F.broadcast(g[d].select(k)), k, "left_anti").count()
            for d, k in zip(gs.DIMS, ("market_sk", "date_sk", "minute_sk"), strict=True)
        }
        say(not any(miss.values()), t, f"차원에 없는 열쇠 {miss}")
        m = df.join(
            F.broadcast(g["dim_market"].select("market_sk", F.col("market").alias("_m"))),
            "market_sk",
        )
        bad = m.where("market != _m").count()
        say(bad == 0, t, f"다른 마켓에 붙은 행 {bad}")

    dim = g["dim_market"]
    o = Window.partitionBy("market").orderBy("valid_from")
    nxt = dim.withColumn("_n", F.lead("valid_from").over(o))
    bad = nxt.where("NOT (valid_to <=> _n) OR is_current != (valid_to IS NULL)").count()
    say(bad == 0, "dim_market", f"기간이 겹치거나 끊긴 행 {bad}")

    bad = cd.where(
        "low > least(open, close) OR high < greatest(open, close) "
        "OR buy_volume + sell_volume != volume OR is_filled != (trade_count = 0) "
        "OR (is_filled AND (open != close OR high != low OR volume != 0)) "
        "OR (volume > 0 AND (vwap < low - 0.00000001 OR vwap > high + 0.00000001))"
    ).count()
    say(bad == 0, "캔들 값의 앞뒤", f"어긋난 행 {bad}")
    o = Window.partitionBy("market").orderBy("minute_start")
    p = cd.withColumn("_pt", F.lag("minute_start").over(o)).withColumn(
        "_pc", F.lag("close").over(o)
    )
    hole = p.where("unix_seconds(minute_start) - unix_seconds(_pt) != 60").count()
    fill = p.where("is_filled AND _pc IS NOT NULL AND open != _pc").count()
    say(hole == 0 and fill == 0, "빈 분", f"이어지지 않는 곳 {hole}, 직전 종가와 다른 채움 {fill}")
    r = cd.agg(
        F.count(F.when(F.col("is_filled"), 1)),
        F.count(F.when(F.col("has_gap"), 1)),
        F.max("revision"),
        F.count(F.when(F.col("revision") > 0, 1)),
    ).first()
    print(f"  채운 분 {r[0]}, 공백 분 {r[1]}, revision 최대 {r[2]}, 고쳐진 행 {r[3]}")

    if a.fingerprint:
        for t, df in (("fact_candle_1m", cd), ("fact_orderbook_1m", ob)):
            names = sorted(c for c in gs.cols(dic, t) if c not in gs.META)
            h = F.sum(F.xxhash64(*names).cast("decimal(38,0)"))
            for k, x in sorted(by_day(df, F.count("*"), h).items()):
                print("  지문", t, k, *x)
    print("Gold 검사:", "FAIL" if fails else "PASS")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
