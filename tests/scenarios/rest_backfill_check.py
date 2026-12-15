"""REST 보충 확인(U2): 수집 공백 구간의 체결이 공식 체결과 ID·가격·수량까지 같은지 본다(14 T-024).

운영 표는 읽기만 한다. --since 뒤에 시작한 체결 공백(silver_ingest_gap, producer-a, trade,
--min-gap-s 이상)마다 수집기가 보충한 범위(시작 60초 전 ~ 끝, 앞뒤 2초)를 잡고,
공백 직전 마켓 목록과
그 범위에 Silver 체결이 있는 마켓 모두에 대해 공식 체결을 REST로 받아 원문 Decimal로 비교한다.
① 공식 체결이 모두 Silver에 있다(빠짐) ② 같은 ID는 가격·수량이 같다(다름)
③ Silver의 REST 보충 행은 모두 공식에 있다(남음).
REST는 7일 전까지만 준다. days_ago는 그 마켓의 마지막 체결 날짜(UTC)부터 센다(14 T-022).
받은 날짜가 요청과 다르거나 마켓이 없으면(404, 상장폐지 등) '확인 못 함'으로 따로 센다.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from decimal import Decimal

URL = "https://api.upbit.com/v1/trades/ticks"
PAGE = 500
BEFORE_MS = 60_000  # 수집기 BACKFILL_BEFORE_MS
MARGIN_MS = 2_000  # 수집기 in_window 여유
MAX_DAYS_AGO = (
    7  # 업비트 체결 이력은 7일 전까지. 넘으면 묻지 않고 '확인 못 함'(400으로 멈추던 것, 14 T-045)
)
LISTED_MS = 900_000  # 마켓 목록을 공백 앞·뒤 15분에서 읽는다


def parse_utc(s: str) -> dt.datetime:
    """ISO 시각을 UTC로. 시간대가 없으면 UTC로 보고, 있으면 바꾼다(+09:00을 덮어쓰지 않음)."""
    t = dt.datetime.fromisoformat(s)
    return t.replace(tzinfo=dt.timezone.utc) if t.tzinfo is None else t.astimezone(dt.timezone.utc)


def keep_days(rows: dict, days_of: dict, bad: set) -> dict:
    """{id: 값} 중 UTC 날짜(days_of[id])가 bad에 없는 것만."""
    return {i: v for i, v in rows.items() if days_of.get(i) not in bad}


def window(gap_start_ms: int, gap_end_ms: int) -> tuple[int, int]:
    """수집기가 보충한 범위와 같은 [lo, hi] ms."""
    return gap_start_ms - BEFORE_MS - MARGIN_MS, gap_end_ms + MARGIN_MS


def utc_days(lo_ms: int, hi_ms: int) -> list[tuple[dt.date, str | None]]:
    """[lo, hi]를 UTC 날짜별로(늦은 날부터). 마지막 날만 to(초, 끝 1초 올림)를 둔다."""
    lo = dt.datetime.fromtimestamp(lo_ms / 1000, dt.timezone.utc)
    hi = dt.datetime.fromtimestamp(hi_ms / 1000, dt.timezone.utc)
    up = hi + dt.timedelta(seconds=1)
    out, day = [], hi.date()
    while day >= lo.date():
        last = day == hi.date() and up.date() == day
        out.append((day, up.strftime("%H:%M:%S") if last else None))
        day -= dt.timedelta(days=1)
    return out


def ticks_params(market: str, day: dt.date, to: str | None, latest: dt.date, cursor) -> dict:
    """days_ago는 latest(그 마켓의 마지막 체결 날짜)부터 센다(수집기 ticks_params와 같음)."""
    p: dict = {"market": market, "count": PAGE}
    if to is not None:
        p["to"] = to
    if (latest - day).days > 0:
        p["days_ago"] = (latest - day).days
    if cursor is not None:
        p["cursor"] = cursor
    return p


def compare(official: dict, silver: dict, rest_ids: set) -> dict:
    """official {id: (가격, 수량)}, silver {id: (가격, 수량)} → 빠짐·다름·남음 ID 목록."""
    missing = sorted(set(official) - set(silver))
    differ = sorted(i for i in set(official) & set(silver) if official[i] != silver[i])
    extra = sorted(rest_ids - set(official))
    return {"missing": missing, "differ": differ, "extra": extra}


class Gone(Exception):
    """공식 API에 그 마켓이 없음(404). 상장폐지된 마켓 등."""


def get(params: dict, opener=urllib.request.urlopen, wait=time.sleep) -> list[dict]:
    req = urllib.request.Request(
        URL + "?" + urllib.parse.urlencode(params), headers={"Accept": "application/json"}
    )
    for k in range(5):
        try:
            with opener(req, timeout=10) as r:
                rows = json.loads(r.read(), parse_float=Decimal)
            wait(0.12)
            return rows
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise Gone(params["market"]) from None
            wait(1 + k)
        except OSError:
            wait(1 + k)
    raise SystemExit(f"공식 체결 조회 실패 {params}")


def official(market: str, lo_ms: int, hi_ms: int) -> tuple[dict, list[str]]:
    """[lo, hi] 공식 체결 {id: (가격, 수량)}과 확인 못 한 날짜 목록."""
    try:
        first = get({"market": market, "count": 1})
    except Gone:
        return {}, ["404"]
    if not first:
        return {}, []
    latest = dt.date.fromisoformat(first[0]["trade_date_utc"])
    out, unverified = {}, []
    for day, to in utc_days(lo_ms, hi_ms):
        if day > latest:  # 그날은 체결이 없음
            continue
        if (latest - day).days > MAX_DAYS_AGO:
            unverified.append(str(day))
            continue
        cursor = None
        while True:
            try:
                rows = get(ticks_params(market, day, to, latest, cursor))
            except Gone:  # 도중에 없어짐: 마켓 전체를 대조 못 함으로
                return {}, ["404"]
            if rows and rows[0].get("trade_date_utc") != day.isoformat():
                unverified.append(str(day))
                break
            for r in rows:
                if lo_ms <= r["timestamp"] <= hi_ms:
                    out[r["sequential_id"]] = (
                        Decimal(r["trade_price"]),
                        Decimal(r["trade_volume"]),
                    )
            if len(rows) < PAGE or min(r["timestamp"] for r in rows) < lo_ms:
                break
            cursor = rows[-1]["sequential_id"]
    return out, unverified


def main() -> int:
    from pyspark import StorageLevel
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--since", required=True, help="이 UTC 시각 뒤에 시작한 공백(ISO)")
    ap.add_argument(
        "--until", default="", help="이 UTC 시각 전에 시작한 공백만(ISO, 비우면 끝까지)"
    )
    ap.add_argument("--min-gap-s", type=int, default=600)
    a = ap.parse_args()
    since = parse_utc(a.since)
    until = parse_utc(a.until) if a.until else None
    spark = SparkSession.builder.appName("rest-backfill-check").getOrCreate()
    path = f"{a.lake}/delta/silver"
    gaps = (
        spark.read.format("delta")
        .load(f"{path}/silver_ingest_gap")
        .where(
            (F.col("producer_id") == "producer-a")
            & (F.col("msg_type") == "trade")
            & (F.col("gap_start") >= F.lit(since))
            & (F.col("gap_ms") >= a.min_gap_s * 1000)
        )
        .where(F.lit(True) if not a.until else F.col("gap_start") < F.lit(until))
        .select("gap_start", "gap_end", "reason", "backfilled_trades", "backfill_failed_markets")
        .orderBy("gap_start")
        .collect()
    )
    if not gaps:
        print("FAIL 조건에 맞는 체결 공백이 없음", flush=True)
        return 1
    trade = spark.read.format("delta").load(f"{path}/silver_trade")
    status = spark.read.format("delta").load(f"{path}/silver_market_status")
    results, total = [], defaultdict(int)
    for g in gaps:
        lo, hi = window(int(g.gap_start.timestamp() * 1000), int(g.gap_end.timestamp() * 1000))
        lo_t = dt.datetime.fromtimestamp(lo / 1000, dt.timezone.utc)
        hi_t = dt.datetime.fromtimestamp(hi / 1000, dt.timezone.utc)
        days = (F.col("event_date") >= F.lit(lo_t.date())) & (
            F.col("event_date") <= F.lit(hi_t.date())
        )
        rows = (
            trade.where(
                days & (F.col("event_at") >= F.lit(lo_t)) & (F.col("event_at") <= F.lit(hi_t))
            )
            .select("market", "sequential_id", "price", "volume", "source", "event_date")
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        # 공백 직전과 직후 목록을 합친다: 직전 목록이 비었거나 공백 중 새로 상장한 마켓도 본다
        near = dt.timedelta(milliseconds=LISTED_MS)
        listed = {
            r.market
            for r in status.where(
                ((F.col("polled_at") >= F.lit(lo_t - near)) & (F.col("polled_at") <= F.lit(lo_t)))
                | ((F.col("polled_at") >= F.lit(hi_t)) & (F.col("polled_at") <= F.lit(hi_t + near)))
            )
            .select("market")
            .distinct()
            .collect()
        }
        markets = sorted(listed | {r.market for r in rows.select("market").distinct().collect()})
        g_res = defaultdict(int)
        samples, unverified = [], []
        by_market = defaultdict(dict)
        for m in markets:
            off, unv = official(m, lo, hi)
            if unv:
                unverified.append([m, unv])
            silver, rest_ids, day_of = {}, set(), {}
            for r in rows.where(F.col("market") == m).collect():
                silver[r.sequential_id] = (r.price, r.volume)
                day_of[r.sequential_id] = str(r.event_date)
                if r.source == "upbit_rest":
                    rest_ids.add(r.sequential_id)
            g_res["rest_rows"] += len(rest_ids)
            if "404" in unv:  # 마켓 전체를 맞출 수 없음: 남음으로 세지 않고 따로
                g_res["unverified_rest_rows"] += len(rest_ids)
                continue
            # 대조 못 한 날만 빼고 나머지 날은 대조한다(하루 때문에 마켓 전체를 건너뛰던 것)
            bad = set(unv)
            kept = keep_days(dict.fromkeys(rest_ids), day_of, bad)
            g_res["unverified_rest_rows"] += len(rest_ids) - len(kept)
            rest_ids = set(kept)
            silver = keep_days(silver, day_of, bad)
            g_res["official"] += len(off)  # off에는 대조한 날만 들어 있다
            c = compare(off, silver, rest_ids)
            for k in ("missing", "differ", "extra"):
                g_res[k] += len(c[k])
                if c[k]:
                    by_market[k][m] = len(c[k])
                if c[k] and len(samples) < 10:
                    samples.append([m, k, c[k][:3]])
        rows.unpersist()
        if not listed:
            total["no_market_list"] += 1
        res = {
            "listed": len(listed),
            "gap_utc": [str(g.gap_start), str(g.gap_end)],
            "reason": g.reason,
            "backfilled_trades": g.backfilled_trades,
            "backfill_failed_markets": g.backfill_failed_markets,
            "markets": len(markets),
            **g_res,
            "unverified": unverified,
            "by_market": by_market,
            "samples": samples,
        }
        print("GAP " + json.dumps(res, ensure_ascii=False, default=str), flush=True)
        results.append(res)
        for k in ("official", "rest_rows", "missing", "differ", "extra", "unverified_rest_rows"):
            total[k] += g_res[k]
        total["unverified"] += len(unverified)
    print("RESULT " + json.dumps({"gaps": len(results), **total}), flush=True)
    ok = [
        (total["missing"] == 0, "공백 구간 공식 체결이 모두 Silver에 있음"),
        (total["differ"] == 0, "같은 체결 ID의 가격·수량이 공식과 같음"),
        (total["extra"] == 0, "Silver의 REST 보충 행이 모두 공식에 있음"),
        (total["unverified"] == 0, "모든 마켓·날짜를 공식과 대조함"),
        (total["no_market_list"] == 0, "공백마다 앞뒤 마켓 목록이 있어 대상 마켓을 모두 고름"),
    ]
    for passed, what in ok:
        print("PASS" if passed else "FAIL", what, flush=True)
    return 0 if all(p for p, _ in ok) else 1


if __name__ == "__main__":
    sys.exit(main())
