"""Gold 1분 캔들을 업비트 공식 1분 캔들과 시간별로 맞춰 본다 (운영 앱과 따로 도는 읽기 전용 배치).

하루는 UTC 날짜(한국 시각 오전 9시 시작)이고 결과는 --out/<날짜>.json 에 적는다.
같다고 보는 것: OHLC가 모두 같고 거래량 차이가 1e-8 이하이거나 거래량의 1e-15 이하.
뒤의 것은 거래량이 수십억인 코인에서 나는 업비트 응답의 반올림 차이라 rounded로 따로 센다.
공식에 없는 분은 우리도 없어야 한다.
공백(has_gap)으로 기록된 분이 다르면 gap_missing으로 따로 세고 불일치에 넣지 않는다.
"""

import argparse
import json
import os
import time
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

URL = "https://api.upbit.com/v1/candles/minutes/1?market={}&to={}&count=200"
OFFICIAL = (
    "opening_price",
    "high_price",
    "low_price",
    "trade_price",
    "candle_acc_trade_volume",
)
TINY = Decimal("1e-8")
RELATIVE = Decimal("1e-15")
KEYS = ("official", "match", "rounded", "gap_missing", "only_ours", "gap_minutes")
SETTLE = 900  # 오늘을 볼 때 최근 15분은 아직 만드는 중이라 뺀다


def epoch(day):
    return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())


def official(market, t0, t1, pause):
    """공식 캔들 {분: (O,H,L,C,V)}. 상장 폐지로 조회할 수 없으면 None."""
    out, to = {}, t1
    while to > t0:
        iso = datetime.fromtimestamp(to, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for k in range(6):
            time.sleep(pause)
            try:
                req = urllib.request.Request(
                    URL.format(market, iso), headers={"Accept": "application/json"}
                )
                with urllib.request.urlopen(req, timeout=10) as r:
                    rows = json.load(r, parse_float=Decimal)
                break
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    return None
            except (OSError, ValueError):
                pass
            time.sleep(2 + k * 2)
        else:
            raise SystemExit(f"공식 캔들 조회 실패 {market}")
        if not rows:
            break
        for r in rows:
            t = int(
                datetime.strptime(r["candle_date_time_utc"], "%Y-%m-%dT%H:%M:%S")
                .replace(tzinfo=timezone.utc)
                .timestamp()
            )
            if t0 <= t < t1:
                out[t] = tuple(Decimal(r[c]) for c in OFFICIAL)
        to = t
    return out


def compare(a, b):
    """같으면 "match", 반올림만큼만 다르면 "rounded", 다르면 None."""
    gap = abs(a[4] - b[4])
    if a[:4] != b[:4] or gap > max(TINY, b[4] * RELATIVE):
        return None
    return "match" if gap <= TINY else "rounded"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--date", type=date.fromisoformat, required=True)
    ap.add_argument("--pause", type=float, default=0.2, help="REST 호출 사이 초")
    a = ap.parse_args()
    t0 = epoch(a.date)
    t1 = min(t0 + 86400, int(time.time() - SETTLE) // 3600 * 3600)
    if t1 <= t0:
        raise SystemExit("아직 끝난 시간이 없음")

    spark = SparkSession.builder.getOrCreate()
    rows = (
        spark.read.format("delta")
        .load(f"{a.lake}/delta/gold/fact_candle_1m")
        .where((F.col("event_date") == F.lit(a.date)) & ~F.col("is_filled"))
        .select(
            "market",
            F.unix_seconds("minute_start").alias("m"),
            "open",
            "high",
            "low",
            "close",
            "volume",
        )
        .where(F.col("m") < t1)
        .collect()
    )
    # 공백(has_gap)은 채운 분도 포함해 시간별로 센다
    gaps = (
        spark.read.format("delta")
        .load(f"{a.lake}/delta/gold/fact_candle_1m")
        .where((F.col("event_date") == F.lit(a.date)) & F.col("has_gap"))
        .select(F.unix_seconds("minute_start").alias("m"))
        .where(F.col("m") < t1)
        .distinct()
        .collect()
    )
    # 우리 데이터가 하나도 없는 마켓도 봐야 하므로 전체 마켓 목록을 쓴다
    listed = spark.read.format("delta").load(f"{a.lake}/delta/gold/dim_market")
    markets = {r["market"] for r in listed.select("market").distinct().collect()}
    spark.stop()
    gap_set = {r["m"] for r in gaps}
    ours = defaultdict(dict)
    for r in rows:
        ours[r["market"]][r["m"]] = tuple(r)[2:]

    hours = defaultdict(lambda: dict.fromkeys(KEYS, 0))
    for r in gaps:
        hours[(r["m"] - t0) // 3600]["gap_minutes"] += 1
    skipped, bad = [], []
    markets = sorted(m for m in markets | ours.keys() if m.startswith("KRW-"))
    for i, market in enumerate(markets):
        off = official(market, t0, t1, a.pause)
        if off is None:
            skipped.append(market)
            continue
        mine = ours.get(market, {})
        for t in off.keys() | mine.keys():
            h = hours[(t - t0) // 3600]
            if t in off:
                h["official"] += 1
                verdict = compare(mine[t], off[t]) if t in mine else None
                if verdict:
                    h["match"] += 1  # rounded는 match에 들어 있다
                    h["rounded"] += verdict == "rounded"
                    continue
                if t in gap_set:
                    h["gap_missing"] += 1
                    continue
            else:
                h["only_ours"] += 1
            bad.append(
                [market, t, [str(x) for x in mine.get(t, ())], [str(x) for x in off.get(t, ())]]
            )
        if i % 50 == 49:
            print(f"{a.date} {i + 1}/{len(markets)} 불일치 {len(bad)}", flush=True)

    result = {
        "date": str(a.date),
        "until": t1,
        "complete": t1 == t0 + 86400,
        "checked_at": int(time.time()),
        "markets": len(markets) - len(skipped),
        "skipped": skipped,
        "hours": {str(h): v for h, v in sorted(hours.items())},
        "mismatches": len(bad),
        "mismatch_sample": bad[:50],
    }
    os.makedirs(a.out, exist_ok=True)
    tmp = os.path.join(a.out, f".{a.date}.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False)
    os.replace(tmp, os.path.join(a.out, f"{a.date}.json"))
    total = {k: sum(h[k] for h in hours.values()) for k in KEYS}
    print(f"[recon] {a.date} 마켓 {result['markets']} {total}")


if __name__ == "__main__":
    main()
