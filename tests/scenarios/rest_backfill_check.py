"""REST 보충 확인: Silver의 보충 체결이 공식 체결과 ID·가격·수량까지 같은지 본다(14 T-024).

운영 표는 읽기만 한다. --since 뒤에 받은 source=upbit_rest 체결을 마켓별로 모아, 그 시간 범위의
공식 체결을 REST로 다시 받아 원문 Decimal로 비교한다.
① 보충 체결마다 공식에 같은 sequential_id가 있고 가격·수량이 정확히 같다.
② 그 범위의 공식 체결 ID가 모두 Silver(출처 상관없이)에 있다.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

URL = "https://api.upbit.com/v1/trades/ticks"


def official(market: str, lo_ms: int, hi_ms: int) -> dict[int, tuple[Decimal, Decimal]]:
    """[lo, hi] 공식 체결 {id: (가격, 수량)}. days_ago 없이 물으므로 오늘(UTC) 범위만 쓴다."""
    to = datetime.fromtimestamp(hi_ms / 1000 + 1, timezone.utc).strftime("%H:%M:%S")
    out, cursor = {}, None
    while True:
        p = {"market": market, "count": 500, "to": to}
        if cursor is not None:
            p["cursor"] = cursor
        req = urllib.request.Request(
            URL + "?" + urllib.parse.urlencode(p), headers={"Accept": "application/json"}
        )
        for k in range(4):
            try:
                with urllib.request.urlopen(req, timeout=10) as r:
                    rows = json.loads(r.read(), parse_float=Decimal)
                break
            except OSError:
                time.sleep(1 + k)
        else:
            raise SystemExit(f"공식 체결 조회 실패 {market}")
        time.sleep(0.12)
        for r in rows:
            if lo_ms <= r["timestamp"] <= hi_ms:
                out[r["sequential_id"]] = (Decimal(r["trade_price"]), Decimal(r["trade_volume"]))
        if len(rows) < 500 or min(r["timestamp"] for r in rows) < lo_ms:
            return out
        cursor = rows[-1]["sequential_id"]


def digits(v: Decimal) -> int:
    return len(v.normalize().as_tuple().digits)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--since", required=True, help="이 UTC 시각 뒤에 받은 보충만(ISO)")
    a = ap.parse_args()
    since = datetime.fromisoformat(a.since).replace(tzinfo=timezone.utc)
    spark = SparkSession.builder.appName("rest-backfill-check").getOrCreate()
    silver = spark.read.format("delta").load(f"{a.lake}/delta/silver/silver_trade")
    cols = ["market", "sequential_id", "event_at", "price", "volume", "source"]
    rest = (
        silver.where((F.col("source") == "upbit_rest") & (F.col("received_at") >= F.lit(since)))
        .select(*cols)
        .collect()
    )
    if not rest:
        print("FAIL 보충 체결이 Silver에 없음", flush=True)
        return 1
    by = defaultdict(list)
    for r in rest:
        by[r.market].append(r)
    lo_all = min(r.event_at for r in rest)
    hi_all = max(r.event_at for r in rest)
    # ②용: 같은 범위의 Silver 전체(웹소켓으로 이미 받은 것 포함)
    have = defaultdict(set)
    for r in (
        silver.where(
            (F.col("event_at") >= F.lit(lo_all))
            & (F.col("event_at") <= F.lit(hi_all))
            & F.col("market").isin(list(by))
        )
        .select("market", "sequential_id")
        .collect()
    ):
        have[r.market].add(r.sequential_id)

    bad, missing, checked, long_digits = [], [], 0, 0
    for market, rows in sorted(by.items()):
        lo = int(min(r.event_at for r in rows).timestamp() * 1000)
        hi = int(max(r.event_at for r in rows).timestamp() * 1000)
        off = official(market, lo, hi)
        for r in rows:
            checked += 1
            long_digits += digits(r.volume) > 16
            o = off.get(r.sequential_id)
            if o is None or o[0] != r.price or o[1] != r.volume:
                bad.append(
                    [
                        market,
                        r.sequential_id,
                        str(r.price),
                        str(r.volume),
                        [str(x) for x in o or ()],
                    ]
                )
        missing += [[market, i] for i in sorted(set(off) - have[market])]
    print(
        "RESULT",
        json.dumps(
            {
                "markets": len(by),
                "rest_trades": checked,
                "long_digit_volumes": long_digits,
                "mismatch": len(bad),
                "official_missing_in_silver": len(missing),
                "window_utc": [str(lo_all), str(hi_all)],
                "sample_bad": bad[:5],
                "sample_missing": missing[:5],
            },
            ensure_ascii=False,
        ),
        flush=True,
    )
    ok1, ok2 = not bad, not missing
    print("PASS" if ok1 else "FAIL", "보충 체결의 ID·가격·수량이 공식과 같음", flush=True)
    print("PASS" if ok2 else "FAIL", "범위 안 공식 체결이 모두 Silver에 있음", flush=True)
    return 0 if ok1 and ok2 else 1


if __name__ == "__main__":
    sys.exit(main())
