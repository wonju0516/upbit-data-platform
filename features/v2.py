"""학습 데이터 v2: v1 피처에 변동성 여러 구간·구간 폭·거래대금 수준·호가 깊이를 더한다(09 M93 다음).

v1(features/v1.py)의 계산·라벨·나누기·검사를 그대로 쓰고 칸만 더한다. 표준 라이브러리만 쓴다.
더한 칸도 t분이 끝난 시점까지의 값만 쓴다(A-002). 호가 칸은 v1과 같은 마지막 호가·나이 규칙(A-003).
"""

from __future__ import annotations

import math
import statistics

import v1

FEATURE_VERSION = "v2"
EXTRA_COLUMNS = (
    "rv_5m",
    "rv_60m",
    "rv_ratio_5_60",
    "range_5m",
    "range_15m",
    "vol_ratio_5_60",
    "notional_log_60",
    "spread_bps_max",
    "imbalance_avg",
    "depth_imbalance_l1_5",
    "depth_notional_log",
)
FEATURE_COLUMNS = v1.FEATURE_COLUMNS + EXTRA_COLUMNS


def _rv(candles: list[dict], i: int, n: int):
    """i분까지 n개 1분 로그 수익률의 표준편차. 하나라도 없으면 None."""
    if i - n < 0:
        return None
    rets = [
        v1._ln_ratio(candles[j]["close"], candles[j - 1]["close"]) for j in range(i - n + 1, i + 1)
    ]
    if any(r is None for r in rets):
        return None
    return statistics.stdev(rets)


def _range(candles: list[dict], i: int, n: int):
    if i - n + 1 < 0:
        return None
    w = candles[i - n + 1 : i + 1]
    return v1._div(max(c["high"] for c in w) - min(c["low"] for c in w), candles[i]["close"])


def _f(v):
    return None if v is None else float(v)


def market_features(candles: list[dict], orderbook: list[dict] | None = None) -> list[dict]:
    """v1.market_features 결과에 EXTRA_COLUMNS를 더한다(행 수 같음, A-001).

    호가 행에는 v1 칸에 더해 spread_bps_max, imbalance_avg, bid_size_l1_5_close,
    ask_size_l1_5_close가 있어야 한다(없으면 그 칸만 비움).
    """
    rows = v1.market_features(candles, orderbook)
    ob = sorted(orderbook or [], key=lambda r: r["last_event_at"])
    k = 0
    for i, (c, r) in enumerate(zip(candles, rows, strict=True)):
        r["feature_version"] = FEATURE_VERSION
        r["rv_5m"] = _rv(candles, i, 5)
        r["rv_60m"] = _rv(candles, i, v1.LOOKBACK)
        r["rv_ratio_5_60"] = v1._div(r["rv_5m"], r["rv_60m"])
        r["range_5m"] = _range(candles, i, 5)
        r["range_15m"] = _range(candles, i, 15)
        past = candles[i - v1.LOOKBACK : i] if i >= v1.LOOKBACK else []
        five = candles[i - 4 : i + 1] if i >= 4 else []
        r["vol_ratio_5_60"] = (
            v1._div(
                sum(f["volume"] for f in five) / 5, sum(p["volume"] for p in past) / v1.LOOKBACK
            )
            if past and five
            else None
        )
        r["notional_log_60"] = (
            math.log1p(sum(p["close"] * p["volume"] for p in candles[i - v1.LOOKBACK + 1 : i + 1]))
            if i >= v1.LOOKBACK - 1
            else None
        )
        last, k = v1._orderbook(ob, c["minute_start"] + v1.MINUTE, k)
        if r["ob_missing"] or last is None:
            for col in (
                "spread_bps_max",
                "imbalance_avg",
                "depth_imbalance_l1_5",
                "depth_notional_log",
            ):
                r[col] = None
            continue
        bid, ask = _f(last.get("bid_size_l1_5_close")), _f(last.get("ask_size_l1_5_close"))
        r["spread_bps_max"] = _f(last.get("spread_bps_max"))
        r["imbalance_avg"] = _f(last.get("imbalance_avg"))
        tot = None if bid is None or ask is None else bid + ask
        r["depth_imbalance_l1_5"] = v1._div(None if tot is None else bid - ask, tot)
        r["depth_notional_log"] = None if not tot or tot < 0 else math.log1p(tot * c["close"])
    return rows


cross_market = v1.cross_market
future_ranges = v1.future_ranges


def build_dataset(features: list[dict], futures: list[dict]) -> tuple[list[dict], dict]:
    used, man = v1.build_dataset(features, futures)
    man["feature_version"] = FEATURE_VERSION
    return used, man


def check_inputs(columns) -> list[str]:
    return v1.check_inputs(columns, allowed=FEATURE_COLUMNS)


def check_dataset(used: list[dict], manifest: dict) -> list[str]:
    return v1.check_dataset(used, manifest, columns=FEATURE_COLUMNS)
