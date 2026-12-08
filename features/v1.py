"""학습 데이터 v1: Gold 1분 캔들·호가 요약으로 피처·라벨·나누기를 만든다(docs/05 2~4절, 11 A-).

학습(Spark applyInPandas)과 예측 서비스(pandas)가 같이 쓰도록 마켓 하나의 행 목록을 받는
순수 함수로 둔다. 표준 라이브러리만 쓴다(pandas 행은 to_dict("records")로 넘긴다).

- 피처는 t분이 끝난 시점까지의 값만 쓴다(A-002). 창은 모두 t 이전 방향이다.
- 과거 60분이 모두 이어져 있고 공백이 없어야 is_valid(A-004).
- 호가는 그 분이 끝나기 전 마지막 호가만, 나이가 OB_MAX_AGE_S를 넘으면 비운다(A-003).
- 라벨은 다음 5분 변동 폭, 임계값은 train 구간에서만 마켓별로 구한다(A-006).
- 나누기는 시간순 70/15/15, 경계 앞뒤 10분은 뺀다(A-007).
"""

from __future__ import annotations

import math
import statistics
from collections import Counter
from datetime import datetime, timedelta, timezone

FEATURE_VERSION = "v1"
MINUTE = timedelta(minutes=1)
KST = timezone(timedelta(hours=9))
LOOKBACK = 60
HORIZON = 5
EMBARGO = 10
RATIOS = (0.70, 0.15, 0.15)
# 아래 셋은 제안값이다(05 3.1절, STATE 열린 질문 #3). 바꾸면 feature_version을 올린다
OB_MAX_AGE_S = 60
LABEL_MIN_TRADES = 5
LABEL_TOP = 0.20
BTC = "KRW-BTC"

# 학습 입력으로 허용하는 칸. 이 밖의 칸(라벨·미래 값 등)은 check_inputs가 거절한다
FEATURE_COLUMNS = (
    "ret_1m",
    "ret_5m",
    "ret_15m",
    "rv_15m",
    "range_1m",
    "vol_ratio_60",
    "trade_count_ratio_60",
    "buy_ratio_1m",
    "buy_ratio_5m",
    "active_minutes_60",
    "spread_bps_avg",
    "imbalance_close",
    "ob_missing",
    "hour_kst",
    "is_weekend",
    "btc_ret_1m",
    "btc_rv_15m",
    "mkt_rv_15m",
    "corr_btc_60",
)


def _div(a, b):
    return None if a is None or b is None or b == 0 else a / b


def _ln_ratio(a, b):
    return None if not a or not b or a <= 0 or b <= 0 else math.log(a / b)


def _continuous(rows: list[dict], lo: int, hi: int) -> bool:
    """rows[lo..hi]가 1분 간격으로 이어져 있고 공백이 없는지."""
    if lo < 0:
        return False
    for j in range(lo, hi + 1):
        if rows[j].get("has_gap"):
            return False
        if j > lo and rows[j]["minute_start"] - rows[j - 1]["minute_start"] != MINUTE:
            return False
    return True


def _orderbook(ob: list[dict], t_end: datetime, k: int) -> tuple[dict | None, int]:
    """minute_start 순으로 정렬된 호가 요약에서 t_end 전에 받은 마지막 행. (행, 다음 시작 위치)"""
    while k < len(ob) and ob[k]["last_event_at"] <= t_end:
        k += 1
    return (ob[k - 1] if k > 0 else None), k


def market_features(candles: list[dict], orderbook: list[dict] | None = None) -> list[dict]:
    """마켓 하나의 캔들(minute_start 오름차순)로 분마다 피처 한 행을 만든다.

    A-001: 캔들 행 수 = 피처 행 수.

    캔들 칸: market, minute_start(UTC datetime), high, low, close, volume, buy_volume,
    trade_count, has_gap. 호가 칸: minute_start, last_event_at, spread_bps_avg, imbalance_close.
    마켓 간 피처(btc_*, mkt_rv_15m, corr_btc_60)는 cross_market이 채운다.
    """
    ob = sorted(orderbook or [], key=lambda r: r["last_event_at"])
    out, k = [], 0
    for i, c in enumerate(candles):
        t = c["minute_start"]
        t_end = t + MINUTE
        close = c["close"]
        rets = [
            _ln_ratio(candles[j]["close"], candles[j - 1]["close"]) if j >= 1 else None
            for j in range(i - 14, i + 1)
            if j >= 0
        ]
        past = candles[i - LOOKBACK : i] if i >= LOOKBACK else []
        five = candles[max(0, i - 4) : i + 1]
        row = {
            "market": c["market"],
            "minute_start": t,
            "feature_version": FEATURE_VERSION,
            "is_valid": _continuous(candles, i - LOOKBACK, i),
            "ret_1m": _ln_ratio(close, candles[i - 1]["close"]) if i >= 1 else None,
            "ret_5m": _ln_ratio(close, candles[i - 5]["close"]) if i >= 5 else None,
            "ret_15m": _ln_ratio(close, candles[i - 15]["close"]) if i >= 15 else None,
            "rv_15m": (
                statistics.stdev(rets)
                if len(rets) == 15 and all(r is not None for r in rets)
                else None
            ),
            "range_1m": _div(c["high"] - c["low"], close),
            "vol_ratio_60": (
                _div(c["volume"], sum(p["volume"] for p in past) / LOOKBACK) if past else None
            ),
            "trade_count_ratio_60": (
                _div(c["trade_count"], sum(p["trade_count"] for p in past) / LOOKBACK)
                if past
                else None
            ),
            "buy_ratio_1m": _div(c["buy_volume"], c["volume"]),
            "buy_ratio_5m": (
                _div(sum(f["buy_volume"] for f in five), sum(f["volume"] for f in five))
                if len(five) == 5
                else None
            ),
            "active_minutes_60": sum(
                1 for p in candles[max(0, i - LOOKBACK + 1) : i + 1] if p["trade_count"] > 0
            ),
            "hour_kst": t.astimezone(KST).hour,
            "is_weekend": t.astimezone(KST).weekday() >= 5,
        }
        last, k = _orderbook(ob, t_end, k)
        age = (t_end - last["last_event_at"]).total_seconds() if last else None
        missing = last is None or age > OB_MAX_AGE_S or bool(c.get("has_gap"))
        row["ob_age_sec"] = age
        row["ob_missing"] = missing
        row["spread_bps_avg"] = None if missing else last["spread_bps_avg"]
        row["imbalance_close"] = None if missing else last["imbalance_close"]
        out.append(row)
    return out


def _corr(xs: list[float], ys: list[float]):
    try:
        return statistics.correlation(xs, ys)
    except statistics.StatisticsError:
        return None


def cross_market(by_market: dict[str, list[dict]]) -> None:
    """market_features 결과(마켓별)에 BTC·시장 전체 피처를 채운다. 같은 분까지의 값만 쓴다.

    BTC 행이 없거나 유효하지 않은 분은 모든 마켓의 그 분을 is_valid = False로 둔다.
    """
    btc = {r["minute_start"]: r for r in by_market.get(BTC, [])}
    rv_at: dict[datetime, list[float]] = {}
    for rows in by_market.values():
        for r in rows:
            if r["is_valid"] and r["rv_15m"] is not None:
                rv_at.setdefault(r["minute_start"], []).append(r["rv_15m"])
    for rows in by_market.values():
        for i, r in enumerate(rows):
            b = btc.get(r["minute_start"])
            ok = b is not None and b["is_valid"]
            r["btc_ret_1m"] = b["ret_1m"] if ok else None
            r["btc_rv_15m"] = b["rv_15m"] if ok else None
            vals = rv_at.get(r["minute_start"])
            r["mkt_rv_15m"] = statistics.median(vals) if vals else None
            corr = None
            if ok and i >= LOOKBACK - 1:
                pairs = []
                for p in rows[i - LOOKBACK + 1 : i + 1]:
                    q = btc.get(p["minute_start"])
                    if q is None or p["ret_1m"] is None or q["ret_1m"] is None:
                        pairs = []
                        break
                    pairs.append((p["ret_1m"], q["ret_1m"]))
                if len(pairs) == LOOKBACK:
                    corr = _corr([a for a, _ in pairs], [b for _, b in pairs])
            r["corr_btc_60"] = corr
            if not ok:
                r["is_valid"] = False


def future_ranges(candles: list[dict]) -> list[dict]:
    """분마다 다음 5분 변동 폭과 라벨을 쓸 수 있는지(사유)를 구한다. 임계값은 아직 안 씀."""
    out = []
    for i, c in enumerate(candles):
        nxt = candles[i + 1 : i + 1 + HORIZON]
        reason, fr = None, None
        if len(nxt) < HORIZON or not _continuous(candles, i, i + HORIZON):
            reason = "future_gap"
        elif sum(n["trade_count"] for n in nxt) < LABEL_MIN_TRADES:
            reason = "few_trades"
        else:
            fr = _div(max(n["high"] for n in nxt) - min(n["low"] for n in nxt), c["close"])
            if fr is None:
                reason = "future_gap"
        out.append(
            {
                "market": c["market"],
                "minute_start": c["minute_start"],
                "future_range": fr,
                "label_reason": reason,
                "label_ready_at": c["minute_start"] + (HORIZON + 1) * MINUTE,
            }
        )
    return out


def percentile(values: list[float], q: float) -> float:
    """선형 보간 백분위수(numpy 기본값과 같은 방식). q는 0~1."""
    if not values:
        raise ValueError("값이 없음")
    s = sorted(values)
    pos = (len(s) - 1) * q
    lo = math.floor(pos)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def split_bounds(minutes: list[datetime]) -> tuple[datetime, datetime]:
    """시간순 70/15/15의 경계 두 개(val 시작, test 시작)."""
    m = sorted(set(minutes))
    if len(m) < 3:
        raise ValueError("나눌 분이 3개보다 적음")
    n = len(m)
    # round: 0.7 + 0.15가 부동소수로 0.8499…가 되어 한 칸 앞으로 밀리지 않게
    return m[round(n * RATIOS[0])], m[round(n * (RATIOS[0] + RATIOS[1]))]


def split_of(t: datetime, bounds: tuple[datetime, datetime]) -> str | None:
    """분 t가 속한 구간. 경계 앞뒤 EMBARGO분 안이면 None."""
    for b in bounds:
        if b - EMBARGO * MINUTE <= t < b + EMBARGO * MINUTE:
            return None
    if t < bounds[0]:
        return "train"
    return "val" if t < bounds[1] else "test"


def thresholds(rows: list[dict]) -> dict[str, float]:
    """train 행(split, is_valid, future_range가 있는 행)만으로 마켓별 상위 LABEL_TOP 기준값."""
    by: dict[str, list[float]] = {}
    for r in rows:
        if r["split"] == "train" and r["is_valid"] and r["future_range"] is not None:
            by.setdefault(r["market"], []).append(r["future_range"])
    return {m: percentile(v, 1 - LABEL_TOP) for m, v in by.items()}


def label_of(future_range: float | None, threshold: float | None) -> int | None:
    """변동 폭이 0이면 기준값과 상관없이 0(기준값이 0인 마켓이 전부 1이 되지 않게)."""
    if future_range is None or threshold is None:
        return None
    return 1 if future_range > 0 and future_range >= threshold else 0


def build_dataset(features: list[dict], futures: list[dict]) -> tuple[list[dict], dict]:
    """피처와 미래 변동 폭을 붙여 split·label을 단 행과 manifest 일부(기준값·개수)를 만든다.

    A-008: 피처 행 수 = 학습에 쓴 행 + 빠진 행(사유별). 사유는 한 행에 하나(앞 사유 우선).
    """
    fut = {(f["market"], f["minute_start"]): f for f in futures}
    bounds = split_bounds([r["minute_start"] for r in features])
    rows = []
    for r in features:
        f = fut.get((r["market"], r["minute_start"]))
        rows.append(
            {
                **r,
                "split": split_of(r["minute_start"], bounds),
                "future_range": f["future_range"] if f else None,
                "label_reason": f["label_reason"] if f else "future_gap",
            }
        )
    th = thresholds(rows)
    used, dropped = [], Counter()
    for r in rows:
        if not r["is_valid"]:
            dropped["invalid_features"] += 1
        elif r["split"] is None:
            dropped["embargo"] += 1
        elif r["label_reason"]:
            dropped[r["label_reason"]] += 1
        elif r["market"] not in th:
            dropped["no_threshold"] += 1
        else:
            r["label"] = label_of(r["future_range"], th[r["market"]])
            used.append(r)
    manifest = {
        "feature_version": FEATURE_VERSION,
        "label_rule": f"future_range_5m >= p{round((1 - LABEL_TOP) * 100)}(train, per market)",
        "thresholds": th,
        "split": {
            "val_start": bounds[0].isoformat(),
            "test_start": bounds[1].isoformat(),
            "embargo_minutes": EMBARGO,
        },
        "row_counts": dict(Counter(r["split"] for r in used)),
        "dropped": dict(dropped),
        "feature_rows": len(features),
    }
    if len(used) + sum(dropped.values()) != len(features):
        raise AssertionError("A-008 개수가 맞지 않음")
    return used, manifest


def check_inputs(columns, allowed=FEATURE_COLUMNS) -> list[str]:
    """학습 입력 칸 목록을 확인한다. 허용 목록 밖의 칸이 있으면 거절한다(05 4절 누수 방지)."""
    cols = list(columns)
    bad = [c for c in cols if c not in allowed]
    if bad:
        raise ValueError(f"학습 입력에 허용하지 않는 칸: {bad}")
    return cols


def check_dataset(used: list[dict], manifest: dict, columns=FEATURE_COLUMNS) -> list[str]:
    """build_dataset 결과를 쓰기 전에 다시 검사한다(RULES 6절). 빈 목록이면 통과.

    (마켓,분) 중복, 나누기가 경계·embargo와 맞는지, 라벨을 기준값으로 다시 매기면 같은지,
    피처 값이 유한한지(빈 값은 허용), 개수가 manifest와 같은지, 나누기마다 양성·음성이 다 있는지.
    """
    probs: list[str] = []
    th = manifest["thresholds"]
    sp = manifest["split"]
    bounds = (datetime.fromisoformat(sp["val_start"]), datetime.fromisoformat(sp["test_start"]))
    seen: set = set()
    by_split: dict[str, list[int]] = {}
    for r in used:
        key = (r["market"], r["minute_start"])
        if key in seen:
            probs.append(f"중복 {key}")
        seen.add(key)
        if r["split"] != split_of(r["minute_start"], bounds):
            probs.append(f"나누기 어긋남 {key} {r['split']}")
        if r["label"] != label_of(r["future_range"], th.get(r["market"])):
            probs.append(f"라벨 다시 매김과 다름 {key}")
        for c in columns:
            v = r.get(c)
            if v is not None and not isinstance(v, bool) and not math.isfinite(v):
                probs.append(f"유한하지 않은 값 {key} {c}={v}")
        by_split.setdefault(r["split"], []).append(r["label"])
    if sum(manifest["row_counts"].values()) != len(used):
        probs.append(f"개수 manifest {manifest['row_counts']} ≠ 행 {len(used)}")
    for s in ("train", "val", "test"):
        labels = by_split.get(s, [])
        if not labels or sum(labels) in (0, len(labels)):
            probs.append(f"{s}에 양성·음성이 다 있지 않음(행 {len(labels)})")
    return probs[:50]
