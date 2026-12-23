"""노트북 ML(09 9절 B안): 화면 DB 분 표 → features/v2 입력과 마켓별 정규화. 표준 라이브러리만.

학습(ml/train_daily.py)과 1분 예측(ml/live.py)이 같은 함수를 써서 피처·정규화가 어긋나지 않게 한다.
"""

from __future__ import annotations

import json
import math
import statistics
from datetime import UTC, datetime, timedelta

CANDLE_SQL = (
    "SELECT market, minute_start, high, low, close, volume, buy_volume, trade_count, has_gap "
    "FROM serve_candle_1m WHERE minute_start >= %(since)s AND minute_start < %(until)s "
    "AND NOT (market = ANY(%(skip)s)) ORDER BY market, minute_start"
)
ORDERBOOK_SQL = (
    "SELECT market, minute_start, last_event_at, spread_bps_avg, imbalance_close, spread_bps_max, "
    "imbalance_avg, bid_size_l1_5_close, ask_size_l1_5_close FROM serve_orderbook_1m "
    "WHERE minute_start >= %(since)s AND minute_start < %(until)s AND NOT (market = ANY(%(skip)s))"
)
# 실시간 1분 집계 표(pipelines/serve_live_1m.py). 확정 표와 칸 순서가 같아 merge_rows로 합친다
LIVE_CANDLE_SQL = CANDLE_SQL.replace("FROM serve_candle_1m ", "FROM serve_candle_1m_live ")
LIVE_ORDERBOOK_SQL = ORDERBOOK_SQL.replace(
    "FROM serve_orderbook_1m ", "FROM serve_orderbook_1m_live "
)
CANDLE_COLS = (
    "market",
    "minute_start",
    "high",
    "low",
    "close",
    "volume",
    "buy_volume",
    "trade_count",
    "has_gap",
)
ORDERBOOK_COLS = (
    "market",
    "minute_start",
    "last_event_at",
    "spread_bps_avg",
    "imbalance_close",
    "spread_bps_max",
    "imbalance_avg",
    "bid_size_l1_5_close",
    "ask_size_l1_5_close",
)
PREDICTION_UPSERT = (
    "INSERT INTO serve_prediction (market, minute_start, prob, model_version, predicted_at) "
    "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (market, minute_start) DO UPDATE SET "
    "prob = EXCLUDED.prob, model_version = EXCLUDED.model_version, "
    "predicted_at = EXCLUDED.predicted_at"
)


def _num(v):
    return None if v is None else float(v)


def _utc(t: datetime) -> datetime:
    return t.replace(tzinfo=UTC) if t.tzinfo is None else t.astimezone(UTC)


def merge_rows(confirmed, live) -> list:
    """확정 행과 실시간 행을 (market, minute_start)로 합친다. 같은 분이면 확정 행을 쓴다."""
    have = {(r[0], _utc(r[1])) for r in confirmed}
    return list(confirmed) + [r for r in live if (r[0], _utc(r[1])) not in have]


def to_candles(rows) -> dict[str, list[dict]]:
    """CANDLE_COLS 순서의 행 → 마켓별 캔들 dict(시간순). buy_volume이 없으면 공백으로 본다."""
    out: dict[str, list[dict]] = {}
    for r in rows:
        d = dict(zip(CANDLE_COLS, r, strict=True))
        for c in ("high", "low", "close", "volume", "buy_volume"):
            d[c] = _num(d[c])
        d["minute_start"] = _utc(d["minute_start"])
        d["trade_count"] = int(d["trade_count"] or 0)
        d["has_gap"] = bool(d["has_gap"]) or d["buy_volume"] is None
        if (
            d["buy_volume"] is None
        ):  # 칸이 생기기 전에 복사된 분: 합계가 깨지지 않게 0, 공백이라 안 씀
            d["buy_volume"] = 0.0
        out.setdefault(d["market"], []).append(d)
    for v in out.values():
        v.sort(key=lambda d: d["minute_start"])
    return out


def to_books(rows) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    for r in rows:
        d = dict(zip(ORDERBOOK_COLS, r, strict=True))
        if d["last_event_at"] is None:
            continue
        d["minute_start"] = _utc(d["minute_start"])
        d["last_event_at"] = _utc(d["last_event_at"])
        for c in ORDERBOOK_COLS[3:]:
            d[c] = _num(d[c])
        out.setdefault(d["market"], []).append(d)
    return out


def _finite(v) -> bool:
    return v is not None and not isinstance(v, bool) and math.isfinite(v)


def split_rows(candles, books, test_start):
    """피처·미래 폭 → (train 행, test 행, 마켓별 기준값). train_daily가 쓴다.

    예전(전체 마켓의 미래 폭을 한 사전에 모으고 피처 행을 통째로 들고 있음)과 값이 같고, 메모리를
    줄이려고 미래 폭은 마켓마다 구해 바로 버리고 행에는 모델에 쓰는 칸만 남긴다(09 M118).
    계획 정지 구간(plan.EXCLUDE_WINDOWS)은 train·시험 모두에서 뺀다(RULES 6절 3).
    """
    import plan
    import v1
    import v2

    feats = {m: v2.market_features(candles[m], books.get(m)) for m in candles}
    v2.cross_market(feats)
    cols = v2.FEATURE_COLUMNS
    train_end = test_start - v1.EMBARGO * v1.MINUTE
    train, test = [], []
    for m in list(feats):
        rows = feats.pop(m)
        fut = {f["minute_start"]: f for f in v2.future_ranges(candles[m])}
        for r in rows:
            f = fut.get(r["minute_start"])
            if not r["is_valid"] or f is None or f["label_reason"]:
                continue
            if plan.excluded(r["minute_start"]):
                continue
            slim = {c: r.get(c) for c in cols}
            slim["market"] = r["market"]
            slim["minute_start"] = r["minute_start"]
            slim["future_range"] = f["future_range"]
            if f["label_ready_at"] <= train_end:
                train.append(slim)
            elif r["minute_start"] >= test_start:
                test.append(slim)
    by: dict[str, list[float]] = {}
    for r in train:
        by.setdefault(r["market"], []).append(r["future_range"])
    th = {m: v1.percentile(v, 1 - v1.LABEL_TOP) for m, v in by.items()}
    for r in train + test:
        r["label"] = v1.label_of(r["future_range"], th.get(r["market"]))
    return (
        [r for r in train if r["label"] is not None],
        [r for r in test if r["label"] is not None],
        th,
    )


def read_inputs(conn, p) -> tuple[dict, dict]:
    """캔들·호가를 서버 쪽 커서로 조금씩 받아 바로 dict로 바꾼다(원본 행 목록을 따로 들지 않음)."""
    with conn.cursor(name="ml_candles") as cur:
        cur.itersize = 20000
        cur.execute(CANDLE_SQL, p)
        candles = to_candles(cur)
    with conn.cursor(name="ml_books") as cur:
        cur.itersize = 20000
        cur.execute(ORDERBOOK_SQL, p)
        books = to_books(cur)
    return candles, books


def fit_norm(rows: list[dict], cols, scale_cols) -> dict:
    """train 행으로 빈 값 채울 중앙값(칸별)과 마켓별 나눌 값(|값|의 중앙값, 0이면 1)을 구한다."""
    med = {}
    for c in cols:
        vals = [float(r[c]) for r in rows if _finite(r.get(c)) or isinstance(r.get(c), bool)]
        med[c] = statistics.median(vals) if vals else 0.0
    scale: dict[str, dict[str, float]] = {}
    by: dict[str, list[dict]] = {}
    for r in rows:
        by.setdefault(r["market"], []).append(r)
    for m, rs in by.items():
        scale[m] = {}
        for c in scale_cols:
            vals = [abs(float(r[c])) for r in rs if _finite(r.get(c))]
            s = statistics.median(vals) if vals else 0.0
            scale[m][c] = s if s > 0 else 1.0
    return {"cols": list(cols), "scale_cols": list(scale_cols), "med": med, "scale": scale}


def vector(row: dict, norm: dict) -> list[float] | None:
    """피처 한 행 → 모델 입력(원래 칸 + 마켓별로 나눈 칸). 정규화를 모르는 마켓이면 None."""
    sc = norm["scale"].get(row["market"])
    if sc is None:
        return None
    base = []
    for c in norm["cols"]:
        v = row.get(c)
        base.append(float(v) if _finite(v) or isinstance(v, bool) else norm["med"][c])
    idx = {c: i for i, c in enumerate(norm["cols"])}
    return base + [base[idx[c]] / sc[c] for c in norm["scale_cols"]]


def shared_rows(rows: list[dict], *norms: dict) -> list[dict]:
    """모든 모델이 정규화를 아는 마켓의 행만. 모델끼리는 같은 행으로 비교해야 한다(09 M117)."""
    return [r for r in rows if all(r["market"] in n["scale"] for n in norms)]


def latest_valid(features: dict[str, list[dict]], minute: datetime) -> list[dict]:
    """마켓마다 그 분의 피처 행(유효한 것만)."""
    out = []
    for rows in features.values():
        for r in reversed(rows):
            if r["minute_start"] == minute:
                if r["is_valid"]:
                    out.append(r)
                break
            if r["minute_start"] < minute:
                break
    return out


def better(new: dict, cur: dict | None, min_gain: float = 0.0) -> bool:
    """같은 시험 날 PR-AUC로 교체 여부(05 6절: 나을 때만 교체). 지금 모델이 없으면 교체."""
    if cur is None:
        return True
    return new["pr_auc"] > cur["pr_auc"] + min_gain


def dump_meta(meta: dict) -> str:
    return json.dumps(meta, ensure_ascii=False, default=str, sort_keys=True)


def seconds_until(now: datetime, hhmm: str) -> int:
    """now 다음의 UTC hh:mm까지 초(같은 분이면 하루 뒤). 매일 재학습 시각에 씀."""
    h, m = (int(x) for x in hhmm.split(":"))
    nxt = now.replace(hour=h, minute=m, second=0, microsecond=0)
    if nxt <= now:
        nxt += timedelta(days=1)
    return int((nxt - now).total_seconds())


def seconds_to_offset(now: datetime, offset_s: float) -> float:
    """다음 '분 + offset_s초'까지 초. 1분 예측을 실시간 집계가 분을 쓴 직후에 맞춘다."""
    nxt = now.replace(second=0, microsecond=0) + timedelta(seconds=offset_s)
    while nxt <= now:
        nxt += timedelta(minutes=1)
    return (nxt - now).total_seconds()


def end_read(conn) -> bool:
    """열려 있는 트랜잭션을 닫는다. 예측을 쓰지 않은 분(새 분 없음 등)은 읽기만 하고
    커밋이 없어 트랜잭션이 열린 채 남고, 그 사이 serve-sync 시작 때 표 정의(ALTER)가
    잠금에서 막힌다(14 T-031).
    psycopg TransactionStatus: 0 IDLE, 1 ACTIVE, 2 INTRANS, 3 INERROR."""
    if int(conn.info.transaction_status) == 0:
        return False
    conn.rollback()
    return True
