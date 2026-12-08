"""노트북 매일 재학습(05 6절, 09 9절 B안): 화면 DB 최근 N일 → v2 피처·라벨 → 나을 때만 교체.

마지막 test_hours를 시험 구간으로 두고 그 앞(10분 띄움)으로 학습한다. 기준값(상위 20%)·정규화도
학습 구간으로만 구한다.
같은 시험 구간에서 지금 모델보다 PR-AUC가 높을 때만 current.json을 바꾼다.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import UTC, datetime, timedelta

sys.path.insert(0, "/app/features")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import joblib  # noqa: E402
import plan  # noqa: E402
import serve_data as sd  # noqa: E402
import train_wf  # noqa: E402
import v1  # noqa: E402
import v2  # noqa: E402

MODEL_PARAMS = plan.SEARCH_GRID[11]  # 09 M93 제안: 잎 7·학습률 0.05·300회


def build_rows(candles, books, test_start):
    """피처·미래 폭 → (train 행, test 행). 둘 다 is_valid이고 라벨을 쓸 수 있는 행만."""
    feats = {m: v2.market_features(candles[m], books.get(m)) for m in candles}
    v2.cross_market(feats)
    fut = {
        (f["market"], f["minute_start"]): f for m in candles for f in v2.future_ranges(candles[m])
    }
    train_end = test_start - v1.EMBARGO * v1.MINUTE
    train, test = [], []
    for rows in feats.values():
        for r in rows:
            f = fut.get((r["market"], r["minute_start"]))
            if not r["is_valid"] or f is None or f["label_reason"]:
                continue
            r["future_range"] = f["future_range"]
            if f["label_ready_at"] <= train_end:
                train.append(r)
            elif r["minute_start"] >= test_start:
                test.append(r)
    th = {}
    for m in {r["market"] for r in train}:
        th[m] = v1.percentile(
            [r["future_range"] for r in train if r["market"] == m], 1 - v1.LABEL_TOP
        )
    for r in train + test:
        r["label"] = v1.label_of(r["future_range"], th.get(r["market"]))
    return (
        [r for r in train if r["label"] is not None],
        [r for r in test if r["label"] is not None],
        th,
    )


def evaluate(bundle, rows):
    import numpy as np

    xs, ys = [], []
    for r in rows:
        x = sd.vector(r, bundle["norm"])
        if x is not None:
            xs.append(x)
            ys.append(r["label"])
    if not xs or len(set(ys)) < 2:
        return None
    p = bundle["model"].predict_proba(np.array(xs))[:, 1]
    res = train_wf.score(np.array(ys), p, True)
    res["rows"] = len(ys)
    return res


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--test-hours", type=int, default=24)
    ap.add_argument("--top", type=int, default=60, help="학습 구간 거래대금 상위 마켓 수(+BTC)")
    ap.add_argument("--models-dir", default="/models")
    ap.add_argument("--threads", type=int, default=6)
    ap.add_argument(
        "--at", default="", help="UTC HH:MM마다 되풀이(비우면 한 번). 일일 배치(01:30 UTC) 뒤로 둠"
    )
    a = ap.parse_args()
    dsn = os.environ.get("UPBIT_SERVE_DSN")
    if not dsn:
        ap.error("UPBIT_SERVE_DSN 환경 변수가 필요합니다")
    if not a.at:
        return run_once(a, dsn)
    cur = os.path.join(a.models_dir, "current.json")
    if not os.path.exists(cur):  # 모델이 없으면 기다리지 않고 바로 한 번
        run_once(a, dsn)
    while True:
        wait = sd.seconds_until(datetime.now(UTC), a.at)
        print(f"NEXT {wait}s", flush=True)
        time.sleep(wait)
        try:
            run_once(a, dsn)
        except Exception as e:  # 하루 실패로 서비스를 끄지 않음(지금 모델을 계속 씀)
            print(f"FAIL {type(e).__name__}: {e}", flush=True)


def run_once(a, dsn) -> int:
    import numpy as np
    import psycopg

    t0 = time.time()
    until = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=15)
    since = until - timedelta(days=a.days)
    test_start = until - timedelta(hours=a.test_hours)
    p = {"since": since, "until": until, "skip": list(plan.STABLECOINS)}
    with psycopg.connect(dsn) as conn:
        candles = sd.to_candles(conn.execute(sd.CANDLE_SQL, p).fetchall())
        books = sd.to_books(conn.execute(sd.ORDERBOOK_SQL, p).fetchall())
    read_s = time.time() - t0
    notional = {
        m: sum(c["close"] * c["volume"] for c in cs if c["minute_start"] < test_start)
        for m, cs in candles.items()
    }
    keep = set(plan.pick_markets(notional, a.top, v1.BTC))
    candles = {m: v for m, v in candles.items() if m in keep}
    t1 = time.time()
    train, test, th = build_rows(candles, books, test_start)
    feat_s = time.time() - t1
    cols = v2.check_inputs(v2.FEATURE_COLUMNS)
    scale_cols = [c for c in train_wf.SCALE if c in cols]
    norm = sd.fit_norm(train, cols, scale_cols)
    X = np.array([sd.vector(r, norm) for r in train])
    y = np.array([r["label"] for r in train])
    t2 = time.time()
    model = train_wf.gbm(60, a.threads, **MODEL_PARAMS)
    model.fit(X, y)
    fit_s = time.time() - t2
    version = f"m-{datetime.now(UTC):%Y%m%d-%H%M}"
    new = {"model": model, "norm": norm, "version": version}
    new_score = evaluate(new, test)

    os.makedirs(a.models_dir, exist_ok=True)
    cur_path = os.path.join(a.models_dir, "current.json")
    cur, cur_score = None, None
    if os.path.exists(cur_path):
        info = json.load(open(cur_path, encoding="utf-8"))
        cur = joblib.load(os.path.join(a.models_dir, info["file"]))
        cur_score = evaluate(cur, test)
    replaced = new_score is not None and sd.better(new_score, cur_score)
    meta = {
        "version": version,
        "trained_at": datetime.now(UTC).isoformat(),
        "since": since.isoformat(),
        "test_start": test_start.isoformat(),
        "until": until.isoformat(),
        "markets": sorted(keep),
        "feature_version": v2.FEATURE_VERSION,
        "params": MODEL_PARAMS,
        "rows_train": len(train),
        "rows_test": len(test),
        "pos_train": float(y.mean()) if len(y) else None,
        "new": new_score,
        "current": cur_score,
        "current_version": cur["version"] if cur else None,
        "replaced": replaced,
        "timing_s": {
            "read": round(read_s, 1),
            "features": round(feat_s, 1),
            "fit": round(fit_s, 1),
            "total": round(time.time() - t0, 1),
        },
    }
    if replaced:
        new["meta"] = meta
        joblib.dump(new, os.path.join(a.models_dir, f"{version}.joblib"))
        tmp = cur_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"file": f"{version}.joblib", "version": version}, f)
        os.replace(tmp, cur_path)
    with open(os.path.join(a.models_dir, "history.jsonl"), "a", encoding="utf-8") as f:
        f.write(sd.dump_meta(meta) + "\n")
    print("RESULT", sd.dump_meta(meta), flush=True)
    return 0 if new_score is not None else 1


if __name__ == "__main__":
    sys.exit(main())
