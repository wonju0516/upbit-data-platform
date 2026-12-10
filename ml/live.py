"""노트북 1분 예측(05 6·7절, 09 9절 B안): 화면 DB 최근 90분 → v2 피처 → 모델 → serve_prediction.

확정 분 표(Gold 경로, 평소 4~5분 늦음, 09 M72)에 실시간 1분 집계(serve_*_1m_live)를 덧붙여, 예측은
분이 끝나고 몇 초 뒤 기준이다. 같은 분이 확정되면 확정 값을 쓴다. --no-live면 확정 분 표만 쓴다.
모델 파일은 ml/train_daily.py가 바꾸며, current.json이 바뀌면 다시 읽는다.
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
import v1  # noqa: E402
import v2  # noqa: E402

KEEP_DAYS = 30


def _rows(conn, sql: str, live_sql: str, p: dict, live: bool) -> list:
    rows = conn.execute(sql, p).fetchall()
    return sd.merge_rows(rows, conn.execute(live_sql, p).fetchall()) if live else rows


def predict_once(conn, bundle, now: datetime, live: bool = True) -> dict:
    import numpy as np

    until = now.replace(second=0, microsecond=0)
    p = {"since": until - timedelta(minutes=90), "until": until, "skip": list(plan.STABLECOINS)}
    known = set(bundle["norm"]["scale"])
    raw = _rows(conn, sd.CANDLE_SQL, sd.LIVE_CANDLE_SQL, p, live)
    candles = {m: v for m, v in sd.to_candles(raw).items() if m in known}
    books = sd.to_books(_rows(conn, sd.ORDERBOOK_SQL, sd.LIVE_ORDERBOOK_SQL, p, live))
    if v1.BTC not in candles:
        return {"skipped": "BTC 분 없음"}
    feats = {m: v2.market_features(candles[m], books.get(m)) for m in candles}
    v2.cross_market(feats)
    minute = candles[v1.BTC][-1]["minute_start"]
    rows = sd.latest_valid(feats, minute)
    pairs = [(r, sd.vector(r, bundle["norm"])) for r in rows]
    pairs = [(r, x) for r, x in pairs if x is not None]
    if not pairs:
        return {"minute": minute.isoformat(), "predicted": 0}
    prob = bundle["model"].predict_proba(np.array([x for _, x in pairs]))[:, 1]
    at = datetime.now(UTC)
    with conn.cursor() as cur:
        cur.executemany(
            sd.PREDICTION_UPSERT,
            [
                (r["market"], minute, float(q), bundle["version"], at)
                for (r, _), q in zip(pairs, prob, strict=True)
            ],
        )
    conn.commit()
    return {
        "minute": minute.isoformat(),
        "predicted": len(pairs),
        "lag_s": round((at - minute).total_seconds()),
        "max_prob": round(float(prob.max()), 3),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--models-dir", default="/models")
    ap.add_argument("--every", type=int, default=60)
    ap.add_argument("--schema", default="", help="시작할 때 실행할 표 정의 SQL")
    ap.add_argument("--no-live", action="store_true", help="실시간 1분 집계 없이 확정 분만")
    ap.add_argument(
        "--offset",
        type=float,
        default=8.0,
        help="매분 몇 초에 예측할지(실시간 집계는 분 끝 약 5~7초 뒤 씀)",
    )
    a = ap.parse_args()
    dsn = os.environ.get("UPBIT_SERVE_DSN")
    if not dsn:
        ap.error("UPBIT_SERVE_DSN 환경 변수가 필요합니다")
    import psycopg

    cur_path = os.path.join(a.models_dir, "current.json")
    loaded, bundle, last_prune = None, None, 0.0
    with psycopg.connect(dsn) as conn:
        if a.schema:
            with open(a.schema, encoding="utf-8") as f:
                conn.execute(f.read())
            conn.commit()
        while True:
            t0 = time.time()
            try:
                info = json.load(open(cur_path, encoding="utf-8"))
                if info["version"] != loaded:
                    bundle = joblib.load(os.path.join(a.models_dir, info["file"]))
                    loaded = info["version"]
                    print(f"MODEL {loaded}", flush=True)
                out = predict_once(conn, bundle, datetime.now(UTC), live=not a.no_live)
                if time.time() - last_prune > 3600:
                    cut = datetime.now(UTC) - timedelta(days=KEEP_DAYS)
                    conn.execute("DELETE FROM serve_prediction WHERE minute_start < %s", (cut,))
                    conn.commit()
                    last_prune = time.time()
            except FileNotFoundError:
                out = {"skipped": "모델 없음(train_daily 먼저)"}
            except Exception as e:  # 한 번 실패로 서비스를 끄지 않음(다음 분에 다시)
                conn.rollback()
                out = {"error": f"{type(e).__name__}: {e}"}
            sd.end_read(conn)
            out["seconds"] = round(time.time() - t0, 1)
            print(f"LIVE {json.dumps(out, ensure_ascii=False)}", flush=True)
            if a.no_live:
                time.sleep(max(1.0, a.every - (time.time() - t0)))
            else:
                time.sleep(sd.seconds_to_offset(datetime.now(UTC), a.offset))


if __name__ == "__main__":
    sys.exit(main())
