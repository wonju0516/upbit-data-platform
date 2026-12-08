"""화면용 실시간 현재가: Kafka 현재가를 마켓별 마지막 값으로 몇 초마다 serve_ticker_live에 넣는다.

확정 1분 캔들은 Bronze → Silver → Gold → serve를 거쳐 평소 4~5분 늦다(09 M72). 화면의 현재가만
이 짧은 경로로 보낸다(09 M90). 검증 전 원본 값이고, 마켓당 1행을 덮어쓰므로 쌓이지 않는다.
- 시작할 때 토픽 끝에서부터 읽는다(지난 값은 표에 이미 있음). 오프셋은 저장하지 않는다.
- 같은 마켓은 업비트 시각(timestamp)이 더 늦은 값만 남긴다(늦게 온 옛 값이 덮지 않게, DB에서도).
- 시험 수집기(producer_id가 producer-a가 아님, 11 M-003)의 메시지는 쓰지 않는다.
접속 정보는 환경 변수 UPBIT_SERVE_DSN에만 둔다(파일·로그에 쓰지 않음).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal

TOPIC = "upbit.ticker.raw"
PRODUCER = "producer-a"
COLS = ("market", "trade_price", "signed_change_rate", "acc_trade_price_24h", "event_at")
UPSERT = (
    "INSERT INTO serve_ticker_live (market, trade_price, signed_change_rate,"
    " acc_trade_price_24h, event_at, synced_at) VALUES (%s, %s, %s, %s, %s, now())"
    " ON CONFLICT (market) DO UPDATE SET trade_price = EXCLUDED.trade_price,"
    " signed_change_rate = EXCLUDED.signed_change_rate,"
    " acc_trade_price_24h = EXCLUDED.acc_trade_price_24h, event_at = EXCLUDED.event_at,"
    " synced_at = now() WHERE serve_ticker_live.event_at <= EXCLUDED.event_at"
)


def parse(value: bytes | None) -> dict | None:
    """봉투(ingest/producer.envelope) 하나 → 표 한 행. 쓸 수 없는 메시지는 None."""
    try:
        d = json.loads(value, parse_float=Decimal)
        p = d["payload"]
        if d.get("producer_id") != PRODUCER or not isinstance(p, dict):
            return None
        market, price, ts = p.get("code"), p.get("trade_price"), p.get("timestamp")
        if not isinstance(market, str) or price is None or not isinstance(ts, int):
            return None
        return {
            "market": market,
            "trade_price": Decimal(price),
            "signed_change_rate": p.get("signed_change_rate"),
            "acc_trade_price_24h": p.get("acc_trade_price_24h"),
            "event_at": datetime.fromtimestamp(ts / 1000, timezone.utc),
        }
    except (ValueError, TypeError, KeyError, ArithmeticError):
        return None


def keep_latest(latest: dict[str, dict], row: dict | None) -> None:
    """마켓마다 업비트 시각이 가장 늦은 행만 남긴다."""
    if row is None:
        return
    old = latest.get(row["market"])
    if old is None or row["event_at"] >= old["event_at"]:
        latest[row["market"]] = row


def params(rows: dict[str, dict]) -> list[tuple]:
    return [tuple(r[c] for c in COLS) for r in rows.values()]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bootstrap", default="kafka-1:19092,kafka-2:19092,kafka-3:19092")
    ap.add_argument("--every", type=float, default=2.0, help="DB에 쓰는 간격(초)")
    ap.add_argument("--schema", default="", help="시작할 때 실행할 표 정의 SQL 파일")
    a = ap.parse_args()
    dsn = os.environ.get("UPBIT_SERVE_DSN")
    if not dsn:
        print("UPBIT_SERVE_DSN이 없습니다", file=sys.stderr)
        return 2

    import psycopg
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": a.bootstrap,
            "group.id": "serve-live",
            # 읽은 위치를 커밋만 한다(밀림이 Kafka UI·그룹 조회에 보이게).
            # 시작 위치는 on_assign이 정하므로 커밋한 위치로 이어 읽지는 않는다(2026-12-08)
            "enable.auto.commit": True,
            "auto.commit.interval.ms": 5000,
            "auto.offset.reset": "latest",
        }
    )
    # 늘 끝에서부터(지난 값은 표에 있음): 저장한 오프셋을 쓰지 않는다
    consumer.subscribe([TOPIC], on_assign=lambda c, ps: c.assign([_end(p) for p in ps]))
    with psycopg.connect(dsn, autocommit=True) as conn:
        if a.schema:
            with open(a.schema, encoding="utf-8") as f:
                conn.execute(f.read())
        latest: dict[str, dict] = {}
        last = time.monotonic()
        while True:
            for msg in consumer.consume(num_messages=2000, timeout=0.5):
                if msg.error() is None:
                    keep_latest(latest, parse(msg.value()))
            if latest and time.monotonic() - last >= a.every:
                with conn.cursor() as cur:
                    cur.executemany(UPSERT, params(latest))
                latest.clear()
                last = time.monotonic()


def _end(p):
    from confluent_kafka import OFFSET_END

    p.offset = OFFSET_END
    return p


if __name__ == "__main__":
    sys.exit(main())
