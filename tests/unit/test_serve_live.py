"""pipelines/serve_live.py의 순수 함수 시험. Kafka·DB를 쓰지 않는다."""

import json
import sys
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipelines"))
import serve_live as sl  # noqa: E402


def env(payload, producer="producer-a"):
    head = {"msg_type": "ticker", "producer_id": producer, "received_at_ms": 1}
    return (json.dumps(head)[:-1] + ',"payload":' + payload + "}").encode()


TICK = (
    '{"type":"ticker","code":"KRW-BTC","trade_price":140000000.5,"signed_change_rate":-0.0123,'
    '"acc_trade_price_24h":123456789012.12345678,"timestamp":1796648313504,"stream_type":"REALTIME"}'
)


class ParseTest(unittest.TestCase):
    def test_ticker_becomes_row_without_float_loss(self):
        r = sl.parse(env(TICK))
        self.assertEqual(r["market"], "KRW-BTC")
        self.assertEqual(r["trade_price"], Decimal("140000000.5"))
        self.assertEqual(r["acc_trade_price_24h"], Decimal("123456789012.12345678"))
        self.assertEqual(r["event_at"], datetime(2026, 12, 7, 12, 58, 33, 504000, timezone.utc))

    def test_bad_or_test_messages_are_skipped(self):
        self.assertIsNone(sl.parse(env(TICK, producer="producer-test")))  # 11 M-003
        self.assertIsNone(sl.parse(b"not json"))
        self.assertIsNone(sl.parse(None))
        self.assertIsNone(sl.parse(env('{"code":"KRW-BTC","timestamp":1}')))  # 가격 없음
        self.assertIsNone(sl.parse(env('{"code":"KRW-BTC","trade_price":1,"timestamp":"x"}')))
        self.assertIsNone(sl.parse(env('"string payload"')))


class LatestTest(unittest.TestCase):
    def test_older_value_does_not_overwrite(self):
        t1 = datetime(2026, 12, 7, 0, 0, 1, tzinfo=timezone.utc)
        t2 = datetime(2026, 12, 7, 0, 0, 2, tzinfo=timezone.utc)
        new = {"market": "KRW-BTC", "trade_price": 2, "event_at": t2}
        old = {"market": "KRW-BTC", "trade_price": 1, "event_at": t1}
        latest: dict = {}
        sl.keep_latest(latest, new)
        sl.keep_latest(latest, old)
        sl.keep_latest(latest, None)
        self.assertEqual(latest["KRW-BTC"]["trade_price"], 2)

    def test_params_follow_columns_and_db_keeps_newer(self):
        r = sl.parse(env(TICK))
        self.assertEqual(sl.params({"KRW-BTC": r})[0][0], "KRW-BTC")
        self.assertEqual(len(sl.params({"KRW-BTC": r})[0]), len(sl.COLS))
        self.assertIn("WHERE serve_ticker_live.event_at <= EXCLUDED.event_at", sl.UPSERT)

    def test_schema_has_table(self):
        sql = (Path(__file__).resolve().parents[2] / "api" / "schema.sql").read_text("utf-8")
        self.assertIn("CREATE TABLE IF NOT EXISTS serve_ticker_live", sql)
        for c in sl.COLS:
            self.assertIn(c, sql)


if __name__ == "__main__":
    unittest.main()
