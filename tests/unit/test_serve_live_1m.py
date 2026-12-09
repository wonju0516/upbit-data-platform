"""pipelines/serve_live_1m.py의 순수 함수 시험. Kafka·DB를 쓰지 않는다."""

import json
import re
import sys
import unittest
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipelines"))
import serve_live_1m as sl  # noqa: E402

T0 = 1796700000000 // 60000 * 60000  # 분 시작


def env(payload: dict, producer="producer-a", source="upbit_ws", recv=None):
    head = {"source": source, "producer_id": producer, "received_at_ms": recv or T0 + 999_999}
    return (json.dumps(head)[:-1] + ',"payload":' + json.dumps(payload) + "}").encode()


def trade(seq, ms, price, vol, side="BID", market="KRW-BTC", **kw):
    p = {
        "code": market,
        "sequential_id": seq,
        "trade_timestamp": ms,
        "timestamp": ms + 5,
        "trade_price": price,
        "trade_volume": vol,
        "ask_bid": side,
    }
    return sl.parse_trade(env(p, **kw))


def book(ms, ask1=101.0, bid1=99.0, asz=1.0, bsz=3.0, market="KRW-BTC", n=30):
    units = [
        {"ask_price": ask1 + i, "bid_price": bid1 - i, "ask_size": asz, "bid_size": bsz}
        for i in range(n)
    ]
    return sl.parse_book(env({"code": market, "timestamp": ms, "orderbook_units": units}))


class ParseTest(unittest.TestCase):
    def test_trade_keeps_decimal_and_uses_trade_timestamp(self):
        t = trade(1, T0 + 10, 100.5, 0.12345678)
        self.assertEqual(t["price"], Decimal("100.5"))
        self.assertEqual(t["volume"], Decimal("0.12345678"))
        self.assertEqual(t["ms"], T0 + 10)

    def test_rest_trade_uses_timestamp(self):
        t = trade(1, T0 + 10, 100, 1, source="upbit_rest")
        self.assertEqual(t["ms"], T0 + 15)

    def test_bad_trades_are_dropped(self):
        self.assertIsNone(trade(1, T0, 100, 1, producer="producer-t"))  # 다른 수집기 M-003
        self.assertIsNone(trade(1, T0, 0, 1))
        self.assertIsNone(trade(1, T0, 100, 0))
        self.assertIsNone(trade(1, T0, 100, 1, side="X"))
        self.assertIsNone(trade(1, T0, 100, 1, market="BTC-ETH"))
        self.assertIsNone(trade(1, T0 + 700_000, 100, 1, recv=T0))  # 수신보다 10분 넘게 앞섬
        self.assertIsNone(sl.parse_trade(b"not json"))

    def test_book_matches_silver_formula(self):
        o = book(T0 + 1)
        self.assertAlmostEqual(o["spread_bps"], 2 / 100 * 10000)
        self.assertAlmostEqual(o["imbalance_30"], (90 - 30) / 120)
        self.assertEqual(o["bid_size_l1_5"], 15.0)
        self.assertEqual(o["ask_size_l1_5"], 5.0)

    def test_bad_books_are_dropped(self):
        self.assertIsNone(book(T0, n=29))  # LEVELS_INVALID
        self.assertIsNone(book(T0, ask1=99.0, bid1=99.0))  # CROSSED_BOOK

    def test_gap_only_unrecovered_trade_gaps(self):
        g = {"producer_id": "producer-a", "msg_type": "trade", "gap_start_ms": 1, "gap_end_ms": 2}
        self.assertEqual(sl.parse_gap(json.dumps(g).encode()), (1, 2))
        ok = dict(g, recoverable=True, backfill_failed_markets=0)
        self.assertIsNone(sl.parse_gap(json.dumps(ok).encode()))
        self.assertIsNone(sl.parse_gap(json.dumps(dict(g, msg_type="orderbook")).encode()))
        self.assertIsNone(sl.parse_gap(b"{"))


class MinutesTest(unittest.TestCase):
    def test_candle_like_gold(self):
        m = sl.Minutes(T0, {})
        for t in (
            trade(2, T0 + 20, 105, 1, "ASK"),
            trade(1, T0 + 10, 100, 2, "BID"),
            trade(3, T0 + 30, 98, 1, "BID"),
            trade(3, T0 + 30, 98, 1, "BID"),  # 같은 sequential_id는 한 번만
        ):
            m.add_trade(t)
        candles, _ = m.close_until(T0 + 60_000 + 5_000, 5_000)
        (r,) = candles
        self.assertEqual((r["open"], r["high"], r["low"], r["close"]), (100, 105, 98, 98))
        self.assertEqual(r["volume"], Decimal(4))
        self.assertEqual(r["buy_volume"], Decimal(3))
        self.assertEqual(r["trade_count"], 3)
        self.assertFalse(r["is_filled"])

    def test_not_closed_before_grace(self):
        m = sl.Minutes(T0, {})
        m.add_trade(trade(1, T0 + 10, 100, 1))
        self.assertEqual(m.close_until(T0 + 64_999, 5_000), ([], []))

    def test_empty_minute_filled_with_last_close(self):
        m = sl.Minutes(T0, {"KRW-ETH": Decimal(50)})
        m.add_trade(trade(1, T0 + 10, 100, 1))
        candles, _ = m.close_until(T0 + 2 * 60_000 + 5_000, 5_000)
        by = {(r["market"], r["minute_start"]): r for r in candles}
        self.assertTrue(by[("KRW-ETH", T0)]["is_filled"])
        self.assertEqual(by[("KRW-ETH", T0)]["close"], 50)
        self.assertTrue(by[("KRW-BTC", T0 + 60_000)]["is_filled"])
        self.assertEqual(by[("KRW-BTC", T0 + 60_000)]["close"], 100)
        self.assertEqual(by[("KRW-BTC", T0 + 60_000)]["volume"], 0)

    def test_late_trade_rewrites_that_minute(self):
        m = sl.Minutes(T0, {})
        m.add_trade(trade(1, T0 + 10, 100, 1))
        m.close_until(T0 + 65_000, 5_000)
        m.add_trade(trade(2, T0 + 50, 110, 1))
        candles, _ = m.close_until(T0 + 66_000, 5_000)
        (r,) = candles
        self.assertEqual((r["close"], r["trade_count"]), (110, 2))

    def test_gap_marks_minutes_even_after_written(self):
        m = sl.Minutes(T0, {})
        m.add_trade(trade(1, T0 + 10, 100, 1))
        m.close_until(T0 + 65_000, 5_000)
        m.add_gap((T0 + 30_000, T0 + 40_000))
        candles, _ = m.close_until(T0 + 66_000, 5_000)
        self.assertTrue(candles[0]["has_gap"])

    def test_book_summary_like_gold(self):
        m = sl.Minutes(T0, {})
        m.add_book(book(T0 + 1, ask1=101.0, bid1=99.0, bsz=3.0))
        m.add_book(book(T0 + 2, ask1=102.0, bid1=98.0, bsz=1.0))
        _, books = m.close_until(T0 + 65_000, 5_000)
        (b,) = books
        self.assertAlmostEqual(b["spread_bps_avg"], (200 + 400) / 2)
        self.assertAlmostEqual(b["spread_bps_max"], 400)
        self.assertAlmostEqual(b["imbalance_close"], 0.0)  # 마지막 스냅샷(매수=매도)
        self.assertEqual(b["snapshot_count"], 2)
        self.assertEqual(b["last_event_at"], T0 + 2)

    def test_collector_b_fills_and_same_snapshot_counts_once(self):
        self.assertIsNotNone(trade(1, T0, 100, 1, producer="producer-b"))  # A 공백을 채운 B
        m = sl.Minutes(T0, {})
        m.add_book(book(T0 + 1, ask1=101.0, bid1=99.0))
        m.add_book(book(T0 + 1, ask1=101.0, bid1=99.0))  # 같은 스냅샷을 B가 또 보냄
        m.add_book(book(T0 + 2, ask1=102.0, bid1=98.0))
        _, books = m.close_until(T0 + 65_000, 5_000)
        (b,) = books
        self.assertEqual(b["snapshot_count"], 2)
        self.assertAlmostEqual(b["spread_bps_avg"], (200 + 400) / 2)

    def test_old_data_beyond_keep_is_ignored_and_pruned(self):
        m = sl.Minutes(T0, {}, keep_min=2)
        m.add_trade(trade(1, T0 + 10, 100, 1))
        m.close_until(T0 + 10 * 60_000, 5_000)
        m.add_trade(trade(2, T0 + 20, 101, 1))  # 너무 늦음: 버림
        self.assertNotIn(("KRW-BTC", T0), m.trades)
        self.assertNotIn(("KRW-BTC", T0), m.rows)

    def test_minute_before_start_is_never_written(self):
        m = sl.Minutes(T0, {})
        m.add_trade(trade(1, T0 - 3_000, 100, 1))  # 시작 직전 분: 일부만 읽음
        m.add_book(book(T0 - 2_000))
        m.add_trade(trade(2, T0 + 10, 101, 1))
        candles, books = m.close_until(T0 + 65_000, 5_000)
        self.assertEqual([r["minute_start"] for r in candles], [T0])
        self.assertEqual(books, [])

    def test_filled_minute_uses_last_trade_before_start_not_stale_seed(self):
        m = sl.Minutes(T0, {"KRW-ETH": Decimal(50)})  # 확정 표의 늦은 종가
        m.add_trade(trade(1, T0 - 120_000, 52, 1, market="KRW-ETH"))
        m.add_trade(trade(2, T0 - 30_000, 53, 1, market="KRW-ETH"))
        m.add_trade(trade(0, T0 - 200_000, 51, 1, market="KRW-ETH"))  # 더 이른 체결이 늦게 옴
        candles, _ = m.close_until(T0 + 65_000, 5_000)
        (r,) = candles
        self.assertTrue(r["is_filled"])
        self.assertEqual(r["close"], 53)

    def test_late_trade_also_fixes_following_filled_minutes(self):
        m = sl.Minutes(T0, {"KRW-BTC": Decimal(90)})
        m.close_until(T0 + 3 * 60_000 + 5_000, 5_000)  # 0·1·2분 모두 90으로 채움
        m.add_trade(trade(1, T0 + 10, 100, 1))  # 0분 체결이 늦게 옴
        candles, _ = m.close_until(T0 + 3 * 60_000 + 6_000, 5_000)
        got = {r["minute_start"]: (r["close"], r["is_filled"]) for r in candles}
        self.assertEqual(got[T0], (100, False))
        self.assertEqual(got[T0 + 60_000], (100, True))
        self.assertEqual(got[T0 + 120_000], (100, True))

    def test_ready_is_slowest_partition_and_needs_every_topic(self):
        seen = {("t", 0): 100, ("t", 1): 50, ("b", 0): 80}
        self.assertEqual(sl.ready_ms(seen, {"t", "b"}), 50)
        self.assertIsNone(sl.ready_ms({("t", 0): 100}, {"t", "b"}))

    def test_params_turn_ms_into_utc_time(self):
        m = sl.Minutes(T0, {})
        m.add_trade(trade(1, T0 + 10, 100, 1))
        m.add_book(book(T0 + 1))
        candles, books = m.close_until(T0 + 65_000, 5_000)
        (c,) = sl.candle_params(candles)
        self.assertEqual(len(c), len(sl.CANDLE_COLS))
        self.assertEqual(c[1].timestamp() * 1000, T0)
        (b,) = sl.book_params(books)
        self.assertEqual(b[-1].timestamp() * 1000, T0 + 1)


class SchemaTest(unittest.TestCase):
    def test_columns_match_schema(self):
        sql = (Path(__file__).resolve().parents[2] / "api/schema.sql").read_text(encoding="utf-8")
        for table, cols in (
            ("serve_candle_1m_live", sl.CANDLE_COLS),
            ("serve_orderbook_1m_live", sl.BOOK_COLS),
        ):
            body = re.search(rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\n\);", sql, re.S)
            names = [ln.split()[0] for ln in body.group(1).strip().splitlines() if ln.strip()]
            self.assertEqual([c for c in names if c not in ("PRIMARY", "synced_at")], list(cols))


if __name__ == "__main__":
    unittest.main()
