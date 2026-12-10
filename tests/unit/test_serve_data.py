"""ml/serve_data.py 시험: 화면 DB 행 변환, 정규화가 학습 구간만 쓰는지, 모르는 마켓, 교체 기준."""

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ml"))
sys.path.insert(0, str(ROOT / "features"))
import serve_data as sd  # noqa: E402
import v2  # noqa: E402

UTC = timezone.utc
T0 = datetime(2026, 12, 1)  # DB가 시간대 없이 돌려준 경우
M = timedelta(minutes=1)


def crow(m, i, close=100.0, buy=1.0):
    return (m, T0 + i * M, close * 1.01, close * 0.99, close, 2.0, buy, 3, False)


class ConvertTest(unittest.TestCase):
    def test_candles_grouped_sorted_utc(self):
        c = sd.to_candles([crow("KRW-XRP", 1), crow("KRW-XRP", 0), crow("KRW-BTC", 0)])
        self.assertEqual(
            [d["minute_start"] for d in c["KRW-XRP"]],
            [T0.replace(tzinfo=UTC), (T0 + M).replace(tzinfo=UTC)],
        )
        self.assertIsInstance(c["KRW-XRP"][0]["close"], float)

    def test_missing_buy_volume_marks_gap(self):
        """복사 전 날짜(buy_volume 빈 값)는 피처에 쓰지 않도록 공백으로 본다."""
        c = sd.to_candles([crow("KRW-XRP", i, buy=None if i == 70 else 1.0) for i in range(80)])
        self.assertTrue(c["KRW-XRP"][70]["has_gap"])
        self.assertEqual(c["KRW-XRP"][70]["buy_volume"], 0.0)
        f = v2.market_features(c["KRW-XRP"])  # 빈 값이 있어도 계산이 멈추지 않고 그 창은 무효
        self.assertFalse(f[72]["is_valid"])

    def test_books_skip_rows_without_time(self):
        rows = [("KRW-XRP", T0, None, 1, 0, 2, 0, 1, 1), ("KRW-XRP", T0, T0, 1, 0, 2, 0, 1, 1)]
        self.assertEqual(len(sd.to_books(rows)["KRW-XRP"]), 1)


class MergeTest(unittest.TestCase):
    def test_confirmed_wins_and_live_fills_newer_minutes(self):
        confirmed = [crow("KRW-BTC", 0, close=100.0)]
        aware = T0.replace(tzinfo=UTC)
        live = [
            ("KRW-BTC", aware, 1, 1, 999.0, 1, 1, 1, False),  # 같은 분(시간대 달라도): 확정이 이김
            ("KRW-BTC", aware + M, 1, 1, 101.0, 1, 1, 1, False),
        ]
        out = sd.merge_rows(confirmed, live)
        self.assertEqual([r[4] for r in out], [100.0, 101.0])

    def test_live_sql_reads_live_tables_with_same_columns(self):
        self.assertIn("FROM serve_candle_1m_live ", sd.LIVE_CANDLE_SQL)
        self.assertIn("FROM serve_orderbook_1m_live ", sd.LIVE_ORDERBOOK_SQL)
        self.assertEqual(sd.LIVE_CANDLE_SQL.split("FROM")[0], sd.CANDLE_SQL.split("FROM")[0])


class OffsetTest(unittest.TestCase):
    def test_next_minute_plus_offset(self):
        now = datetime(2026, 12, 8, 6, 35, 20, tzinfo=UTC)
        self.assertEqual(sd.seconds_to_offset(now, 8), 48)
        self.assertEqual(sd.seconds_to_offset(now.replace(second=3), 8), 5)
        self.assertEqual(
            sd.seconds_to_offset(now.replace(second=8), 8), 60
        )  # 바로 그 시각이면 다음 분


class NormTest(unittest.TestCase):
    def rows(self):
        return [
            {"market": "A", "x": 1.0, "y": 2.0},
            {"market": "A", "x": 3.0, "y": None},
            {"market": "B", "x": 0.0, "y": 4.0},
        ]

    def test_fit_and_vector(self):
        n = sd.fit_norm(self.rows(), ["x", "y"], ["x"])
        self.assertEqual(n["med"], {"x": 1.0, "y": 3.0})
        self.assertEqual(n["scale"]["A"]["x"], 2.0)
        self.assertEqual(n["scale"]["B"]["x"], 1.0)  # 0이면 1로 나눔
        self.assertEqual(sd.vector({"market": "A", "x": 4.0, "y": None}, n), [4.0, 3.0, 2.0])

    def test_unknown_market_is_skipped(self):
        n = sd.fit_norm(self.rows(), ["x"], ["x"])
        self.assertIsNone(sd.vector({"market": "Z", "x": 1.0}, n))

    def test_inf_is_replaced_by_median(self):
        n = sd.fit_norm(self.rows(), ["x"], [])
        self.assertEqual(sd.vector({"market": "A", "x": float("inf")}, n), [1.0])


class LatestAndSwapTest(unittest.TestCase):
    def test_latest_valid_only_that_minute(self):
        t = T0.replace(tzinfo=UTC)
        f = {
            "A": [{"minute_start": t, "is_valid": True}, {"minute_start": t + M, "is_valid": True}],
            "B": [{"minute_start": t, "is_valid": True}],
            "C": [{"minute_start": t + M, "is_valid": False}],
        }
        self.assertEqual(len(sd.latest_valid(f, t + M)), 1)

    def test_better(self):
        self.assertTrue(sd.better({"pr_auc": 0.5}, None))
        self.assertTrue(sd.better({"pr_auc": 0.6}, {"pr_auc": 0.5}))
        self.assertFalse(sd.better({"pr_auc": 0.5}, {"pr_auc": 0.5}))
        self.assertFalse(sd.better({"pr_auc": 0.55}, {"pr_auc": 0.5}, min_gain=0.1))

    def test_sql_columns_match_converters(self):
        self.assertIn(", ".join(sd.CANDLE_COLS), sd.CANDLE_SQL)
        self.assertIn("spread_bps_max", sd.ORDERBOOK_SQL)
        self.assertTrue(set(v2.EXTRA_COLUMNS))  # v2와 같이 쓰는지 import 확인


class _Info:
    def __init__(self, status):
        self.transaction_status = status


class _Conn:
    def __init__(self, status):
        self.info = _Info(status)
        self.rollbacks = 0

    def rollback(self):
        self.rollbacks += 1
        self.info.transaction_status = 0


class EndReadTest(unittest.TestCase):
    def test_idle_connection_untouched(self):
        c = _Conn(0)
        self.assertFalse(sd.end_read(c))
        self.assertEqual(c.rollbacks, 0)

    def test_open_read_transaction_is_closed(self):
        for status in (2, 3):  # 읽기만 하고 남은 트랜잭션, 실패한 트랜잭션
            c = _Conn(status)
            self.assertTrue(sd.end_read(c))
            self.assertEqual((c.rollbacks, c.info.transaction_status), (1, 0))


class ScheduleTest(unittest.TestCase):
    def test_seconds_until_next_run(self):
        now = datetime(2026, 12, 8, 2, 0, tzinfo=UTC)
        self.assertEqual(sd.seconds_until(now, "02:40"), 40 * 60)
        self.assertEqual(sd.seconds_until(now, "02:00"), 24 * 3600)  # 같은 분이면 하루 뒤
        self.assertEqual(sd.seconds_until(now, "01:00"), 23 * 3600)
        with self.assertRaises(ValueError):
            sd.seconds_until(now, "25:00")


if __name__ == "__main__":
    unittest.main()
