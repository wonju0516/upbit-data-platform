"""tools/probe_table.py: 사전에 없는 칸을 Spark 전에 거절하는지."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import probe_table as pt  # noqa: E402


class UnknownColumnsTest(unittest.TestCase):
    def test_event_date_on_ai_ready_is_caught(self):
        # 12-16 실제 실수: ai_ready에는 event_date가 없고 minute_start만 있다
        _, cols = pt.dictionary()["feat_market_1m"]
        sql = "SELECT event_date, count(*) n FROM t GROUP BY event_date"
        self.assertEqual(pt.unknown_columns(sql, cols), ["event_date"])

    def test_valid_sql_passes(self):
        _, cols = pt.dictionary()["feat_market_1m"]
        sql = (
            "SELECT to_date(minute_start) AS d, count(*) n, sum(int(isnan(ret_1m))) "
            "FROM t WHERE minute_start >= TIMESTAMP'2026-12-15 00:00:00' GROUP BY 1 ORDER BY 1"
        )
        self.assertEqual(pt.unknown_columns(sql, cols), [])

    def test_gold_candle_rule_sql_passes(self):
        _, cols = pt.dictionary()["fact_candle_1m"]
        sql = (
            "SELECT event_date, sum(int(high < greatest(open, close))) hi "
            "FROM t GROUP BY event_date"
        )
        self.assertEqual(pt.unknown_columns(sql, cols), [])

    def test_unknown_table_and_layer(self):
        d = pt.dictionary()
        self.assertNotIn("feat_market", d)
        self.assertEqual(d["feat_market_1m"][0], "ai_ready")
        self.assertEqual(d["fact_candle_1m"][0], "gold")


if __name__ == "__main__":
    unittest.main()
