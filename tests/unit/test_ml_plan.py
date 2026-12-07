import sys
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ml"))
import plan  # noqa: E402

UTC = timezone.utc


class PlanTest(unittest.TestCase):
    def test_selection_window_is_inside_train(self):
        # 11-29~12-06(8일)의 60% = 4.8일 → 12-03 19:12
        self.assertEqual(
            plan.selection_end(date(2026, 11, 29), date(2026, 12, 6)),
            datetime(2026, 12, 3, 19, 12, tzinfo=UTC),
        )
        with self.assertRaises(ValueError):
            plan.selection_end(date(2026, 12, 6), date(2026, 11, 29))
        with self.assertRaises(ValueError):
            plan.selection_end(date(2026, 12, 1), date(2026, 12, 2), frac=1.0)

    def test_peek_is_refused(self):
        v = datetime(2026, 12, 4, 14, 24, tzinfo=UTC)
        plan.check_no_peek(datetime(2026, 12, 3, 19, 12, tzinfo=UTC), v)
        with self.assertRaises(ValueError):
            plan.check_no_peek(datetime(2026, 12, 5, tzinfo=UTC), v)

    def test_pick_keeps_btc_and_top_n(self):
        n = {"KRW-BTC": 1.0, "KRW-A": 9.0, "KRW-B": 5.0, "KRW-C": 7.0}
        self.assertEqual(plan.pick_markets(n, 2, "KRW-BTC"), ["KRW-A", "KRW-BTC", "KRW-C"])
        self.assertEqual(plan.pick_markets({"KRW-A": 1.0}, 3, "KRW-BTC"), ["KRW-A", "KRW-BTC"])


if __name__ == "__main__":
    unittest.main()
