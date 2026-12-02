import sys
import unittest
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "pipelines"))

import check_scope as cs  # noqa: E402

TODAY = date(2026, 12, 2)
DAY = date(2026, 12, 1)


class FinishedDayTest(unittest.TestCase):
    def test_yesterday_is_finished(self):
        self.assertEqual(cs.finished_day("2026-12-01", TODAY), DAY)

    def test_today_and_future_are_refused(self):
        for text in ("2026-12-02", "2026-12-03"):
            with self.assertRaises(ValueError):
                cs.finished_day(text, TODAY)

    def test_bad_date_is_refused(self):
        for text in ("2026-13-01", "12-01", ""):
            with self.assertRaises(ValueError):
                cs.finished_day(text, TODAY)


class OrderbookHoursTest(unittest.TestCase):
    def test_day_without_hours_means_whole_day(self):
        self.assertEqual(cs.orderbook_hours("", DAY), [])
        self.assertEqual(cs.orderbook_hours(None, DAY), [])

    def test_without_day_keeps_old_default(self):
        self.assertEqual(cs.orderbook_hours("", None), [("2026-11-27", 21)])

    def test_hours_inside_the_day(self):
        self.assertEqual(
            cs.orderbook_hours("2026-12-01/0, 2026-12-01/23", DAY),
            [("2026-12-01", 0), ("2026-12-01", 23)],
        )

    def test_hour_outside_the_day_is_refused(self):
        with self.assertRaises(ValueError):
            cs.orderbook_hours("2026-11-30/21", DAY)

    def test_bad_hour_is_refused(self):
        for spec in ("2026-12-01/24", "2026-12-01/-1", "2026-12-01/x", "2026-12-01"):
            with self.assertRaises(ValueError):
                cs.orderbook_hours(spec, DAY)


if __name__ == "__main__":
    unittest.main()
