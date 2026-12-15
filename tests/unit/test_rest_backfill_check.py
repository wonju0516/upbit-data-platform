"""rest_backfill_check의 범위·날짜·비교(U2, 14 T-022·T-024)."""

import datetime as dt
import sys
import unittest
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scenarios"))
import rest_backfill_check as rb  # noqa: E402


def ms(s: str) -> int:
    return int(dt.datetime.fromisoformat(s).replace(tzinfo=dt.timezone.utc).timestamp() * 1000)


class WindowTest(unittest.TestCase):
    def test_same_range_as_collector_backfill(self):
        lo, hi = rb.window(ms("2026-12-11T00:41:00"), ms("2026-12-14T12:23:00"))
        self.assertEqual(lo, ms("2026-12-11T00:39:58"))
        self.assertEqual(hi, ms("2026-12-14T12:23:02"))

    def test_days_latest_first_and_to_only_on_last_day(self):
        days = rb.utc_days(ms("2026-12-11T00:39:58"), ms("2026-12-14T12:23:02"))
        self.assertEqual(
            [str(d) for d, _ in days], ["2026-12-14", "2026-12-13", "2026-12-12", "2026-12-11"]
        )
        self.assertEqual([t for _, t in days], ["12:23:03", None, None, None])

    def test_end_at_midnight_does_not_ask_next_day(self):
        days = rb.utc_days(ms("2026-12-09T23:00:00"), ms("2026-12-09T23:59:59"))
        self.assertEqual(days, [(dt.date(2026, 12, 9), None)])


class DaysAgoTest(unittest.TestCase):
    def test_counts_from_market_last_trade_date_not_today(self):
        # 오늘(12-15) 체결이 없고 마지막 체결이 12-14인 마켓의 12-12는 days_ago=2
        p = rb.ticks_params("KRW-X", dt.date(2026, 12, 12), None, dt.date(2026, 12, 14), None)
        self.assertEqual(p["days_ago"], 2)
        self.assertNotIn("to", p)

    def test_latest_day_has_no_days_ago(self):
        p = rb.ticks_params("KRW-X", dt.date(2026, 12, 14), "12:23:03", dt.date(2026, 12, 14), 7)
        self.assertNotIn("days_ago", p)
        self.assertEqual((p["to"], p["cursor"]), ("12:23:03", 7))


class CompareTest(unittest.TestCase):
    def test_all_same(self):
        off = {1: (Decimal("10"), Decimal("0.5")), 2: (Decimal("11"), Decimal("1"))}
        silver = {
            1: (Decimal("10.000000"), Decimal("0.50000000")),
            2: (Decimal("11"), Decimal("1")),
        }
        self.assertEqual(rb.compare(off, silver, {2}), {"missing": [], "differ": [], "extra": []})

    def test_missing_differ_extra(self):
        off = {
            1: (Decimal("10"), Decimal("0.5")),
            2: (Decimal("11"), Decimal("1")),
            3: (Decimal("9"), Decimal("2")),
        }
        silver = {
            1: (Decimal("10"), Decimal("0.49999999")),
            2: (Decimal("11"), Decimal("1")),
            9: (Decimal("1"), Decimal("1")),
        }
        c = rb.compare(off, silver, {9, 2})
        self.assertEqual(c, {"missing": [3], "differ": [1], "extra": [9]})

    def test_market_with_no_silver_rows_is_all_missing(self):
        # 보충이 0건인 마켓도 검사한다(옛 검사기는 이런 마켓을 건너뜀)
        off = {5: (Decimal("1"), Decimal("1")), 6: (Decimal("1"), Decimal("2"))}
        self.assertEqual(rb.compare(off, {}, set())["missing"], [5, 6])


class GetTest(unittest.TestCase):
    def test_404_is_gone_not_fatal(self):
        import urllib.error

        def opener(req, timeout):
            raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, None)

        with self.assertRaises(rb.Gone):
            rb.get({"market": "KRW-MANTRA", "count": 1}, opener=opener, wait=lambda s: None)

    def test_gone_market_is_unverified(self):
        def gone(params):
            raise rb.Gone(params["market"])

        real = rb.get
        rb.get = gone
        try:
            self.assertEqual(rb.official("KRW-MANTRA", 0, 1), ({}, ["404"]))
        finally:
            rb.get = real


if __name__ == "__main__":
    unittest.main()
