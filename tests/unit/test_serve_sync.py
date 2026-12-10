import re
import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "pipelines"))
import serve_sync as ss  # noqa: E402

UTC = timezone.utc


def schema_columns() -> dict[str, list[str]]:
    """api/schema.sql의 표별 칸(synced_at 제외)."""
    out = {}
    sql = (ROOT / "api/schema.sql").read_text(encoding="utf-8")
    for name, body in re.findall(r"CREATE TABLE IF NOT EXISTS (\w+) \((.*?)\n\);", sql, re.S):
        cols = [ln.split()[0] for ln in body.strip().splitlines() if ln.strip()]
        out[name] = [c for c in cols if c not in ("PRIMARY", "synced_at")]
    return out


class ServeSyncTest(unittest.TestCase):
    def test_columns_match_schema(self):
        cols = schema_columns()
        # serve_ticker_live는 serve_live.py(09 M90), serve_prediction은 ml/live.py,
        # serve_*_1m_live는 serve_live_1m.py가 씀
        other = {
            "serve_ticker_live",
            "serve_prediction",
            "serve_candle_1m_live",
            "serve_orderbook_1m_live",
        }
        self.assertEqual(set(cols) - other, set(ss.TABLES))
        for table, (names, _keys) in ss.TABLES.items():
            self.assertEqual(list(names), cols[table], table)

    def test_upsert_updates_non_keys_only(self):
        sql = ss.upsert_sql("serve_candle_1m")
        self.assertIn("ON CONFLICT (market, minute_start) DO UPDATE SET open = EXCLUDED.open", sql)
        self.assertNotIn("market = EXCLUDED.market", sql)
        self.assertEqual(sql.count("%s"), len(ss.CANDLE))
        self.assertTrue(sql.endswith("synced_at = now()"))

    def test_prune_only_minute_tables(self):
        self.assertIn("minute_start <", ss.prune_sql("serve_orderbook_1m"))
        with self.assertRaises(ValueError):
            ss.prune_sql("serve_recon_daily")

    def test_window_recent_and_day(self):
        now = datetime(2026, 12, 6, 7, 30, 45, tzinfo=UTC)
        lo, hi = ss.window(now, 30, None)
        self.assertEqual(hi, datetime(2026, 12, 6, 7, 31, tzinfo=UTC))
        self.assertEqual(hi - lo, timedelta(minutes=31))
        lo, hi = ss.window(now, 30, date(2026, 12, 5))
        self.assertEqual(
            (lo, hi), (datetime(2026, 12, 5, tzinfo=UTC), datetime(2026, 12, 6, tzinfo=UTC))
        )
        with self.assertRaises(ValueError):
            ss.window(now, 0, None)

    def test_dates_cross_midnight(self):
        lo = datetime(2026, 12, 5, 23, 50, tzinfo=UTC)
        self.assertEqual(
            ss.dates_between(lo, lo + timedelta(minutes=20)), ["2026-12-05", "2026-12-06"]
        )
        day = datetime(2026, 12, 5, tzinfo=UTC)
        self.assertEqual(ss.dates_between(day, day + timedelta(days=1)), ["2026-12-05"])

    def test_recon_row_sums_hours(self):
        d = {
            "date": "2026-12-05",
            "complete": True,
            "checked_at": 1796540237,
            "market_hour_min": 0.0,
            "hours": {
                "0": {
                    "official": 10,
                    "match": 8,
                    "rounded": 1,
                    "diff": 0,
                    "missing": 1,
                    "gap_missing": 0,
                },
                "1": {"official": 5, "match": 5},
            },
        }
        row = ss.recon_row(d)
        self.assertEqual(row[:7], (date(2026, 12, 5), 15, 13, 1, 0, 1, 0))
        self.assertEqual(row[7:9], (0.0, True))
        self.assertEqual(row[9].tzinfo, UTC)
        with self.assertRaises(KeyError):
            ss.recon_row({"date": "2026-12-05"})

    def test_as_utc_marks_naive_times_only(self):
        naive = datetime(2026, 12, 6, 7, 0)
        aware = datetime(2026, 12, 6, 16, 0, tzinfo=timezone(timedelta(hours=9)))
        out = ss.as_utc(("KRW-BTC", naive, aware, 1))
        self.assertEqual(out[1], naive.replace(tzinfo=UTC))
        self.assertIs(out[2], aware)
        self.assertEqual(out[3], 1)


class SchemaAlterTest(unittest.TestCase):
    def test_added_columns_also_altered_for_existing_tables(self):
        """나중에 더한 칸은 이미 있는 표에도 붙도록 ADD COLUMN IF NOT EXISTS가 있어야 한다."""
        sql = (ROOT / "api/schema.sql").read_text(encoding="utf-8")
        for table, col in (
            ("serve_candle_1m", "buy_volume"),
            ("serve_orderbook_1m", "spread_bps_max"),
            ("serve_orderbook_1m", "imbalance_avg"),
        ):
            self.assertIn(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col} ", sql)
            self.assertIn(col, ss.TABLES[table][0])


if __name__ == "__main__":
    unittest.main()


class ListedTest(unittest.TestCase):
    """화면 마켓 목록에서 업비트 목록에서 빠진 마켓(폐지·옛 이름)을 뺀다(14 T-035)."""

    def test_markets_missing_from_recent_list_are_dropped(self):
        last = {"KRW-BTC": 10_000, "KRW-CLEAR": 9_900, "KRW-CPOOL": 10_000 - 5_000}
        self.assertEqual(ss.listed_markets(last), {"KRW-BTC", "KRW-CLEAR"})

    def test_one_or_two_late_polls_keep_market(self):
        last = {"KRW-BTC": 10_000, "KRW-ETH": 10_000 - 600}
        self.assertEqual(ss.listed_markets(last), {"KRW-BTC", "KRW-ETH"})

    def test_empty_status_means_unknown_not_all_removed(self):
        self.assertIsNone(ss.listed_markets({}))

    def test_keep_rows_filters_and_unknown_keeps_all(self):
        rows = [("KRW-BTC", "비트코인"), ("KRW-BLUR", "블러")]
        self.assertEqual(ss.keep_listed(rows, {"KRW-BTC"}), [("KRW-BTC", "비트코인")])
        self.assertEqual(ss.keep_listed(rows, None), rows)

    def test_delete_sql_only_market_table(self):
        self.assertIn("market <> ALL(%s)", ss.unlisted_delete_sql())
        self.assertTrue(ss.unlisted_delete_sql().startswith("DELETE FROM serve_market_current"))
