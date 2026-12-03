import copy
import sys
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "pipelines"))
import recon_row_count as rc  # noqa: E402

DAY = date(2026, 12, 2)
AT = datetime(2026, 12, 3, tzinfo=timezone.utc)


class ReconRowsTest(unittest.TestCase):
    def inputs(self):
        silver = {t: dict.fromkeys(rc.PARTS, 0) for t in rc.SILVER}
        gold = {t: ({}, {}) for t in rc.GOLD}
        return silver, gold

    def test_zero_counts_are_rows_and_balanced(self):
        rows = rc.make_rows(DAY, AT, *self.inputs())
        self.assertEqual(len(rows), 29)
        self.assertTrue(all(r["row_count"] == 0 and r["is_balanced"] for r in rows))
        self.assertEqual(len({(r["step"], r["table_name"], r["bucket"]) for r in rows}), 29)

    def test_silver_categories_and_gold_source_count_sums(self):
        silver, gold = self.inputs()
        silver["silver_trade"].update(bronze=10, silver=5, duplicate=2, quarantine=1, excluded=2)
        gold["fact_candle_1m"] = ({DAY: (300,)}, {DAY: (300,)})
        rows = rc.make_rows(DAY, AT, silver, gold)
        self.assertTrue(all(r["is_balanced"] for r in rows))
        counts = {r["bucket"]: r["row_count"] for r in rows if r["table_name"] == "fact_candle_1m"}
        self.assertEqual(counts, {"silver": 300, "gold": 300})

    def test_mismatch_is_false_on_every_row_of_that_comparison(self):
        silver, gold = self.inputs()
        silver["silver_trade"]["bronze"] = 1
        gold["fact_orderbook_1m"] = ({DAY: (4,)}, {DAY: (3,)})
        rows = rc.make_rows(DAY, AT, silver, gold)
        wrong = {"silver_trade", "fact_orderbook_1m"}
        self.assertTrue(all(r["is_balanced"] == (r["table_name"] not in wrong) for r in rows))

    def test_invalid_counts_are_errors_not_zero(self):
        for value in (None, -1, 1.5, True):
            silver, gold = self.inputs()
            silver["silver_trade"]["bronze"] = value
            with self.assertRaises(ValueError):
                rc.make_rows(DAY, AT, silver, gold)
        with self.assertRaises(ValueError):
            rc.count_of({DAY: (None,)}, DAY)

    def test_missing_table_result_does_not_become_zero(self):
        silver, gold = self.inputs()
        del silver["silver_trade"]
        with self.assertRaises(KeyError):
            rc.make_rows(DAY, AT, silver, gold)

    def test_replay_keeps_counts_and_updates_only_run_at(self):
        inputs = self.inputs()
        first = rc.make_rows(DAY, AT, *inputs)
        later = AT.replace(hour=1)
        second = rc.make_rows(DAY, later, *inputs)
        self.assertTrue(all(r["run_at"] == later for r in second))
        self.assertEqual(
            [{k: v for k, v in r.items() if k != "run_at"} for r in first],
            [{k: v for k, v in r.items() if k != "run_at"} for r in second],
        )

    def test_replace_where_refuses_empty_or_other_dates(self):
        rows = rc.make_rows(DAY, AT, *self.inputs())
        self.assertEqual(rc.replace_predicate(DAY, rows), "recon_date = DATE'2026-12-02'")
        with self.assertRaises(ValueError):
            rc.replace_predicate(DAY, [])
        bad = copy.deepcopy(rows)
        bad[0]["recon_date"] = date(2026, 12, 1)
        with self.assertRaises(ValueError):
            rc.replace_predicate(DAY, bad)

    def test_target_permission_failure_happens_before_expensive_counts(self):
        session = mock.Mock()
        with (
            mock.patch.dict(
                sys.modules,
                {"pyspark": mock.Mock(), "pyspark.sql": SimpleNamespace(SparkSession=session)},
            ),
            mock.patch.object(
                sys, "argv", ["recon", "--lake=/unused", "--contracts=/unused", "--date=2026-12-02"]
            ),
            mock.patch.object(rc.check_scope, "today_kst", return_value=date(2026, 12, 3)),
            mock.patch.object(rc, "prepare_target", side_effect=PermissionError("쓰기 거부")),
            mock.patch.object(rc, "collect_rows") as counts,
        ):
            with self.assertRaises(PermissionError):
                rc.main()
            counts.assert_not_called()

    def test_bad_or_unfinished_date_is_rejected_before_spark(self):
        for text in ("bad", "2026-12-03", "2026-12-04"):
            with (
                mock.patch.object(sys, "argv", ["recon", "--lake=/unused", f"--date={text}"]),
                mock.patch.object(rc.check_scope, "today_kst", return_value=date(2026, 12, 3)),
            ):
                self.assertEqual(rc.main(), 2)


if __name__ == "__main__":
    unittest.main()
