import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))

import check_records as cr  # noqa: E402
import ledger  # noqa: E402

RUN = "R20261201-000000-abcdef"
LEDGER = ledger.HEADER + RUN + "\tx" * (len(ledger.COLUMNS) - 1) + "\n"


class CheckRecordsTest(unittest.TestCase):
    def test_measurement_with_known_run_passes(self):
        self.assertEqual(cr.check(f"| M40 | 시험 (원장 `{RUN}`) | 값 |", LEDGER), [])

    def test_measurement_without_run_fails(self):
        self.assertTrue(cr.check("| M40 | 시험 (원장 없음) | 값 |", LEDGER))

    def test_unknown_run_fails(self):
        doc = "| M40 | 시험 (원장 `R20261201-000000-ffffff`) | 값 |"
        self.assertTrue(cr.check(doc, LEDGER))

    def test_one_unknown_of_two_runs_fails(self):
        doc = f"| M40 | 시험 (`{RUN}`·`R20261201-000000-ffffff`) | 값 |"
        self.assertEqual(len(cr.check(doc, LEDGER)), 1)

    def test_before_ledger_is_exempt(self):
        self.assertEqual(cr.check("| M11 | 시험 | 값 |", LEDGER), [])

    def test_duplicate_number_fails(self):
        line = f"| M40 | 시험 `{RUN}` | 값 |\n"
        self.assertTrue(cr.check(line * 2, LEDGER))

    def test_empty_document_fails(self):
        self.assertTrue(cr.check("", LEDGER))


if __name__ == "__main__":
    unittest.main()
