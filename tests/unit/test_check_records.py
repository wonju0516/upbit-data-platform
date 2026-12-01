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


DOC = f"| M40 | 시험 (원장 `{RUN}`) | 값 |\n| M41 | 시험 (원장 없음) | 값 |"


def tests(row, head=cr.TEST_HEAD):
    return f"{head}\n\n| # | 실행일 | 방법 | 결과 | 측정 |\n|---|---|---|---|---|\n{row}\n"


class CheckTestsTest(unittest.TestCase):
    def run_row(self, row, **kw):
        return cr.check_tests(tests(row, **kw), DOC, LEDGER)

    def test_row_with_known_run_passes(self):
        self.assertEqual(self.run_row(f"| T01 | 2026-12-01 | 방법 | 통과 | `{RUN}` |"), [])

    def test_row_pointing_to_recorded_measurement_passes(self):
        self.assertEqual(self.run_row("| T01 | 2026-12-01 | 방법 | 통과 | 09 M40 |"), [])

    def test_row_without_record_fails(self):
        self.assertTrue(self.run_row("| T01 | 2026-12-01 | 방법 | 통과 | 값 |"))

    def test_failed_test_also_needs_record(self):
        self.assertTrue(self.run_row("| T01 | 2026-12-01 | 방법 | 실패 | 값 |"))

    def test_row_pointing_to_unrecorded_measurement_fails(self):
        self.assertTrue(self.run_row("| T01 | 2026-12-01 | 방법 | 통과 | 09 M41 |"))

    def test_row_with_unknown_run_fails(self):
        row = "| T01 | 2026-12-01 | 방법 | 통과 | `R20261201-000000-ffffff`, 09 M40 |"
        self.assertTrue(self.run_row(row))

    def test_not_run_row_is_exempt(self):
        row = (
            f"| T01 | 2026-12-01 | 방법 | 통과 | `{RUN}` |\n| 멈춤 감시 | 미시험 | 방법 | - | 값 |"
        )
        self.assertEqual(self.run_row(row), [])

    def test_row_after_paragraph_is_still_checked(self):
        row = f"| T01 | 2026-12-01 | 방법 | 통과 | `{RUN}` |\n\n문단\n"
        row += "| T02 | 2026-12-01 | 방법 | 통과 | 값 |"
        self.assertEqual(len(self.run_row(row)), 1)

    def test_renamed_section_fails(self):
        row = f"| T01 | 2026-12-01 | 방법 | 통과 | `{RUN}` |"
        self.assertTrue(self.run_row(row, head="### 다른 제목"))


if __name__ == "__main__":
    unittest.main()
