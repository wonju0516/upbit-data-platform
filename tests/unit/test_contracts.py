import copy
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))

import contracts  # noqa: E402


class ContractsTest(unittest.TestCase):
    def setUp(self):
        self.c = contracts.load(ROOT)

    def test_repo_contract_is_consistent(self):
        self.assertEqual(contracts.validate(self.c), [])

    def test_docs_are_generated_from_contract(self):
        for path, make in contracts.DOCS.items():
            self.assertEqual((ROOT / path).read_text(encoding="utf-8"), make(self.c), path)

    def broken(self, change):
        c = copy.deepcopy(self.c)
        change(c)
        return contracts.validate(c)

    def test_unknown_rule_fails(self):
        self.assertTrue(self.broken(lambda c: c["columns"][0].update(rule="M-999")))

    def test_bad_type_fails(self):
        self.assertTrue(self.broken(lambda c: c["columns"][0].update(type="DECIMAL(40,2)")))

    def test_silver_without_trace_columns_fails(self):
        def drop(c):
            c["columns"] = [
                x
                for x in c["columns"]
                if not (x["table"] == "silver_trade" and x["column"] == "src_offset")
            ]

        self.assertTrue(any("추적" in e for e in self.broken(drop)))

    def test_run_time_column_in_body_fails(self):
        def rename(c):
            x = next(x for x in c["columns"] if x["table"] == "silver_quarantine")
            x["column"] = "quarantined_at"

        self.assertTrue(any("실행 시각" in e for e in self.broken(rename)))

    def test_rule_without_evidence_fails(self):
        self.assertTrue(self.broken(lambda c: c["rules"][1].update(evidence="-")))


if __name__ == "__main__":
    unittest.main()
