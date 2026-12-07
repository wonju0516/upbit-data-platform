import sys
import unittest
from decimal import Decimal as D
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "pipelines"))

import recon_candles as rc  # noqa: E402

BASE = (D("10"), D("12"), D("9"), D("11"), D("5.5"))


def vol(v):
    return BASE[:4] + (D(v),)


class CompareTest(unittest.TestCase):
    def test_same(self):
        self.assertEqual(rc.compare(BASE, BASE), "match")

    def test_each_price_difference_is_found(self):
        for i in range(4):
            other = list(BASE)
            other[i] += D("0.00000001")
            self.assertEqual(rc.compare(tuple(other), BASE), "diff")

    def test_volume_limit_is_below_1e8(self):
        self.assertEqual(rc.compare(vol("5.500000009"), BASE), "match")
        self.assertEqual(rc.compare(vol("5.50000001"), BASE), "diff")

    def test_rounding_of_huge_volume_is_classified_apart(self):
        ours, official = vol("6700893670.96864195"), vol("6700893670.96864132")
        self.assertEqual(rc.compare(ours, official), "rounded")

    def test_real_difference_of_huge_volume_is_found(self):
        self.assertEqual(rc.compare(vol("6700893670.97"), vol("6700893670.96864132")), "diff")


class JudgeTest(unittest.TestCase):
    def count(self, mine, off, gaps=()):
        hours, bad = rc.judge(mine, off, set(gaps), 0)
        return {k: sum(h[k] for h in hours.values()) for k in rc.KEYS}, bad

    def test_missing_minute_is_found(self):
        c, bad = self.count({}, {60: BASE})
        self.assertEqual((c["official"], c["match"], c["missing"]), (1, 0, 1))
        self.assertEqual(bad, [[60, "missing"]])

    def test_extra_minute_is_found(self):
        c, bad = self.count({60: BASE}, {})
        self.assertEqual((c["official"], c["only_ours"]), (0, 1))
        self.assertEqual(bad, [[60, "only_ours"]])

    def test_gap_only_excuses_its_own_minute(self):
        c, bad = self.count({}, {60: BASE, 120: BASE}, gaps=[60])
        self.assertEqual((c["gap_missing"], c["missing"]), (1, 1))
        self.assertEqual(bad, [[120, "missing"]])

    def test_matching_minute_in_gap_still_counts(self):
        c, bad = self.count({60: BASE}, {60: BASE}, gaps=[60])
        self.assertEqual((c["match"], c["gap_missing"], bad), (1, 0, []))

    def test_every_official_minute_is_counted_once(self):
        off = {60 * i: BASE for i in range(1, 6)}
        mine = {60: BASE, 120: vol("9"), 180: vol("5.5")}
        c, _ = self.count(mine, off, gaps=[240])
        parts = ("match", "rounded", "diff", "missing", "gap_missing")
        self.assertEqual(sum(c[k] for k in parts), c["official"])

    def test_rounding_counts_as_match_but_is_reported(self):
        # 반올림 차이는 일치로 봄(사용자 확정 2026-12-07): 따로 세되 불일치 목록에는 안 넣음
        mine = {60: vol("6700893670.96864195"), 120: vol("9")}
        off = {60: vol("6700893670.96864132"), 120: BASE}
        c, bad = self.count(mine, off)
        self.assertEqual((c["match"], c["rounded"], c["diff"]), (0, 1, 1))
        self.assertEqual(bad, [[120, "diff"]])

    def test_hour_boundary(self):
        hours, _ = rc.judge({}, {3599: BASE, 3600: BASE}, set(), 0)
        self.assertEqual(sorted(hours), [0, 1])


class ExitCodeTest(unittest.TestCase):
    def test_mismatch_fails_but_gap_missing_is_separate(self):
        for mismatches in (1, 20):
            self.assertEqual(rc.result_code({"mismatches": mismatches}), 1)
        self.assertEqual(rc.result_code({"mismatches": 0, "gap_missing": 1}), 0)

    def test_gap_does_not_hide_existing_candle_difference(self):
        hours, bad = rc.judge({60: vol("9")}, {60: BASE}, {60}, 0)
        self.assertEqual(hours[0]["gap_missing"], 0)
        self.assertEqual(len(bad), 1)
        self.assertEqual(rc.result_code({"mismatches": len(bad)}), 1)

    def test_only_rounding_passes(self):
        hours, bad = rc.judge(
            {60: vol("6700893670.96864195")}, {60: vol("6700893670.96864132")}, {60}, 0
        )
        self.assertEqual((hours[0]["rounded"], hours[0]["gap_missing"], bad), (1, 0, []))
        self.assertEqual(rc.result_code({"mismatches": len(bad)}), 0)


if __name__ == "__main__":
    unittest.main()
