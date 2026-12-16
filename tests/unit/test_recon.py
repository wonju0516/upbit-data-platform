import sys
import unittest
from collections import defaultdict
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

    def test_rounding_of_huge_volume_is_not_a_match(self):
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

    def test_hour_boundary(self):
        hours, _ = rc.judge({}, {3599: BASE, 3600: BASE}, set(), 0)
        self.assertEqual(sorted(hours), [0, 1])


class ExitCodeTest(unittest.TestCase):
    def test_mismatch_fails_but_gap_missing_is_separate(self):
        for mismatches in (1, 20):
            self.assertEqual(rc.result_code({"mismatches": mismatches}), 1)
        self.assertEqual(rc.result_code({"mismatches": 0, "gap_missing": 1}), 0)

    def test_gap_does_not_hide_existing_candle_difference(self):
        for mine in (vol("9"), vol("6700893670.96864195")):
            off = BASE if mine[4] == D("9") else vol("6700893670.96864132")
            hours, bad = rc.judge({60: mine}, {60: off}, {60}, 0)
            self.assertEqual(hours[0]["gap_missing"], 0)
            self.assertEqual(len(bad), 1)
            self.assertEqual(rc.result_code({"mismatches": len(bad)}), 1)


class WsOnlyTest(unittest.TestCase):
    """REST 보충이 섞인 분은 실시간만 일치율에서 빠지고 전체 일치율에는 남는다(14 T-051)."""

    def test_rest_minutes_leave_ws_counts(self):
        off = {60: BASE, 120: BASE, 180: BASE}
        mine = {60: vol("9"), 120: BASE, 180: BASE}  # 60은 실시간 분인데 틀림
        hours, bad = rc.judge(mine, off, set(), 0, rest_minutes={120, 180})
        h = hours[0]
        self.assertEqual((h["official"], h["match"]), (3, 2))
        self.assertEqual((h["ws_official"], h["ws_match"]), (1, 0))
        self.assertEqual(len(bad), 1)

    def test_all_rest_day_has_no_ws_minutes(self):
        off = {60 * i: BASE for i in range(1, 4)}
        hours, _ = rc.judge(dict(off), off, set(), 0, rest_minutes=set(off))
        self.assertEqual((hours[0]["match"], hours[0]["ws_official"]), (3, 0))

    def test_gap_missing_counts_in_ws_too(self):
        hours, _ = rc.judge({}, {60: BASE}, {60}, 0)
        self.assertEqual((hours[0]["ws_official"], hours[0]["ws_gap_missing"]), (1, 1))

    def test_rename_carries_rest_minutes(self):
        gap_of, rest_of = defaultdict(set), defaultdict(set)
        rest_of["KRW-OLD"] = {60}
        rc.apply_renames({"KRW-OLD": {}}, gap_of, {"KRW-OLD": ("KRW-NEW", 10)}, rest_of)
        self.assertEqual(rest_of["KRW-NEW"], {60})


class RenameTest(unittest.TestCase):
    """코드 이름 변경(12-09 KRW-CPOOL→KRW-CLEAR, 14 T-033)."""

    @staticmethod
    def candles(n, start=0, price="22"):
        p = D(price)
        return {start + 60 * i: (p, p, p, p, D("1")) for i in range(n)}

    def test_old_code_minutes_all_match_new_code(self):
        old = self.candles(12)
        offs = {"KRW-CLEAR": dict(old), "KRW-CPOOL": None, "KRW-BTC": self.candles(12, price="9")}
        ours = {"KRW-CPOOL": old, "KRW-BTC": self.candles(12, price="9")}
        self.assertEqual(
            rc.find_renames(ours, offs, ["KRW-CPOOL"]), {"KRW-CPOOL": ("KRW-CLEAR", 12)}
        )

    def test_one_different_minute_is_not_a_rename(self):
        old = self.candles(12)
        off = dict(old)
        t = next(iter(off))
        off[t] = (D("23"),) + off[t][1:]
        offs = {"KRW-CLEAR": off, "KRW-CPOOL": None}
        self.assertEqual(rc.find_renames({"KRW-CPOOL": old}, offs, ["KRW-CPOOL"]), {})

    def test_short_overlap_is_not_a_rename(self):
        old = self.candles(rc.MIN_RENAME_OVERLAP - 1)
        offs = {"KRW-CLEAR": dict(old), "KRW-CPOOL": None}
        self.assertEqual(rc.find_renames({"KRW-CPOOL": old}, offs, ["KRW-CPOOL"]), {})

    def test_two_candidates_is_not_a_rename(self):
        old = self.candles(12)
        offs = {"KRW-A": dict(old), "KRW-B": dict(old), "KRW-CPOOL": None}
        self.assertEqual(rc.find_renames({"KRW-CPOOL": old}, offs, ["KRW-CPOOL"]), {})

    def test_apply_then_judge_has_no_missing(self):
        old = self.candles(12)
        later = self.candles(5, start=60 * 100)
        off = {**old, **later}
        ours = {"KRW-CPOOL": dict(old), "KRW-CLEAR": dict(later)}
        gap_of = defaultdict(set)
        before, bad_before = rc.judge(ours["KRW-CLEAR"], off, set(), 0)
        self.assertEqual(sum(h["missing"] for h in before.values()), 12)
        renames = rc.find_renames(ours, {"KRW-CLEAR": off, "KRW-CPOOL": None}, ["KRW-CPOOL"])
        rc.apply_renames(ours, gap_of, renames)
        after, bad_after = rc.judge(ours["KRW-CLEAR"], off, gap_of["KRW-CLEAR"], 0)
        self.assertEqual(sum(h["match"] for h in after.values()), 17)
        self.assertEqual(bad_after, [])

    def test_old_minutes_without_official_are_only_ours(self):
        # 옛 코드 분 중 새 코드 공식에 없는 분은 숨기지 않고 only_ours로 센다
        old = self.candles(12)
        extra = {60 * 500: old[0]}
        ours = {"KRW-CPOOL": {**old, **extra}}
        offs = {"KRW-CLEAR": dict(old), "KRW-CPOOL": None}
        gap_of = defaultdict(set)
        rc.apply_renames(ours, gap_of, rc.find_renames(ours, offs, ["KRW-CPOOL"]))
        _, bad = rc.judge(ours["KRW-CLEAR"], offs["KRW-CLEAR"], set(), 0)
        self.assertEqual(bad, [[60 * 500, "only_ours"]])


class SkippedKindTest(unittest.TestCase):
    """공식 404로 건너뛴 마켓을 이름 변경·상장폐지·모름으로 나눈다(BLUR·CPOOL 실측)."""

    NOW = 1_000_000  # 목록을 가장 최근에 본 시각

    def kinds(self, skipped, renames, ours, status):
        return {d["market"]: d for d in rc.classify_skipped(skipped, renames, ours, status)}

    def test_removed_after_warning_is_delisted(self):
        # BLUR: 빠지기 직전까지 유의 표시, 그 뒤 목록에 없음
        status = {"KRW-BLUR": (self.NOW - 86400, True), "KRW-BTC": (self.NOW, False)}
        d = self.kinds(["KRW-BLUR"], {}, {"KRW-BLUR": {0: ()}}, status)["KRW-BLUR"]
        self.assertEqual((d["kind"], d["our_minutes"], d["warn"]), ("delisted", 1, False))
        self.assertEqual(d["last_listed"], self.NOW - 86400)

    def test_renamed_code_is_renamed_even_without_warning(self):
        status = {"KRW-CPOOL": (self.NOW - 5000, False), "KRW-CLEAR": (self.NOW, False)}
        d = self.kinds(["KRW-CPOOL"], {"KRW-CPOOL": ("KRW-CLEAR", 137)}, {}, status)["KRW-CPOOL"]
        self.assertEqual((d["kind"], d["warn"]), ("renamed", False))

    def test_removed_without_warning_and_our_data_warns(self):
        status = {"KRW-X": (self.NOW - 86400, False), "KRW-BTC": (self.NOW, False)}
        d = self.kinds(["KRW-X"], {}, {"KRW-X": {0: (), 60: ()}}, status)["KRW-X"]
        self.assertEqual((d["kind"], d["our_minutes"], d["warn"]), ("unexplained", 2, True))

    def test_removed_without_warning_and_no_data_does_not_warn(self):
        # 그날 우리 데이터가 없으면 빠진 검사가 없다
        status = {"KRW-X": (self.NOW - 86400, False), "KRW-BTC": (self.NOW, False)}
        d = self.kinds(["KRW-X"], {}, {}, status)["KRW-X"]
        self.assertEqual((d["kind"], d["warn"]), ("unexplained", False))

    def test_still_listed_but_official_404_warns(self):
        status = {"KRW-X": (self.NOW, True), "KRW-BTC": (self.NOW, False)}
        d = self.kinds(["KRW-X"], {}, {}, status)["KRW-X"]
        self.assertEqual((d["kind"], d["warn"]), ("listed_but_404", True))

    def test_market_never_in_list_warns_only_with_data(self):
        status = {"KRW-BTC": (self.NOW, False)}
        k = self.kinds(["KRW-Y", "KRW-Z"], {}, {"KRW-Y": {0: ()}}, status)
        self.assertEqual((k["KRW-Y"]["kind"], k["KRW-Y"]["warn"]), ("unexplained", True))
        self.assertEqual((k["KRW-Z"]["kind"], k["KRW-Z"]["warn"]), ("unexplained", False))
        self.assertIsNone(k["KRW-Y"]["last_listed"])

    def test_poll_just_missed_is_not_removed_yet(self):
        # 5분 주기 목록이 한두 번 늦은 것은 빠진 것으로 보지 않는다
        status = {"KRW-X": (self.NOW - 600, True), "KRW-BTC": (self.NOW, False)}
        d = self.kinds(["KRW-X"], {}, {}, status)["KRW-X"]
        self.assertEqual(d["kind"], "listed_but_404")

    def test_warning_result_counts(self):
        details = [
            {"market": "A", "kind": "delisted", "warn": False},
            {"market": "B", "kind": "unexplained", "warn": True},
        ]
        self.assertEqual(rc.skipped_warnings(details), ["B"])


if __name__ == "__main__":
    unittest.main()
