"""gold_idempotency_cases.judge: 두 번 돌린 결과 판정(notes/09 5절 4번)."""

import sys
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scenarios"))
import gold_idempotency_cases as gi  # noqa: E402

D = date(2026, 12, 10)
H0 = {
    "fact_candle_1m/2026-12-09": [1, "a"],
    "fact_candle_1m/2026-12-10": [2, "b"],
    "fact_orderbook_1m/2026-12-10": [3, "c"],
}
H1 = {**H0, "fact_candle_1m/2026-12-10": [2, "b2"]}
PROD = [[2, "p"], [2, "broken"], [2, "p"]]  # 운영, 틀리게 바꾼 뒤, 첫 다시 계산 뒤(revision 뺌)
W = [{"wap": "publish"}, {"wap": "same"}]
V = [3, 4, 4]  # 시작 전, 첫째 뒤(publish로 오름), 둘째 뒤(same이라 그대로)
OPT0 = {"numFilesRemoved": 0, "numFilesAdded": 0}


class JudgeTest(unittest.TestCase):
    def ok(self, **kw):
        args = dict(
            h0=H0,
            h1=H1,
            h2=H1,
            w=W,
            v=V,
            day=D,
            o1={"numFilesRemoved": 5, "numFilesAdded": 1},
            o2=OPT0,
            oh=[[2, "b2"]] * 3,
            prod=PROD,
        )
        args.update(kw)
        return [ok for ok, _ in gi.judge(**args)]

    def test_idempotent_passes(self):
        self.assertTrue(all(self.ok()))

    def test_first_run_that_does_nothing_fails(self):
        # 12-15 첫 실행: 고칠 것이 없었는데도 PASS였다. 일을 안 해도 통과하면 안 된다
        self.assertFalse(self.ok(prod=[[2, "p"], [2, "broken"], [2, "broken"]])[0])
        self.assertFalse(self.ok(w=[{"wap": "same"}, W[1]])[1])
        self.assertFalse(self.ok(v=[3, 3, 3])[1])
        self.assertFalse(self.ok(o1=OPT0)[2])

    def test_second_run_that_publishes_or_commits_fails(self):
        self.assertFalse(self.ok(w=[W[0], {"wap": "publish"}])[4])
        self.assertFalse(self.ok(v=[3, 4, 5])[4])
        self.assertFalse(self.ok(w=[W[0], {"wap": "refused"}])[4])
        self.assertFalse(self.ok(h2={**H1, "fact_candle_1m/2026-12-10": [2, "b3"]})[3])

    def test_other_day_or_orderbook_touched_fails(self):
        self.assertFalse(self.ok(h1={**H1, "fact_candle_1m/2026-12-09": [1, "x"]})[5])
        self.assertFalse(self.ok(h2={**H1, "fact_orderbook_1m/2026-12-10": [3, "x"]})[5])

    def test_second_optimize_rewriting_or_hash_change_fails(self):
        self.assertFalse(self.ok(o2={"numFilesRemoved": 2, "numFilesAdded": 1})[6])
        self.assertFalse(self.ok(oh=[[2, "b2"], [2, "b2"], [2, "x"]])[7])
