"""ai_ready_cases.judge(쓰기 전 검사 시험의 판정)."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scenarios"))
import ai_ready_cases as ac  # noqa: E402

GOOD = {
    "A": {"rc": 0, "pass_line": True, "rows": 10},
    "B": {"rc": 1, "prewrite_dup": True, "version_same": True, "hash_same": True},
    "cleaned": True,
}


def with_(case, **kw):
    r = {k: (dict(v) if isinstance(v, dict) else v) for k, v in GOOD.items()}
    r[case].update(kw)
    return r


class JudgeTest(unittest.TestCase):
    def test_all_good_passes(self):
        self.assertTrue(all(ok for ok, _ in ac.judge(GOOD)))

    def test_each_failure_is_caught(self):
        bad = [
            with_("A", rc=1),
            with_("A", rows=0),
            with_("B", rc=0),  # 중복인데 성공하면 실패
            with_("B", rc="error ValueError"),  # 예외로 끝나도 검사가 잡은 게 아님
            with_("B", prewrite_dup=False),
            with_("B", version_same=False),  # 썼으면 실패
            with_("B", hash_same=False),
        ]
        for r in bad:
            self.assertFalse(all(ok for ok, _ in ac.judge(r)), r)
        r = dict(GOOD, cleaned=False)
        self.assertFalse(all(ok for ok, _ in ac.judge(r)))


if __name__ == "__main__":
    unittest.main()
