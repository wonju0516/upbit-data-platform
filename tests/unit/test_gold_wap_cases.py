"""gold_wap_cases.judge와 gold_stream.decide(WAP 판단, notes/09 5절 5번)."""

import sys
import types
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scenarios"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipelines"))
# Spark 없는 단위 시험: test_gold_merge_sql과 같은 방식으로 무거운 모듈은 빈 모듈로 둔다
for name in ("gold_transform", "silver_stream"):
    sys.modules.setdefault(name, types.ModuleType(name))
import gold_stream as gs  # noqa: E402
import gold_wap_cases as gw  # noqa: E402

GOOD = {
    "A": {"wap": "publish", "fixed": True, "others_same": True, "staging_gone": True},
    "B": {"wap": "same", "version_same": True, "staging_gone": True},
    "C": {"wap": "refused", "problems": ["키 중복"], "version_same": True, "hash_same": True,
          "staging_gone": True},
    "D": {"wap": "refused", "problems": ["G-010/G-012 Silver 1 != Gold 2"], "version_same": True,
          "hash_same": True, "staging_gone": True},
    "E": {"wap": "error", "not_null": True, "version_same": True, "hash_same": True,
          "staging_gone": True},
    "F": {"wap": "refused", "problems": ["고가가 시가·종가보다 낮음(G-002) 1행"],
          "version_same": True, "hash_same": True, "staging_gone": True},
}  # fmt: skip


def with_(case, **kw):
    r = {k: dict(v) for k, v in GOOD.items()}
    r[case].update(kw)
    return [ok for ok, _ in gw.judge(r)]


class DecideTest(unittest.TestCase):
    def test_refuse_same_publish(self):
        self.assertEqual(gs.decide(["키 중복"], False), "refused")
        self.assertEqual(gs.decide(["키 중복"], True), "refused")
        self.assertEqual(gs.decide([], True), "same")
        self.assertEqual(gs.decide([], False), "publish")

    def test_staging_is_under_lake(self):
        self.assertEqual(
            gs.staging_lake("hdfs://x/lake", "r1"), "hdfs://x/lake/staging/recompute_r1"
        )


class FinishedTest(unittest.TestCase):
    def test_day_must_end_plus_one_hour(self):
        from datetime import date, datetime, timezone

        d = date(2026, 12, 14)
        self.assertFalse(gs.finished(d, datetime(2026, 12, 15, 0, 59, tzinfo=timezone.utc)))
        self.assertTrue(gs.finished(d, datetime(2026, 12, 15, 1, 0, tzinfo=timezone.utc)))


class JudgeTest(unittest.TestCase):
    def test_all_good(self):
        self.assertTrue(all(with_("A")))

    def test_broken_result_published_fails(self):
        # 망가진 임시 표가 반영되면(거절 안 함) 실패여야 한다
        self.assertFalse(with_("C", wap="publish")[3])
        self.assertFalse(with_("D", wap="publish", problems=[])[5])

    def test_table_changed_after_refusal_fails(self):
        self.assertFalse(with_("C", hash_same=False)[4])
        self.assertFalse(with_("D", version_same=False)[6])

    def test_no_op_publish_or_leftover_staging_fails(self):
        self.assertFalse(with_("B", wap="publish")[2])
        self.assertFalse(with_("A", fixed=False)[0])
        self.assertFalse(with_("B", staging_gone=False)[11])
        self.assertFalse(with_("F", staging_gone=False)[11])

    def test_null_or_bad_candle_must_be_stopped(self):
        # 빈 값이 다른 이유로 실패했거나 쓰여 버렸으면 실패여야 한다
        self.assertFalse(with_("E", not_null=False)[7])
        self.assertFalse(with_("E", wap="publish")[7])
        self.assertFalse(with_("E", hash_same=False)[8])
        self.assertFalse(with_("F", wap="publish", problems=[])[9])
        self.assertFalse(with_("F", wap="refused", problems=["키 중복"])[9])
        self.assertFalse(with_("F", version_same=False)[10])


class BadRowTest(unittest.TestCase):
    def test_only_nonzero_counts_are_problems(self):
        self.assertEqual(gs.bad_row_problems({"a": 0, "b": 2}), ["b 2행"])
        self.assertEqual(gs.bad_row_problems({"a": 0}), [])

    def test_every_table_has_rules(self):
        self.assertEqual(set(gs.BAD_ROWS), set(gs.FACTS))

    def test_from_after_to_is_error(self):
        from datetime import date

        self.assertTrue(gs.date_range_error(date(2026, 12, 15), date(2026, 12, 14)))
        self.assertEqual(gs.date_range_error(date(2026, 12, 14), date(2026, 12, 14)), "")
