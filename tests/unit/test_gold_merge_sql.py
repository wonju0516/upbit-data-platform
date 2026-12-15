"""gold_stream.merge_sql: 다시 계산의 지우기가 NOT MATCHED BY SOURCE를 쓰지 않는지(14 T-039)."""

import sys
import types
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipelines"))
# Spark 없는 단위 시험: 무거운 모듈은 빈 모듈로 둔다
for name in ("gold_transform", "silver_stream"):
    sys.modules.setdefault(name, types.ModuleType(name))
import gold_stream as gs  # noqa: E402

NAMES = ["market", "minute_start", "v", "revision", "computed_by"]
KEYS = ["market", "minute_start"]
NEAR = "t.event_date BETWEEN DATE'2026-12-12' AND DATE'2026-12-12'"


class MergeSqlTest(unittest.TestCase):
    def test_stream_merge_unchanged(self):
        sql = gs.merge_sql("delta.`p`", "v", NAMES, KEYS, NEAR)
        self.assertIn("WHEN NOT MATCHED THEN INSERT *", sql)
        self.assertNotIn("DELETE", sql)
        self.assertNotIn(gs.GONE, sql)
        self.assertIn(f"AND {NEAR}", sql)

    def test_recompute_deletes_by_mark_not_by_source(self):
        sql = gs.merge_sql("delta.`p`", "v", NAMES, KEYS, NEAR, delete=True)
        self.assertNotIn("NOT MATCHED BY SOURCE", sql)
        self.assertIn(f"WHEN MATCHED AND s.`{gs.GONE}` THEN DELETE", sql)
        # 지움 표시 행은 넣지 않고, 표시 칸은 표에 넣지 않는다
        self.assertIn(f"WHEN NOT MATCHED AND NOT s.`{gs.GONE}` THEN INSERT", sql)
        self.assertNotIn("INSERT *", sql)
        insert = sql.split("THEN INSERT", 1)[1]
        self.assertNotIn(gs.GONE, insert)
        for c in NAMES:
            self.assertIn(f"`{c}`", insert)

    def test_update_skips_marked_rows(self):
        # 지움 표시 행(또는 표시가 NULL인 행)은 고치지 않는다(12-15 검토)
        sql = gs.merge_sql("delta.`p`", "v", NAMES, KEYS, NEAR, delete=True)
        self.assertIn(f"WHEN MATCHED AND NOT s.`{gs.GONE}` AND (", sql)

    def test_delete_clause_comes_before_update(self):
        sql = gs.merge_sql("delta.`p`", "v", NAMES, KEYS, NEAR, delete=True)
        self.assertLess(sql.index("THEN DELETE"), sql.index("THEN UPDATE"))

    def test_revision_and_meta(self):
        sql = gs.merge_sql("delta.`p`", "v", NAMES, KEYS, NEAR, delete=True)
        self.assertIn("t.`revision` = t.`revision` + 1", sql)
        diff = sql.split(f"WHEN MATCHED AND NOT s.`{gs.GONE}` AND (", 1)[1].split(
            ") THEN UPDATE", 1
        )[0]
        self.assertNotIn("revision", diff)
        self.assertNotIn("computed_by", diff)
        self.assertIn("NOT (t.`v` <=> s.`v`)", diff)


if __name__ == "__main__":
    unittest.main()
