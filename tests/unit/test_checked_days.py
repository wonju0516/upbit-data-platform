"""checked_days.not_passed: 결과 파일 이름·날짜(14 T-046)."""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipelines"))
import checked_days as cd  # noqa: E402

OK = {"rc": 0, "FAIL": 0, "errors": 0}
ALL = {j: OK for j in cd.CHECKED_BY}


def put(d, name, body, at):
    p = Path(d, name)
    p.write_text(json.dumps(body))
    os.utime(p, (at, at))


class NotPassedTest(unittest.TestCase):
    def test_out_named_results_count(self):
        # 12-15 후속 검토: --out으로 이름을 준 통과는 안 세어 정상인 날을 막았다
        with tempfile.TemporaryDirectory() as d:
            put(d, "manual_2026-12-14.json", {"date": "2026-12-14", "jobs": ALL, "code": 0}, 1)
            self.assertEqual(cd.not_passed("2026-12-14", probes=Path(d)), [])

    def test_other_day_in_body_is_ignored(self):
        with tempfile.TemporaryDirectory() as d:
            put(d, "checks_2026-12-14_1.json", {"date": "2026-12-13", "jobs": ALL, "code": 0}, 1)
            self.assertEqual(cd.not_passed("2026-12-14", probes=Path(d)), list(cd.CHECKED_BY))

    def test_out_name_without_date_counts_by_body(self):
        # --out data/probes/manual처럼 이름에 날짜가 없는 결과도 본문 date로 센다(T-051).
        # 안 세면 그 실행의 FAIL을 못 보고 앞의 옛 통과로 day_checked를 붙인다
        with tempfile.TemporaryDirectory() as d:
            put(d, "checks_2026-12-14_1.json", {"date": "2026-12-14", "jobs": ALL, "code": 0}, 1)
            bad = {"date": "2026-12-14", "jobs": {"recon": {**OK, "FAIL": 1}}, "code": 1}
            put(d, "manual.json", bad, 2)
            self.assertEqual(cd.not_passed("2026-12-14", probes=Path(d)), ["recon"])

    def test_recompute_that_changed_nothing_keeps_pass(self):
        # 다시 계산이 바꾼 게 없으면(wap same) 앞 검사 통과는 그대로(12-15 실제로 12-14가 막혔던 것)
        with tempfile.TemporaryDirectory() as d:
            put(d, "checks_2026-12-14_1.json", {"date": "2026-12-14", "jobs": ALL, "code": 0}, 1)
            same = {"gold_recompute": {**OK, "changed": False}}
            put(d, "checks_2026-12-14_2.json", {"date": "2026-12-14", "jobs": same, "code": 0}, 2)
            self.assertEqual(cd.not_passed("2026-12-14", probes=Path(d)), [])
            pub = {"gold_recompute": {**OK, "changed": True}}
            put(d, "checks_2026-12-14_3.json", {"date": "2026-12-14", "jobs": pub, "code": 0}, 3)
            self.assertEqual(cd.not_passed("2026-12-14", probes=Path(d)), list(cd.CHECKED_BY))

    def test_missing_probes_folder_is_not_passed(self):
        # 직접 실행(결과 파일을 못 봄)이면 통과로 치지 않는다
        self.assertEqual(
            cd.not_passed("2026-12-14", probes=Path("/없는/폴더")), list(cd.CHECKED_BY)
        )
