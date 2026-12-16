import io
import json
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import ssh_batch as sb  # noqa: E402


class EntryTest(unittest.TestCase):
    def test_only_existing_runner_and_option(self):
        for job in sb.JOBS - {"ai_ready"}:
            self.assertEqual(
                sb.request_args(json.dumps({"job": job, "date": "2026-12-02"})),
                ["--date", "2026-12-02", "--stop-on-fail", job],
            )

    def test_ai_ready_is_marked_checked(self):
        # DAG가 대사·contract 성공 뒤에만 부르므로 그날은 검사를 통과한 날이다(A-010)
        self.assertEqual(
            sb.request_args(json.dumps({"job": "ai_ready", "date": "2026-12-14"})),
            ["--date", "2026-12-14", "--stop-on-fail", "--checked", "ai_ready"],
        )

    def test_same_jobs_as_dag(self):
        sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "dags"))
        import daily_checks as dc

        self.assertEqual(sb.JOBS, frozenset(dc.JOBS))

    def test_rejects_paths_options_shell_and_duplicate_keys(self):
        bad = [
            "{}",
            "[]",
            '{"job":"gold","job":"silver","date":"2026-12-02"}',
            '{"job":"gold","date":"2026-12-02","out":"/tmp/a"}',
            '{"job":"gold;id","date":"2026-12-02"}',
            '{"job":"gold","date":"2026-02-30"}',
            '{"job":"gold","date":"2026-2-2"}',
            '{"job":[],"date":"2026-12-02"}',
            "x" * 4097,
            "whoami",
        ]
        for raw in bad:
            with self.subTest(raw=raw[:80]), self.assertRaises((ValueError, TypeError)):
                sb.request_args(raw)

    def test_invalid_input_does_not_execute(self):
        with patch("os.chdir") as cd:
            self.assertEqual(sb.main(io.StringIO("whoami\n"), execute=self.fail), 2)
            two = '{"job":"gold","date":"2026-12-02"}\n{"job":"compact","date":"2026-12-02"}\n'
            self.assertEqual(sb.main(io.StringIO(two), execute=self.fail), 2)
            cd.assert_not_called()

    def test_valid_input_executes_fixed_program_without_shell(self):
        calls = []
        with patch("os.chdir") as cd, patch.dict("os.environ", {"PYTHONPATH": "/bad"}):
            self.assertEqual(
                sb.main(
                    io.StringIO('{"job":"gold","date":"2026-12-02"}\n'),
                    execute=lambda *args: calls.append(args),
                ),
                0,
            )
            cd.assert_called_once_with(sb.ROOT)
            self.assertEqual(os.environ.get("UPBIT_BATCH_SOURCE"), "airflow")
        self.assertEqual(calls[0][0], "/usr/bin/python3")
        self.assertEqual(calls[0][1][1], str(sb.ROOT / "tools/run_checks.py"))
        self.assertEqual(calls[0][1][-1], "gold")
