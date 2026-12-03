import json
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))

import run_checks as rc  # noqa: E402


class RunChecksTest(unittest.TestCase):
    def test_command_is_argument_list_without_shell_quotes(self):
        a = SimpleNamespace(date="2026-12-01", partial=False)
        cmd = rc.docker_cmd("C:\\repo", rc.job_args("silver", a))
        self.assertEqual(cmd[:2], ["docker.exe", "run"])
        self.assertIn("C:\\repo\\pipelines:/app/pipelines:ro", cmd)
        self.assertEqual(cmd[-1], "--date=2026-12-01")
        self.assertFalse(any("'" in x for x in cmd))  # cmd를 거치는 작은따옴표가 없다
        g = rc.job_args("gold", SimpleNamespace(date="2026-12-02", partial=True))
        self.assertEqual(g[-3:], ["--from=2026-12-02", "--to=2026-12-02", "--partial"])
        with self.assertRaises(ValueError):
            rc.job_args("nope", a)

    def test_recon_jobs_use_existing_guarded_runner(self):
        a = SimpleNamespace(date="2026-12-02", partial=False)
        self.assertEqual(rc.job_args("recon", a)[-1], "--date=2026-12-02")
        self.assertEqual(rc.job_args("recon", a)[0], "/app/pipelines/recon_row_count.py")
        self.assertEqual(
            rc.job_args("recon-cases", a)[0], "/tests/scenarios/recon_row_count_cases.py"
        )
        self.assertIn("C:\\repo\\tests:/tests:ro", rc.docker_cmd("C:\\repo", []))
        for job in ("recon", "recon-cases"):
            cmd = rc.docker_cmd("C:\\repo", rc.job_args(job, a))
            self.assertEqual(cmd[cmd.index("-u") + 1], "spark")
        cmd = rc.docker_cmd("C:\\repo", rc.job_args("gold", a))
        self.assertEqual(cmd[cmd.index("-u") + 1], "0")

    def test_summarize(self):
        s = rc.summarize(
            ["PASS a", "FAIL b", "SKIP c", "PASSED?", "Traceback (most recent call last):"]
        )
        self.assertEqual((s["PASS"], s["FAIL"], s["SKIP"], s["errors"]), (1, 1, 1, 1))

    def test_guard_death_stops_container_and_fails(self):
        guard = mock.Mock()
        guard.poll.return_value = 0  # 감시가 이미 죽음
        job = mock.Mock(stdout=iter(["PASS x\n", "PASS y\n"]), returncode=0)
        job.wait.return_value = 0
        with (
            mock.patch.object(rc.subprocess, "Popen", return_value=job),
            mock.patch.object(rc.subprocess, "run") as run,
        ):
            code, lines, alive = rc.run_job(["docker.exe"], mock.Mock(), guard)
        self.assertFalse(alive)
        self.assertEqual(lines, ["PASS x"])  # 첫 줄에서 멈춤
        run.assert_called_once()
        self.assertIn("stop", run.call_args[0][0])

    def test_guard_death_without_output_still_stops_container(self):
        # Spark가 아무것도 찍지 않는 동안 감시가 죽어도 기다리지 않고 멈춘다
        stopped = threading.Event()
        guard = mock.Mock()
        guard.poll.return_value = 0

        def silent():
            if not stopped.wait(5):
                raise AssertionError("출력이 없을 때 감시 종료를 못 잡음")
            yield from ()

        job = mock.Mock(stdout=silent())
        job.poll.side_effect = lambda: 137 if stopped.is_set() else None
        job.wait.return_value = 137
        with (
            mock.patch.object(rc.subprocess, "Popen", return_value=job),
            mock.patch.object(
                rc.subprocess, "run", side_effect=lambda *a, **k: stopped.set()
            ) as run,
        ):
            code, lines, alive = rc.run_job(["docker.exe"], mock.Mock(), guard, every=0.01)
        self.assertFalse(alive)
        self.assertEqual((code, lines), (137, []))
        run.assert_called_once()
        self.assertIn("stop", run.call_args[0][0])

    def test_guard_dead_at_start_is_written_as_failure(self):
        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / "r"
            guard = mock.Mock()
            guard.poll.return_value = 1  # 띄우자마자 꺼짐
            with (
                mock.patch.object(rc.mem_guard, "read_now", return_value=(80, 9000)),
                mock.patch.object(rc.work_mark, "DEFAULT", Path(d) / "work.json"),
                mock.patch.object(rc.subprocess, "Popen", return_value=guard),
                mock.patch.object(
                    rc.subprocess,
                    "run",
                    return_value=subprocess.CompletedProcess([], 0, "C:\\r\n", ""),
                ),
                mock.patch.object(rc.time, "sleep"),
            ):
                self.assertEqual(
                    rc.main(["gold", "--date", "2026-12-01", "--out", str(out)]), rc.GUARD_DIED
                )
            saved = json.loads(Path(f"{out}.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["code"], rc.GUARD_DIED)  # 종료 코드와 결과 파일이 같다

    def test_marker_cleared_and_result_written_even_on_error(self):
        with tempfile.TemporaryDirectory() as d:
            mark = Path(d) / "work.json"
            out = Path(d) / "sub" / "r"
            guard = mock.Mock()
            guard.poll.return_value = None
            with (
                mock.patch.object(rc.mem_guard, "read_now", return_value=(80, 9000)),
                mock.patch.object(rc.work_mark, "DEFAULT", mark),
                mock.patch.object(rc.subprocess, "Popen", return_value=guard),
                mock.patch.object(
                    rc.subprocess,
                    "run",
                    return_value=subprocess.CompletedProcess([], 0, "C:\\r\n", ""),
                ),
                mock.patch.object(rc, "run_job", side_effect=RuntimeError("터짐")),
                mock.patch.object(rc.time, "sleep"),
            ):
                with self.assertRaises(RuntimeError):
                    rc.main(["silver", "--date", "2026-12-01", "--out", str(out)])
            self.assertFalse(mark.exists())  # 작업 표시는 끔
            # 폴더를 만들고 결과를 남김
            saved = json.loads(Path(f"{out}.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["code"], rc.FAILED)  # 터진 실행이 통과(0)로 남지 않는다
            guard.terminate.assert_called_once()

    def test_refuses_to_start_over_memory_limit(self):
        with mock.patch.object(rc.mem_guard, "read_now", return_value=(91, 9000)):
            self.assertEqual(rc.main(["gold", "--date", "2026-12-01"]), rc.LIMIT)


if __name__ == "__main__":
    unittest.main()
