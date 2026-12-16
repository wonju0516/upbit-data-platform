import io
import json
import re
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))

import run_checks as rc  # noqa: E402

# 실제 잠금(data/ops/run_checks.lock)을 쓰지 않는다: 운영 배치가 돌 때도 시험이 맞게 돈다(13 C-018)
rc.LOCK = Path(tempfile.mkdtemp()) / "run_checks.lock"


class RunChecksTest(unittest.TestCase):
    def test_command_is_argument_list_without_shell_quotes(self):
        a = SimpleNamespace(date="2026-12-01", partial=False)
        # 어느 docker를 쓸지는 PC 환경(WSL 연동 여부)에 달려 있어 시험에서는 정해서 넘긴다
        cmd = rc.docker_cmd("C:\\repo", rc.job_args("silver", a), docker="docker.exe")
        self.assertEqual(cmd[:2], ["docker.exe", "run"])
        self.assertIn("C:\\repo\\pipelines:/app/pipelines:ro", cmd)
        self.assertEqual(cmd[-1], "--date=2026-12-01")
        self.assertFalse(any("'" in x for x in cmd))  # cmd를 거치는 작은따옴표가 없다
        g = rc.job_args("gold", SimpleNamespace(date="2026-12-02", partial=True))
        self.assertEqual(g[-3:], ["--from=2026-12-02", "--to=2026-12-02", "--partial"])
        with self.assertRaises(ValueError):
            rc.job_args("nope", a)

    def test_ai_ready_job_writes_as_spark_with_compact_budget(self):
        a = SimpleNamespace(date="2026-12-10")
        self.assertEqual(
            rc.job_args("ai_ready", a),
            ["/app/pipelines/ai_ready.py", "--lake=hdfs://upbit/lake", "--date=2026-12-10"],
        )
        a.checked = True
        self.assertEqual(rc.job_args("ai_ready", a)[-1], "--checked")
        cmd = rc.docker_cmd("/repo", rc.job_args("ai_ready", a), docker="docker")
        self.assertEqual(cmd[cmd.index("-u") + 1], "spark")
        self.assertEqual(cmd[cmd.index("--memory") + 1], "2560m")
        self.assertIn("--driver-memory=1536m", cmd)

    def test_recon_jobs_use_existing_guarded_runner(self):
        a = SimpleNamespace(date="2026-12-02", partial=False)
        self.assertEqual(rc.job_args("recon", a)[-1], "--date=2026-12-02")
        self.assertEqual(rc.job_args("recon", a)[0], "/app/pipelines/recon_row_count.py")
        self.assertEqual(
            rc.job_args("recon-cases", a)[0], "/tests/scenarios/recon_row_count_cases.py"
        )
        self.assertEqual(
            rc.job_args("silver-cases", a),
            [
                "/tests/scenarios/silver_bad_cases.py",
                "--pipelines=/app/pipelines",
                "--contracts=/contracts",
            ],
        )
        self.assertEqual(rc.job_args("silver-replay", a)[0], "/tests/scenarios/silver_replay.py")
        self.assertEqual(
            rc.job_args("gold-dv-cases", a),
            ["/tests/scenarios/gold_dv_cases.py", "--lake=hdfs://upbit/lake", "--date=2026-12-02"],
        )
        self.assertEqual(
            rc.job_args("gold-conflict-cases", a),
            ["/tests/scenarios/gold_conflict_cases.py", "--lake=hdfs://upbit/lake"],
        )
        self.assertEqual(
            rc.job_args("compact_gold", a)[3:],
            ["--before=2026-12-03", "--from=2026-12-02", "--verify", "--gold"],
        )
        a.start = "2026-11-29"
        self.assertEqual(
            rc.job_args("ml-build", a)[2:],
            ["--from=2026-11-29", "--to=2026-12-02", "--feature-version=v1"],  # 기본은 v1 그대로
        )
        a.feature_version = "v2"
        self.assertEqual(rc.job_args("ml-build", a)[-1], "--feature-version=v2")
        a.markets, a.select_until = 32, "2026-12-02"
        self.assertEqual(
            rc.job_args("ml-build", a)[-2:], ["--markets=32", "--select-until=2026-12-02"]
        )
        a.feature_version, a.markets, a.select_until = "v1", 0, ""
        cmd = rc.docker_cmd("C:\\repo", rc.job_args("ml-build", a))
        self.assertIn("C:\\repo\\ml:/app/ml:ro", cmd)
        self.assertIn("C:\\repo\\data\\ml:/ml-out:rw", cmd)
        a.since = "ds-20261207-0700"
        self.assertEqual(rc.job_args("ml-spark-gbt", a)[1], "--data=/ml-out/ds-20261207-0700")
        a.since = "2026-12-07T05:01:00"
        self.assertEqual(rc.job_args("rest-backfill-check", a)[-1], "--since=2026-12-07T05:01:00")
        a.until = "2026-12-10T12:00:00"
        self.assertEqual(rc.job_args("rest-backfill-check", a)[-1], "--until=2026-12-10T12:00:00")
        a.until = ""
        self.assertIn("C:\\repo\\tests:/tests:ro", rc.docker_cmd("C:\\repo", []))
        for job in ("recon", "recon-cases"):
            cmd = rc.docker_cmd("C:\\repo", rc.job_args(job, a))
            self.assertEqual(cmd[cmd.index("-u") + 1], "spark")
        cmd = rc.docker_cmd("C:\\repo", rc.job_args("gold", a))
        self.assertEqual(cmd[cmd.index("-u") + 1], "0")

    def test_summarize_records_whether_recompute_changed_gold(self):
        same = ['GOLD {"table": "fact_candle_1m", "wap": "same", "problems": []}']
        pub = ['GOLD {"table": "fact_candle_1m", "wap": "publish", "problems": []}']
        self.assertFalse(rc.summarize(same)["changed"])
        self.assertTrue(rc.summarize(pub)["changed"])
        self.assertNotIn("changed", rc.summarize(["PASS x"]))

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

    def test_output_error_stops_owned_container_before_releasing_lock(self):
        guard = mock.Mock()
        guard.poll.return_value = None
        job = mock.Mock(stdout=iter(["PASS x\n"]))
        job.poll.return_value = 0
        job.wait.return_value = 143
        log = mock.Mock()
        log.write.side_effect = OSError("disk full")
        with (
            mock.patch.object(rc.subprocess, "Popen", return_value=job),
            mock.patch.object(rc.subprocess, "run") as run,
        ):
            with self.assertRaises(OSError):
                rc.run_job(["docker.exe"], log, guard)
        run.assert_called_once()
        job.wait.assert_called_once()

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

    def test_mid_run_result_marks_failure_before_next_job(self):
        # Gemini 검토 12-15: 묶어 돌릴 때 앞 작업이 실패해도 중간 결과 파일에 code 0이 남았다
        seen = []
        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / "r"
            guard = mock.Mock()
            guard.poll.return_value = None

            def fake(job, cmd, log, g):
                if seen or Path(f"{out}.json").exists():
                    saved = json.loads(Path(f"{out}.json").read_text(encoding="utf-8"))
                    seen.append(saved["code"])
                else:
                    seen.append(None)
                return (1, ["FAIL x\n"], True, 1) if len(seen) == 1 else (0, ["PASS y\n"], True, 1)

            with (
                mock.patch.object(rc.mem_guard, "read_now", return_value=(80, 9000)),
                mock.patch.object(rc.work_mark, "DEFAULT", Path(d) / "work.json"),
                mock.patch.object(rc.subprocess, "Popen", return_value=guard),
                mock.patch.object(
                    rc.subprocess,
                    "run",
                    return_value=subprocess.CompletedProcess([], 0, "C:\\r\n", ""),
                ),
                mock.patch.object(rc, "run_with_retry", side_effect=fake),
                mock.patch.object(rc.time, "sleep"),
            ):
                code = rc.main(["gold", "recon", "--date", "2026-12-01", "--out", str(out)])
        self.assertEqual(code, rc.FAILED)
        self.assertEqual(seen, [None, rc.FAILED])  # 둘째 작업이 볼 때 이미 실패로 적혀 있다

    def test_out_with_json_suffix_refused(self):
        with self.assertRaises(SystemExit):
            rc.main(["gold", "--date", "2026-12-01", "--out", "data/probes/x.json"])

    def test_refuses_to_start_over_memory_limit(self):
        with mock.patch.object(rc.mem_guard, "read_now", return_value=(91, 9000)):
            self.assertEqual(rc.main(["gold", "--date", "2026-12-01"]), rc.LIMIT)


class BatchSafetyTest(unittest.TestCase):
    def test_new_job_ranges_and_permissions(self):
        a = SimpleNamespace(date="2026-12-02", partial=False)
        c = rc.job_args("compact", a)
        self.assertIn("--before=2026-12-03", c)
        self.assertIn("--verify", c)
        compact_cmd = rc.docker_cmd("C:\\repo", c)
        self.assertEqual(compact_cmd[compact_cmd.index("--memory") + 1], "2560m")
        self.assertIn("--driver-memory=1536m", compact_cmd)
        cmd = rc.docker_cmd("C:\\repo", c)
        self.assertEqual(cmd[cmd.index("-u") + 1], "spark")
        c = rc.job_args("recon_candles", a)
        self.assertIn("--out=/recon", c)
        self.assertIn("C:\\repo\\data\\recon:/recon:rw", rc.docker_cmd("C:\\repo", c))

    def assert_integer_memory(self, cmd):
        values = []
        for i, arg in enumerate(cmd):
            if arg.startswith("--") and "memory" in arg:
                value = arg.split("=", 1)[1] if "=" in arg else cmd[i + 1]
                self.assertIsNotNone(re.fullmatch(r"[1-9][0-9]*[mg]", value), (arg, value))
                values.append(value)
        self.assertGreaterEqual(len(values), 2)  # Docker 상한과 Spark 드라이버 모두

    def test_all_jobs_generate_integer_memory_with_units(self):
        for job in (
            "bronze",
            "silver",
            "gold",
            "contract",
            "recon",
            "recon-cases",
            "compact",
            "recon_candles",
        ):
            for partial in (False, True):
                with self.subTest(job=job, partial=partial):
                    args = SimpleNamespace(date="2026-12-03", partial=partial)
                    self.assert_integer_memory(rc.docker_cmd("C:\\repo", rc.job_args(job, args)))

    def test_memory_check_rejects_fractional_values_for_both_options(self):
        args = SimpleNamespace(date="2026-12-03", partial=False)
        cmd = rc.docker_cmd("C:\\repo", rc.job_args("compact", args))
        for option, value in (("--driver-memory", "1.5g"), ("--memory", "2.5g")):
            with self.subTest(option=option):
                bad = cmd.copy()
                i = next(i for i, token in enumerate(bad) if token.split("=", 1)[0] == option)
                if "=" in bad[i]:
                    bad[i] = f"{option}={value}"
                else:
                    bad[i + 1] = value
                with self.assertRaises(AssertionError):
                    self.assert_integer_memory(bad)

    def test_compact_is_one_day_and_maintenance_jobs_need_explicit_scope(self):
        a = SimpleNamespace(date="2026-12-03", partial=False, tables="", retain_hours=None)
        self.assertIn("--from=2026-12-03", rc.job_args("compact", a))
        r = rc.job_args("recompress", a)
        self.assertIn("--action=recompress", r)
        self.assertNotIn("--from=2026-12-03", r)
        with self.assertRaises(ValueError):  # 표·보존 시간 없이 지우지 않는다
            rc.job_args("vacuum", a)
        a.tables = "bronze_orderbook_raw"
        with self.assertRaises(ValueError):
            rc.job_args("vacuum", a)
        a.retain_hours = 0
        v = rc.job_args("vacuum", a)
        self.assertIn("--retain-hours=0", v)
        self.assertIn("--tables=bronze_orderbook_raw", v)
        cmd = rc.docker_cmd("C:\\repo", v)
        self.assertEqual(cmd[cmd.index("-u") + 1], "spark")
        self.assertIn("--master=local[1]", rc.docker_cmd("C:\\repo", r))
        self.assertIn("--master=local[2]", rc.docker_cmd("C:\\repo", rc.job_args("compact", a)))

    def test_daily_vacuum_keeps_24_hours_for_all_tables(self):
        a = SimpleNamespace(date="2026-12-03", partial=False)
        v = rc.job_args("vacuum_daily", a)
        self.assertIn("--retain-hours=24", v)
        self.assertIn("--tables=all", v)
        self.assertIn("--action=vacuum", v)

    def test_gold_recompute_rebuilds_one_day_as_hdfs_writer(self):
        a = SimpleNamespace(date="2026-12-04", partial=False, tables="")
        g = rc.job_args("gold_recompute", a)
        self.assertEqual(g[0], "/app/pipelines/gold_stream.py")
        self.assertIn("--from=2026-12-04", g)
        self.assertIn("--to=2026-12-04", g)
        self.assertIn("--tables=fact_candle_1m", g)  # 기본은 늦은 체결이 생기는 캔들만
        self.assertIn("--contracts=/contracts", g)  # 이미지 기본 경로가 아니라 마운트한 곳
        cmd = rc.docker_cmd("C:\\repo", g)
        self.assertEqual(cmd[cmd.index("-u") + 1], "spark")  # root면 HDFS 쓰기 거절(T-009)
        a.tables = "fact_orderbook_1m"
        self.assertIn("--tables=fact_orderbook_1m", rc.job_args("gold_recompute", a))

    def test_retention_sets_same_hours_as_daily_vacuum(self):
        a = SimpleNamespace(date="2026-12-06", partial=False)
        r = rc.job_args("retention", a)
        self.assertIn("--action=retention", r)
        self.assertIn(f"--retain-hours={rc.DAILY_RETAIN_HOURS}", r)
        self.assertIn("--tables=all", r)
        self.assertEqual(
            rc.docker_cmd("C:\\repo", r)[rc.docker_cmd("C:\\repo", r).index("-u") + 1], "spark"
        )

    def test_gold_recompute_retries_only_when_lost_to_stream(self):
        lost = ["io.delta.exceptions.ConcurrentAppendException: [DELTA_CONCURRENT_APPEND...]"]
        self.assertTrue(rc.lost_to_stream(lost))
        self.assertFalse(rc.lost_to_stream(["java.lang.OutOfMemoryError: Java heap space"]))
        self.assertEqual(rc.RETRIES.get("gold_recompute"), 3)
        self.assertNotIn("compact", rc.RETRIES)  # 다시 쓰는 작업은 다시 하지 않는다

    def test_retry_loop_stops_on_success_other_error_and_limit(self):
        lost = (1, ["ConcurrentAppendException"], True)
        ok = (0, [], True)

        def go(job, results, waits):
            it = iter(results)
            r = rc.run_with_retry(job, [], None, None, lambda c, lg, g: next(it), waits.append)
            return r[0], r[3]

        waits = []
        self.assertEqual(go("gold_recompute", [lost, ok], waits), (0, 2))  # 진 뒤 두 번째 성공
        self.assertEqual(go("gold_recompute", [lost] * 5, waits), (1, 3))  # 세 번까지만
        oom = (1, ["OutOfMemoryError"], True)
        self.assertEqual(go("gold_recompute", [oom, ok], waits), (1, 1))  # 다른 오류는 그대로
        self.assertEqual(go("compact", [lost, ok], waits), (1, 1))  # 다시 쓰는 작업은 안 함
        dead = (1, ["ConcurrentAppendException"], False)
        self.assertEqual(go("gold_recompute", [dead, ok], waits), (1, 1))  # 감시 죽으면 멈춤
        self.assertEqual(waits, [rc.RETRY_WAIT] * 3)

    def test_vacuum_without_scope_refused_before_start(self):
        with mock.patch.object(rc.mem_guard, "read_now") as read:
            self.assertEqual(rc.main(["vacuum", "--date", "2026-12-03"]), rc.FAILED)
            read.assert_not_called()

    def test_gold_recompute_refuses_unfinished_day(self):
        # 12-15 검토: 다시 계산이 끝나지 않은 날을 지우며 쓰면 스트림이 막 쓴 분을 지울 수 있다
        with mock.patch.object(rc.mem_guard, "read_now") as read:
            self.assertEqual(rc.main(["gold_recompute", "--date", "2999-01-01"]), rc.FAILED)
            read.assert_not_called()

    def write_result(self, d, name, jobs):
        Path(d, f"checks_2026-12-14_{name}.json").write_text(
            json.dumps({"date": "2026-12-14", "jobs": jobs})
        )

    def test_checked_needs_passed_recon_and_candles_and_contract(self):
        ok = {"rc": 0, "FAIL": 0, "errors": 0}
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(
                rc.not_passed("2026-12-14", probes=Path(d)), ["recon", "recon_candles", "contract"]
            )
            self.write_result(d, "1", {"recon_candles": ok})
            self.write_result(d, "2", {"contract": {**ok, "FAIL": 1}})
            # 건수 대사(recon)도 통과해야 한다(사용자 승인 12-15)
            self.assertEqual(rc.not_passed("2026-12-14", probes=Path(d)), ["recon", "contract"])
            self.write_result(d, "2b", {"recon": ok})
            self.assertEqual(rc.not_passed("2026-12-14", probes=Path(d)), ["contract"])
            self.write_result(d, "3", {"contract": ok})
            self.assertEqual(rc.not_passed("2026-12-14", probes=Path(d)), [])
            Path(d, "checks_2026-12-14_9.json").write_text("{깨짐")
            self.assertEqual(rc.not_passed("2026-12-14", probes=Path(d)), [])

    def test_latest_result_wins(self):
        import os
        import time

        with tempfile.TemporaryDirectory() as d:
            self.write_result(
                d, "a", {"recon": {"rc": 0}, "recon_candles": {"rc": 0}, "contract": {"rc": 0}}
            )
            self.write_result(d, "b", {"recon_candles": {"rc": 1}})
            old = time.time() - 100
            os.utime(Path(d, "checks_2026-12-14_a.json"), (old, old))
            self.assertEqual(rc.not_passed("2026-12-14", probes=Path(d)), ["recon_candles"])

    def write_at(self, d, name, body, at):
        import os

        p = Path(d, f"checks_2026-12-14_{name}.json")
        p.write_text(json.dumps({"date": "2026-12-14", **body}))
        os.utime(p, (at, at))

    def test_recompute_after_checks_voids_pass(self):
        # 12-15 후속 검토: 검사 통과 뒤 다시 계산으로 Gold가 바뀌면 옛 통과를 인정하면 안 된다
        ok = {"rc": 0, "FAIL": 0, "errors": 0}
        with tempfile.TemporaryDirectory() as d:
            self.write_at(d, "1", {"jobs": {"gold_recompute": ok}, "code": 0}, 100)
            for i, j in enumerate(("recon", "recon_candles", "contract")):
                self.write_at(d, f"2{i}", {"jobs": {j: ok}, "code": 0}, 200 + i)
            self.assertEqual(rc.not_passed("2026-12-14", probes=Path(d)), [])
            self.write_at(d, "3", {"jobs": {"gold_recompute": ok}, "code": 0}, 300)
            self.assertEqual(
                rc.not_passed("2026-12-14", probes=Path(d)), ["recon", "recon_candles", "contract"]
            )

    def test_other_failure_in_same_run_voids_pass(self):
        # 한 실행에서 gold 검사가 FAIL이면(code 1) 같은 실행의 대사 통과도 치지 않는다
        ok = {"rc": 0, "FAIL": 0, "errors": 0}
        with tempfile.TemporaryDirectory() as d:
            body = {"jobs": {"gold": {**ok, "FAIL": 1}, "recon": ok, "recon_candles": ok,
                             "contract": ok}, "code": 1}  # fmt: skip
            self.write_at(d, "1", body, 100)
            self.assertEqual(
                rc.not_passed("2026-12-14", probes=Path(d)), ["recon", "recon_candles", "contract"]
            )

    def test_same_mtime_is_ordered_by_name(self):
        ok = {"rc": 0, "FAIL": 0, "errors": 0}
        with tempfile.TemporaryDirectory() as d:
            self.write_at(d, "a", {"jobs": {"recon": {"rc": 1}}, "code": 1}, 100)
            self.write_at(d, "b", {"jobs": {"recon": ok}, "code": 0}, 100)
            self.assertEqual(rc.not_passed("2026-12-14", ("recon",), Path(d)), [])

    def test_checked_ai_ready_refused_without_records(self):
        with (
            tempfile.TemporaryDirectory() as d,
            mock.patch.object(rc, "PROBES", Path(d)),
            mock.patch.object(rc.mem_guard, "read_now") as read,
        ):
            self.assertEqual(rc.main(["ai_ready", "--checked", "--date", "2026-12-14"]), rc.FAILED)
            self.assertEqual(
                rc.main(["contract", "ai_ready", "--checked", "--date", "2026-12-14"]), rc.FAILED
            )
            read.assert_not_called()

    def test_compact_waits_for_existing_utc_one_hour_cutoff(self):
        now = datetime(2026, 12, 3, 0, 59, tzinfo=timezone.utc)
        with self.assertRaises(ValueError):
            rc.finished_before("2026-12-02", now)
        now = datetime(2026, 12, 3, 1, 0, tzinfo=timezone.utc)
        self.assertEqual(str(rc.finished_before("2026-12-02", now)), "2026-12-03")

    def test_lock_conflict_does_not_touch_other_work(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "lock"
            with rc.batch_lock(path):
                with self.assertRaises(rc.BatchBusy), rc.batch_lock(path):
                    self.fail("잠금 중복 획득")
                with (
                    mock.patch.object(rc, "LOCK", path),
                    mock.patch.object(rc, "main_locked") as run,
                ):
                    self.assertEqual(rc.main(["gold", "--date", "2026-12-02"]), rc.BUSY)
                    run.assert_not_called()
            with rc.batch_lock(path):
                pass
            self.assertTrue(path.exists())

    def test_lock_released_after_exception(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "lock"
            with self.assertRaises(RuntimeError), rc.batch_lock(path):
                raise RuntimeError("실패")
            with rc.batch_lock(path):
                pass

    def test_peak_ignores_unreadable_not_zero_or_stale(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "g"
            self.assertEqual(rc.peak_commit(path, 84), 84)
            path.write_text("t\t85\t9000\nt\t못읽음\t못읽음\nt\t87\t8000\n")
            self.assertEqual(rc.peak_commit(path, 84), 87)
            path.write_text("old\t99\t8000\n")
            start = path.stat().st_size
            with path.open("a") as stream:
                stream.write("new\t85\t8000\n")
            self.assertEqual(rc.peak_commit(path, 84, start), 85)
            self.assertIn("old\t99", path.read_text())

    def run_with_failure(self, stop=False, spawn_error=False):
        with tempfile.TemporaryDirectory() as d:
            out, mark = Path(d) / "result", Path(d) / "work"
            guard = mock.Mock()
            guard.poll.return_value = None

            def job(*args):
                Path(f"{out}.guard.tsv").write_text("t\t87\t8000\n")
                return 1, ["FAIL data"], True

            with (
                mock.patch.object(rc, "LOCK", Path(d) / "lock"),
                mock.patch.object(rc.mem_guard, "read_now", return_value=(84, 9000)),
                mock.patch.object(rc.work_mark, "DEFAULT", mark),
                mock.patch.object(
                    rc.subprocess,
                    "run",
                    return_value=subprocess.CompletedProcess([], 0, "C:\\r\n", ""),
                ),
                mock.patch.object(
                    rc.subprocess,
                    "Popen",
                    return_value=guard,
                    side_effect=OSError("spawn") if spawn_error else None,
                ),
                mock.patch.object(rc.time, "sleep"),
                mock.patch.object(rc, "run_job", side_effect=job) as run,
            ):
                args = ["silver", "gold", "--date", "2026-12-02", "--out", str(out)]
                if stop:
                    args += ["--stop-on-fail"]
                if spawn_error:
                    with self.assertRaises(OSError):
                        rc.main(args)
                else:
                    self.assertEqual(rc.main(args), rc.FAILED)
            saved = json.loads(Path(f"{out}.json").read_text())
            self.assertFalse(mark.exists())
            self.assertEqual(saved["code"], rc.FAILED)
            self.assertEqual(saved["max_commit_pct"], 84 if spawn_error else 87)
            return run.call_count

    def test_manual_default_continues_after_failure(self):
        self.assertEqual(self.run_with_failure(), 2)

    def test_stop_option_skips_later_jobs(self):
        self.assertEqual(self.run_with_failure(stop=True), 1)

    def test_guard_spawn_failure_cleans_marker_and_records_failure(self):
        self.assertEqual(self.run_with_failure(spawn_error=True), 0)


class HangTest(unittest.TestCase):
    """Windows-WSL 연결이 끊겨 docker.exe가 걸려도 실행기는 끝난다(14 T-026)."""

    def test_stop_that_hangs_kills_client(self):
        guard = mock.Mock()
        guard.poll.return_value = 0  # 감시가 죽음 → stop
        job = mock.Mock(stdout=iter(["PASS x\n"]))
        job.wait.side_effect = [rc.subprocess.TimeoutExpired("docker", 1), 143]
        with (
            mock.patch.object(rc.subprocess, "Popen", return_value=job),
            mock.patch.object(
                rc.subprocess, "run", side_effect=rc.subprocess.TimeoutExpired("docker", 60)
            ) as run,
            redirect_stdout(io.StringIO()),
        ):
            code, _lines, alive = rc.run_job(["docker.exe"], mock.Mock(), guard)
        self.assertEqual(run.call_args.kwargs["timeout"], rc.STOP_TIMEOUT)
        self.assertGreaterEqual(job.kill.call_count, 1)
        self.assertEqual((code, alive), (143, False))

    def test_silent_job_is_stopped_after_idle_timeout(self):
        stopped = threading.Event()
        guard = mock.Mock()
        guard.poll.return_value = None  # 감시는 살아 있음

        def silent():
            if not stopped.wait(5):
                raise AssertionError("출력이 없는데 멈추지 않음")
            yield from ()

        job = mock.Mock(stdout=silent())
        job.poll.side_effect = lambda: 137 if stopped.is_set() else None
        job.wait.return_value = 137
        with (
            mock.patch.object(rc.subprocess, "Popen", return_value=job),
            mock.patch.object(rc.subprocess, "run", side_effect=lambda *a, **k: stopped.set()),
            redirect_stdout(io.StringIO()) as out,
        ):
            code, _lines, alive = rc.run_job(
                ["docker.exe"], mock.Mock(), guard, every=0.01, idle=0.05
            )
        self.assertEqual((code, alive), (137, False))
        self.assertIn("출력 없음", out.getvalue())


class NativeDockerTest(unittest.TestCase):
    def test_paths_for_wsl_docker_and_windows_docker(self):
        lin = rc.docker_cmd("/mnt/c/repo", ["/app/pipelines/x.py"], docker="/usr/bin/docker")
        self.assertEqual(lin[0], "/usr/bin/docker")
        self.assertIn("/mnt/c/repo/docker/hadoop:/opt/hadoop-conf:ro", lin)
        self.assertIn("/mnt/c/repo/data/recon:/recon:rw", lin)
        win = rc.docker_cmd("C:\\repo", ["/app/pipelines/x.py"], docker="docker.exe")
        self.assertIn("C:\\repo\\docker\\hadoop:/opt/hadoop-conf:ro", win)
        self.assertIn("C:\\repo\\data\\ml:/ml-out:rw", win)

    def test_remove_orphan_ignores_failures(self):
        calls = []
        rc.remove_orphan(run=lambda *a, **k: calls.append(a[0]))
        self.assertEqual(calls[0][1:], ["rm", "-f", rc.NAME])

        def boom(*a, **k):
            raise rc.subprocess.TimeoutExpired("docker", 60)

        rc.remove_orphan(run=boom)  # 예외를 올리지 않음

    def test_infra_codes(self):
        self.assertIn(125, rc.INFRA_RC)
        self.assertNotEqual(rc.INFRA, rc.FAILED)


if __name__ == "__main__":
    unittest.main()
