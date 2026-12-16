import importlib.util
import io
import json
import sys
import unittest
from contextlib import nullcontext, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dags import daily_checks as dc  # noqa: E402


class DailyPlanTest(unittest.TestCase):
    def test_order_dependencies_and_previous_day(self):
        plan = dc.daily_plan(datetime(2026, 12, 3, 1, 30, tzinfo=timezone.utc))
        self.assertEqual(
            tuple(x[0] for x in plan),
            (
                "compact",
                "silver",
                "gold_recompute",
                "gold",
                "recon",
                "recon_candles",
                "contract",
                "ai_ready",
                "compact_gold",
                "vacuum_daily",
            ),
        )
        self.assertEqual({x[0]: x[1] for x in plan}, dc.UPSTREAM)
        # 기다리는 작업은 모두 앞 순서에 있음(순환 없음)
        for job, upstream, _ in plan:
            for prev in upstream:
                self.assertLess(dc.JOBS.index(prev), dc.JOBS.index(job))
        self.assertEqual({x[2] for x in plan}, {"2026-12-02"})
        for job, _, day in plan:
            self.assertEqual(json.loads(dc.runner_script(job, day)), {"job": job, "date": day})

    def test_checks_do_not_block_each_other(self):
        # 12-07·12-10: 공식 캔들 대사 FAIL로 contract가 건너뛰어짐 → 검사 셋은 gold만 기다림
        for job in ("recon", "recon_candles", "contract"):
            self.assertEqual(dc.UPSTREAM[job], ("gold",))
        self.assertNotIn("recon_candles", dc.UPSTREAM["contract"])
        # 정리 작업은 검사가 모두 끝난 뒤
        self.assertEqual(
            set(dc.UPSTREAM["compact_gold"]), {"recon", "recon_candles", "contract", "ai_ready"}
        )
        self.assertNotIn(dc.VERDICT, dc.JOBS)

    def test_ai_ready_only_after_candle_recon_and_contract_pass(self):
        # A-010: 학습은 그날 건수 대사·공식 캔들 대사·contract를 통과한 날만. 셋 다 성공해야 돈다
        self.assertEqual(set(dc.UPSTREAM["ai_ready"]), {"recon", "recon_candles", "contract"})
        self.assertEqual(dc.trigger_rule("ai_ready"), "all_success")

    def test_date_uses_interval_end_not_current_time(self):
        for instant, want in [
            (datetime(2027, 1, 1, 1, 30, tzinfo=timezone.utc), "2026-12-31"),
            (datetime(2026, 12, 2, 15, 0, tzinfo=timezone.utc), "2026-12-02"),
            (datetime(2024, 3, 1, 1, 30, tzinfo=timezone.utc), "2024-02-29"),
        ]:
            self.assertEqual(dc.target_date(instant), want)
        with self.assertRaises(ValueError):
            dc.target_date(datetime(2026, 12, 3))

    def test_command_rejects_shell_input(self):
        for job, day in [
            ("gold; rm", "2026-12-02"),
            ("gold", "2026-12-02;id"),
            ("gold", "2026-2-1"),
        ]:
            with self.assertRaises(ValueError):
                dc.runner_script(job, day)

    def test_failure_notice_does_not_include_exception_secrets(self):
        msg = dc.failure_message(
            {
                "task_instance": SimpleNamespace(task_id="gold", log_url="/task-log"),
                "data_interval_end": datetime(2026, 12, 3, 1, 30, tzinfo=timezone.utc),
                "exception": "secret-value",
            }
        )
        self.assertIn("2026-12-02 / gold", msg)
        self.assertNotIn("secret-value", msg)

    def test_webhook_env_first_then_connection_else_clear_error(self):
        class Conn:
            password = "https://example.invalid/conn"

        def conn(_name):
            return Conn()

        def missing(_name):
            raise LookupError("The conn_id `discord_general` isn't defined")

        env = {"DISCORD_WEBHOOK_GENERAL": "https://example.invalid/env"}
        self.assertEqual(dc.discord_webhook(env, conn), "https://example.invalid/env")
        self.assertEqual(dc.discord_webhook({}, conn), "https://example.invalid/conn")
        self.assertEqual(dc.discord_webhook({"DISCORD_WEBHOOK_GENERAL": "  "}, conn), Conn.password)
        # 12-07~12-10 상태: 환경 변수도 Connection도 없음 → 숨기지 않고 설정 없음으로 실패
        with self.assertRaisesRegex(RuntimeError, "설정 없음"):
            dc.discord_webhook({}, missing)
        with self.assertRaisesRegex(RuntimeError, "설정 없음"):
            dc.discord_webhook({}, None)

    def test_failure_request_sets_own_user_agent(self):
        # 파이썬 기본 User-Agent(Python-urllib)는 Discord가 403으로 막음(12-10 실측, 14 T-034)
        req = dc.failure_request("https://example.invalid/x", "일일 배치 실패")
        ua = req.get_header("User-agent")
        self.assertTrue(ua and not ua.startswith("Python-urllib"), ua)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(json.loads(req.data)["content"], "일일 배치 실패")

    def test_scheduler_gets_webhook_env_file(self):
        text = (ROOT / "docker/airflow/compose.yml").read_text(encoding="utf-8")
        block = text.split("  scheduler:", 1)[1].split("\n  dag-processor:", 1)[0]
        self.assertIn("/opt/upbit/webhook" + ".conf", block)
        self.assertIn("./secrets/runtime.env", block)

    def test_cleanup_runs_even_if_checks_fail_others_need_success(self):
        # 정리 작업(Gold 합치기·VACUUM)만 앞 검사 결과와 상관없이 돌고 검사는 앞이 성공해야 돈다
        for job in ("compact_gold", "vacuum_daily"):
            self.assertEqual(dc.trigger_rule(job), "all_done")
        for job in dc.JOBS:
            if job not in ("compact_gold", "vacuum_daily"):
                self.assertEqual(dc.trigger_rule(job), "all_success")
        self.assertEqual(dc.JOBS[-2:], ("compact_gold", "vacuum_daily"))
        with self.assertRaises(ValueError):
            dc.trigger_rule("nope")

    def test_short_recons_run_before_contract(self):
        # 12-15 contract가 먼저 돌아 대사가 13:32에야 시작(14 T-050)
        self.assertGreater(dc.priority("recon"), dc.priority("recon_candles"))
        self.assertGreater(dc.priority("recon_candles"), dc.priority("contract"))
        with self.assertRaises(ValueError):
            dc.priority("nope")

    def test_first_run_targets_1206_not_older_days(self):
        first_end = dc.FIRST_INTERVAL_START + timedelta(days=1)
        self.assertEqual(dc.target_date(first_end), "2026-12-06")
        self.assertGreaterEqual(dc.FIRST_INTERVAL_START.date().isoformat(), "2026-12-06")

    def test_optional_airflow_is_not_required(self):
        if importlib.util.find_spec("airflow") is None:
            self.assertIsNone(dc.dag)

    @unittest.skipIf(dc.dag is None, "Airflow/SSH provider 미설치: 실제 DAG 로딩 미검증")
    def test_real_airflow_dependencies_when_available(self):
        self.assertEqual(dc.dag.max_active_runs, 1)
        self.assertTrue(dc.dag.catchup)
        for job, upstream, _ in dc.daily_plan(datetime(2026, 12, 3, tzinfo=dc.KST)):
            self.assertEqual(dc.dag.get_task(job).upstream_task_ids, set(upstream))
        verdict = dc.dag.get_task(dc.VERDICT)
        self.assertEqual(verdict.upstream_task_ids, set(dc.JOBS))
        self.assertEqual(
            getattr(verdict.trigger_rule, "value", verdict.trigger_rule), "all_success"
        )
        for job in dc.JOBS:
            self.assertEqual(dc.dag.get_task(job).priority_weight, dc.priority(job))
        # 실행 상태를 정하는 마지막 단계는 판정 하나
        self.assertEqual({t.task_id for t in dc.dag.leaves}, {dc.VERDICT})


class SSHOutputTest(unittest.TestCase):
    def channel(self, lines, code=0):
        channel = MagicMock()
        channel.makefile.return_value = nullcontext(lines)
        channel.recv_exit_status.return_value = code
        return channel

    def test_text_bytes_mixed_invalid_utf8_and_empty_output(self):
        for lines, expected in [
            (["한글\n"], "한글\n"),
            (["한글\n".encode()], "한글\n"),
            (["시작\n", b"PASS\n"], "시작\nPASS\n"),
            ([b"bad \xff\n"], "bad \ufffd\n"),
            ([], ""),
        ]:
            with self.subTest(lines=lines), redirect_stdout(io.StringIO()) as output:
                channel = self.channel(lines)
                dc.execute_channel(channel, "compact", "2026-12-03")
                self.assertEqual(output.getvalue(), expected)
                channel.close.assert_called_once_with()
                channel.recv_exit_status.assert_called_once_with()
                self.assertEqual(
                    json.loads(channel.sendall.call_args.args[0]),
                    {"job": "compact", "date": "2026-12-03"},
                )

    def test_output_is_read_as_bytes(self):
        # 텍스트 모드면 paramiko가 엄격한 UTF-8로 먼저 풀다 Windows 오류 글자에서 넘어진다(14 T-041)
        channel = self.channel([b"\xf0\xb0 WSL 0x8007274c\n"], code=255)
        with redirect_stdout(io.StringIO()), self.assertRaises(dc.BatchRetryable):
            dc.execute_channel(channel, "recon", "2026-12-12")
        channel.makefile.assert_called_once_with("rb")

    def test_remote_failure_is_not_hidden_by_text_output(self):
        for line in ("실패\n", "실패\n".encode()):
            with self.subTest(line=line), redirect_stdout(io.StringIO()):
                channel = self.channel([line], code=1)
                with self.assertRaisesRegex(RuntimeError, "compact, 종료 코드 1"):
                    dc.execute_channel(channel, "compact", "2026-12-03")
                channel.close.assert_called_once_with()

    def test_read_failure_closes_channel_without_receiving_exit_status(self):
        def broken():
            yield "시작\n"
            raise OSError("SSH read failed")

        channel = self.channel(broken())
        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(OSError, "SSH read failed"):
            dc.execute_channel(channel, "compact", "2026-12-03")
        channel.close.assert_called_once_with()
        channel.recv_exit_status.assert_not_called()

    def test_request_failure_closes_channel(self):
        channel = self.channel([])
        channel.sendall.side_effect = OSError("SSH send failed")
        with self.assertRaisesRegex(OSError, "SSH send failed"):
            dc.execute_channel(channel, "compact", "2026-12-03")
        channel.close.assert_called_once_with()
        channel.recv_exit_status.assert_not_called()


class OpenChannelTest(unittest.TestCase):
    def test_keepalive_set_before_session(self):
        client = MagicMock()
        ch = dc.open_channel(client)
        transport = client.get_transport.return_value
        transport.set_keepalive.assert_called_once_with(dc.KEEPALIVE_S)
        self.assertIs(ch, transport.open_session.return_value)

    def test_missing_or_dead_transport_is_retryable(self):
        client = MagicMock()
        client.get_transport.return_value = None
        with self.assertRaises(dc.BatchRetryable):
            dc.open_channel(client)
        client.get_transport.return_value = MagicMock()
        client.get_transport.return_value.is_active.return_value = False
        with self.assertRaises(dc.BatchRetryable):
            dc.open_channel(client)


class RetryKindTest(unittest.TestCase):
    def channel(self, code):
        from contextlib import nullcontext
        from unittest.mock import MagicMock

        ch = MagicMock()
        ch.makefile.return_value = nullcontext([])
        ch.recv_exit_status.return_value = code
        return ch

    def test_data_fail_is_not_retried_infra_is(self):
        with self.assertRaises(dc.BatchFailed):
            dc.execute_channel(self.channel(1), "compact", "2026-12-03")
        # -1: 연결이 끊겨 종료 코드를 못 받음(keepalive로 끊긴 경우)
        for code in (-1, 2, 3, 4, 143):
            with self.subTest(code=code), self.assertRaises(dc.BatchRetryable):
                dc.execute_channel(self.channel(code), "compact", "2026-12-03")
        self.assertFalse(issubclass(dc.BatchRetryable, dc.BatchFailed))
