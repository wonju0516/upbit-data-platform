import importlib.util
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dags import daily_checks as dc  # noqa: E402


class DailyPlanTest(unittest.TestCase):
    def test_order_dependencies_and_previous_day(self):
        plan = dc.daily_plan(datetime(2026, 12, 3, 1, 30, tzinfo=timezone.utc))
        self.assertEqual(
            tuple(x[0] for x in plan),
            ("compact", "silver", "gold", "recon", "recon_candles", "contract"),
        )
        self.assertEqual(tuple(x[1] for x in plan), (None, *dc.JOBS[:-1]))
        self.assertEqual({x[2] for x in plan}, {"2026-12-02"})
        for job, _, day in plan:
            self.assertIn("--stop-on-fail", dc.runner_script(job, day))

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
        self.assertEqual(dc.wsl_command("/repo path"), 'wsl --cd "/repo path" -e bash -s')
        for path in ("relative", '/repo" & bad', "/repo\ncommand", "/repo%PATH%"):
            with self.assertRaises(ValueError):
                dc.wsl_command(path)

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

    def test_optional_airflow_is_not_required(self):
        if importlib.util.find_spec("airflow") is None:
            self.assertIsNone(dc.dag)

    @unittest.skipIf(dc.dag is None, "Airflow/SSH provider 미설치: 실제 DAG 로딩 미검증")
    def test_real_airflow_dependencies_when_available(self):
        self.assertEqual(dc.dag.max_active_runs, 1)
        self.assertTrue(dc.dag.catchup)
        for job, previous, _ in dc.daily_plan(datetime(2026, 12, 3, tzinfo=dc.KST)):
            self.assertEqual(
                dc.dag.get_task(job).upstream_task_ids, {previous} if previous else set()
            )
