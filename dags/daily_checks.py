"""노트북 Airflow 일일 배치. 순서·날짜·명령 함수는 Airflow 없이도 import할 수 있다.

아직 배포하지 않음. upbit_batch SSH Connection extra의 wsl_repo에 PC 저장소를 설정한다.
Discord 일반 채널 웹훅은 discord_general Connection password에만 둔다.
"""

from __future__ import annotations

import json
import urllib.request
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
JOBS = ("compact", "silver", "gold", "recon", "recon_candles", "contract")
SCHEDULE = "30 10 * * *"


def target_date(interval_end: datetime) -> str:
    """스케줄 구간 끝의 한국 날짜 전날. 재실행 때 현재 날짜를 사용하지 않는다."""
    if interval_end.tzinfo is None:
        raise ValueError("시간대가 있는 구간 끝이 필요합니다")
    return (interval_end.astimezone(KST).date() - timedelta(days=1)).isoformat()


def daily_plan(interval_end: datetime) -> tuple:
    day = target_date(interval_end)
    return tuple((job, JOBS[i - 1] if i else None, day) for i, job in enumerate(JOBS))


def runner_script(job: str, day: str) -> str:
    if job not in JOBS or datetime.strptime(day, "%Y-%m-%d").date().isoformat() != day:
        raise ValueError("허용하지 않는 검사 또는 날짜")
    return f"exec python3 tools/run_checks.py --date {day} --stop-on-fail {job}\n"


def wsl_command(repo: str) -> str:
    # Windows cmd를 지나므로 경로에 명령 삽입 문자를 허용하지 않는다.
    if not repo.startswith("/") or any(c in repo for c in '\n\r"%&|<>^`$'):
        raise ValueError("안전한 WSL 절대 경로가 필요합니다")
    return f'wsl --cd "{repo}" -e bash -s'


def failure_message(context: dict) -> str:
    ti = context["task_instance"]
    day = target_date(context["data_interval_end"])
    return (
        f"일일 배치 실패: {day} / {ti.task_id}\n"
        "영향: 뒤 단계 중단. 할 일: PC 실행 결과·메모리 감시 로그 확인\n"
        f"로그: {ti.log_url}"
    )


# PC/CI에는 Airflow를 설치하지 않는다. 순수 함수 시험은 항상 실행한다.
try:
    from airflow.providers.ssh.hooks.ssh import SSHHook
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.sdk import DAG, BaseHook
    from airflow.timetables.interval import CronDataIntervalTimetable
except ImportError:
    dag = None
else:
    import pendulum

    def notify_failure(context):
        hook = BaseHook.get_connection("discord_general").password
        req = urllib.request.Request(
            hook,
            data=json.dumps({"content": failure_message(context)}, ensure_ascii=False).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        # 웹훅 URL·응답 본문은 로그에 내보내지 않는다.
        try:
            with urllib.request.urlopen(req, timeout=10):
                pass
        except OSError:
            raise RuntimeError("Discord 일반 채널 실패 통지 전송 실패") from None

    def execute_step(job, **context):
        day = target_date(context["data_interval_end"])
        hook = SSHHook(ssh_conn_id="upbit_batch", cmd_timeout=None)
        repo = BaseHook.get_connection("upbit_batch").extra_dejson["wsl_repo"]
        # bash -s 표준 입력으로 보내 cmd의 작은따옴표 손상을 피한다.
        with hook.get_conn() as client:
            channel = client.get_transport().open_session()
            try:
                channel.set_combine_stderr(True)
                channel.exec_command(wsl_command(repo))
                channel.sendall(runner_script(job, day).encode())
                channel.shutdown_write()
                with channel.makefile("r") as output:
                    for line in output:
                        print(line.decode("utf-8", errors="replace").rstrip(), flush=True)
                code = channel.recv_exit_status()
            finally:
                channel.close()
        if code != 0:
            raise RuntimeError(f"PC 배치 실패: {job}, 종료 코드 {code}")

    with DAG(
        dag_id="upbit_daily_checks",
        schedule=CronDataIntervalTimetable(SCHEDULE, timezone="Asia/Seoul"),
        start_date=pendulum.datetime(2026, 12, 2, 10, 30, tz="Asia/Seoul"),
        catchup=True,
        max_active_runs=1,
        max_active_tasks=1,
        is_paused_upon_creation=True,
        default_args={"retries": 0, "on_failure_callback": notify_failure},
        tags=["daily", "not-deployed"],
    ) as dag:
        tasks = {}
        for job, previous, _ in daily_plan(datetime(2026, 12, 3, 10, 30, tzinfo=KST)):
            tasks[job] = PythonOperator(
                task_id=job,
                python_callable=execute_step,
                op_kwargs={"job": job},
                trigger_rule="all_success",
            )
            if previous is not None:
                tasks[previous] >> tasks[job]
