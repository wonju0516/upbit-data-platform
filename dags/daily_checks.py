"""노트북 Airflow 일일 배치. 순서·날짜·명령 함수는 Airflow 없이도 import할 수 있다.

upbit_batch SSH Connection은 전용 제한 키와 PC host key를 사용한다. DAG는 처음 일시 정지한다.
Discord 일반 채널 웹훅은 환경 변수 DISCORD_WEBHOOK_GENERAL(노트북 Grafana와 같은 값 파일을
스케줄러 env_file로 받음)에서 먼저 찾고, 없으면 discord_general Connection password를 쓴다.
12-07~12-10 실패 알림이 Connection이 없어 한 번도 안 갔다(14 T-034).
"""

from __future__ import annotations

import json
import os
import urllib.request
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
# gold_recompute: 긴 공백 뒤 REST로 늦게 보충된 체결을 Gold에 반영한 뒤 검사한다(14 T-018)
JOBS = (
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
)
# 각 작업이 기다리는 앞 작업. 서로 독립인 검사(recon·recon_candles·contract)는 gold만 기다려
# 하나가 실패해도 다른 검사는 돈다(12-07·12-10 contract가 대사 FAIL로 건너뛰어짐, notes/09 2절).
UPSTREAM = {
    "compact": (),
    "silver": ("compact",),
    "gold_recompute": ("silver",),
    "gold": ("gold_recompute",),
    "recon": ("gold",),
    "recon_candles": ("gold",),
    "contract": ("gold",),
    # ai_ready는 건수 대사·공식 캔들 대사·contract가 모두 성공한 날만 만든다
    # (11 A-010, 그래서 day_checked=true)
    "ai_ready": ("recon", "recon_candles", "contract"),
    "compact_gold": ("recon", "recon_candles", "contract", "ai_ready"),
    "vacuum_daily": ("compact_gold",),
}
# 마지막 판정: 모든 작업이 성공해야 성공. 하나라도 실패·건너뜀이면 판정이 upstream_failed가
# 되고 Airflow가 그날 실행을 실패로 표시한다(VACUUM이 늘 돌아 실패한 날도 '성공'으로
# 보이던 것, 14 T-034).
VERDICT = "verdict"
# 셋 다 gold만 기다려 한 번에 하나씩 돌 때(max_active_tasks=1) 고르는 순서가 정해지지 않아,
# 하루 전체 contract(약 2시간 20분)가 대사보다 먼저 돈 날은 대사 결과가 오후에야 나왔다
# (12-15: contract 11:10~13:32, recon 13:32, 14 T-050). 짧은 대사를 먼저 돌린다(제안 12-16)
PRIORITY = {"recon": 3, "recon_candles": 2}


def priority(job: str) -> int:
    if job not in JOBS:
        raise ValueError(f"모르는 작업: {job}")
    return PRIORITY.get(job, 1)


SCHEDULE = "30 10 * * *"
# 첫 구간 시작. 켤 때 지난 날짜(12-02~12-05)를 몰아서 다시 돌리지 않게 12-06부터 잡는다.
# 이 시각부터 하루 뒤(12-07 10:30)에 처음 돌고 대상은 12-06이다.
FIRST_INTERVAL_START = datetime(2026, 12, 6, 10, 30, tzinfo=KST)


def target_date(interval_end: datetime) -> str:
    """스케줄 구간 끝의 한국 날짜 전날. 재실행 때 현재 날짜를 사용하지 않는다."""
    if interval_end.tzinfo is None:
        raise ValueError("시간대가 있는 구간 끝이 필요합니다")
    return (interval_end.astimezone(KST).date() - timedelta(days=1)).isoformat()


# 검사 결과와 상관없이 앞 단계가 끝나면 도는 작업. VACUUM은 검사가 아니고, 공식 캔들 대사가
# 반올림 차이로 FAIL인 동안(열린 질문 #2)에도 Gold 옛 파일을 지워야 한다(14 T-023).
# compact_gold도 정리 작업이라 같음: 대사가 실패해도 Gold 그날 칸의 작은 파일·삭제 벡터를 합친다.
ALWAYS_RUN = ("compact_gold", "vacuum_daily")


def trigger_rule(job: str) -> str:
    if job not in JOBS:
        raise ValueError(f"모르는 작업: {job}")
    return "all_done" if job in ALWAYS_RUN else "all_success"


def daily_plan(interval_end: datetime) -> tuple:
    """(작업, 기다리는 앞 작업들, 대상 날짜). 순서는 JOBS."""
    day = target_date(interval_end)
    return tuple((job, UPSTREAM[job], day) for job in JOBS)


def runner_script(job: str, day: str) -> str:
    if job not in JOBS or datetime.strptime(day, "%Y-%m-%d").date().isoformat() != day:
        raise ValueError("허용하지 않는 검사 또는 날짜")
    return json.dumps({"job": job, "date": day}, separators=(",", ":")) + "\n"


def failure_message(context: dict) -> str:
    ti = context["task_instance"]
    day = target_date(context["data_interval_end"])
    return (
        f"일일 배치 실패: {day} / {ti.task_id}\n"
        "영향: 뒤 단계 중단. 할 일: PC 실행 결과·메모리 감시 로그 확인\n"
        f"로그: {ti.log_url}"
    )


class BatchFailed(RuntimeError):
    """검사 결과 FAIL·작업 오류(종료 코드 1). 다시 돌려도 같으므로 재시도하지 않는다."""


class BatchRetryable(RuntimeError):
    """감시 실패·잠금·메모리 한도 등 인프라로 못 돈 것(2·3·4). 잠시 뒤 다시 돌린다(T-026)."""


def discord_webhook(environ=None, get_connection=None) -> str:
    """실패 알림 웹훅. 환경 변수 → Airflow Connection 순서. 둘 다 없으면 분명히 실패한다."""
    environ = os.environ if environ is None else environ
    url = (environ.get("DISCORD_WEBHOOK_GENERAL") or "").strip()
    if url:
        return url
    if get_connection is not None:
        try:
            url = (get_connection("discord_general").password or "").strip()
        except Exception:  # Connection 없음(AirflowNotFoundException 등)
            url = ""
        if url:
            return url
    raise RuntimeError(
        "Discord 실패 알림 설정 없음: DISCORD_WEBHOOK_GENERAL 또는 discord_general Connection"
    )


def failure_request(url: str, message: str) -> urllib.request.Request:
    """Discord 웹훅 요청. 기본 User-Agent는 Discord가 403으로 막아(12-10 실측) 직접 붙인다."""
    return urllib.request.Request(
        url,
        data=json.dumps({"content": message}, ensure_ascii=False).encode(),
        headers={
            "Content-Type": "application/json",
            "User-Agent": "upbit-data-platform-airflow/1.0",
        },
        method="POST",
    )


# PC가 소리 없이 끊기면(전원·Tailscale 경로, FIN 없음) 읽기가 실행 시간 제한(4시간)까지 걸린다.
# 30초마다 keepalive를 보내 죽은 연결이면 TCP 재전송 제한 뒤 끊겨 재시도로 간다(14 T-045).
# 읽기 시간 제한은 두지 않는다: contract는 몇십 분 동안 PASS/FAIL 줄만 찍는다.
KEEPALIVE_S = 30


def open_channel(client):
    """SSH 연결에서 세션을 연다. 연결이 없으면 재시도 대상."""
    transport = client.get_transport()
    if transport is None or not transport.is_active():
        raise BatchRetryable("PC SSH 연결이 열려 있지 않음(인프라, 재시도 대상)")
    transport.set_keepalive(KEEPALIVE_S)
    return transport.open_session()


def execute_channel(channel, job: str, day: str) -> None:
    """SSH 출력·종료 처리를 Airflow 없이 시험한다. 어떤 실패에도 채널을 닫는다."""
    try:
        channel.set_combine_stderr(True)
        channel.exec_command("upbit-batch")
        channel.sendall(runner_script(job, day).encode())
        channel.shutdown_write()
        with channel.makefile("rb") as output:  # 바이트로 읽고 아래에서 풂(T-041)
            for line in output:
                text = line.decode("utf-8", errors="replace") if isinstance(line, bytes) else line
                print(text.rstrip(), flush=True)
        code = channel.recv_exit_status()
    finally:
        channel.close()
    if code == 1:
        raise BatchFailed(f"PC 배치 실패: {job}, 종료 코드 {code}")
    if code != 0:
        raise BatchRetryable(f"PC 배치 실패: {job}, 종료 코드 {code}(인프라, 재시도 대상)")


# PC/CI에는 Airflow를 설치하지 않는다. 순수 함수 시험은 항상 실행한다.
try:
    from datetime import timedelta

    from airflow.exceptions import AirflowFailException
    from airflow.providers.ssh.hooks.ssh import SSHHook
    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.sdk import DAG, BaseHook
    from airflow.timetables.interval import CronDataIntervalTimetable
except ImportError:
    dag = None
else:
    import pendulum

    def notify_failure(context):
        hook = discord_webhook(get_connection=BaseHook.get_connection)
        req = failure_request(hook, failure_message(context))
        # 웹훅 URL·응답 본문은 로그에 내보내지 않는다.
        try:
            with urllib.request.urlopen(req, timeout=10):
                pass
        except OSError:
            raise RuntimeError("Discord 일반 채널 실패 통지 전송 실패") from None

    def execute_step(job, **context):
        day = target_date(context["data_interval_end"])
        hook = SSHHook(ssh_conn_id="upbit_batch", cmd_timeout=None)
        # 서버 강제 진입점이 JSON만 파싱한다. 셸/경로를 원격 요청에 넣지 않는다.
        with hook.get_conn() as client:
            channel = open_channel(client)
            try:
                execute_channel(channel, job, day)
            except BatchFailed as e:  # 데이터 FAIL은 재시도하지 않고 바로 실패
                raise AirflowFailException(str(e)) from e

    with DAG(
        dag_id="upbit_daily_checks",
        schedule=CronDataIntervalTimetable(SCHEDULE, timezone="Asia/Seoul"),
        start_date=pendulum.datetime(*FIRST_INTERVAL_START.timetuple()[:5], tz="Asia/Seoul"),
        catchup=True,
        max_active_runs=1,
        max_active_tasks=1,
        is_paused_upon_creation=True,
        # 인프라 실패(감시·잠금·연결)만 10분 뒤 두 번까지 다시. 걸리면 4시간에 끊음(14 T-026)
        default_args={
            "retries": 2,
            "retry_delay": timedelta(minutes=10),
            "execution_timeout": timedelta(hours=4),
            "on_failure_callback": notify_failure,
        },
        tags=["daily"],
    ) as dag:
        tasks = {}
        for job, upstream, _ in daily_plan(datetime(2026, 12, 3, 10, 30, tzinfo=KST)):
            tasks[job] = PythonOperator(
                task_id=job,
                python_callable=execute_step,
                op_kwargs={"job": job},
                trigger_rule=trigger_rule(job),
                priority_weight=priority(job),
                weight_rule="absolute",
            )
            for prev in upstream:
                tasks[prev] >> tasks[job]
        # 실패 알림은 실패한 작업이 이미 보냈으므로 판정은 알림 없이 실행 상태만 실패로 만든다
        verdict = EmptyOperator(
            task_id=VERDICT, trigger_rule="all_success", on_failure_callback=None
        )
        for job in JOBS:
            tasks[job] >> verdict
