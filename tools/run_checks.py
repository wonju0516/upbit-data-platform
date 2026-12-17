"""운영 PC에서 Spark 검사와 건수 대사 저장 배치를 메모리 감시·작업 표시와 함께 돌린다.

WSL 저장소 폴더에서 실행한다. 표준 라이브러리만 쓴다.

    python3 tools/run_checks.py --date 2026-12-01 silver gold contract
    python3 tools/run_checks.py --date 2026-12-02 --partial bronze gold

2026-12-02에 Mac에서 ssh 문자열로 돌리던 일회용 스크립트가 cmd를 거친 따옴표 때문에
폴더 만들기·작업 표시가 실행되지 않아 메모리 감시가 바로 꺼지고, 다시 켠 감시도 세션이
끝나며 꺼졌다(09 M55). 그래서
- 명령은 셸 문자열이 아니라 인자 목록으로 docker.exe에 넘긴다
- 기록 폴더를 먼저 만들고, 감시(tools/mem_guard.py)는 이 프로그램의 자식으로 띄운다
- 검사 하나를 돌리는 동안 감시가 죽으면 검사 컨테이너를 멈추고 실패로 끝낸다
  (출력이 없어도 1초마다 봄)
- 작업 표시(tools/work_mark.py)는 무슨 일이 있어도 끈다
0 = 통과, 1 = 검사 FAIL/오류, 2 = 시작 전 메모리 기준, 3 = 감시 종료, 4 = 잠금 사용 중.
기본은 검사 실패 후 계속하며 --stop-on-fail만 다음 검사를 생략한다.
결과 JSON의 code는 종료 코드와 같다(중간에 오류가 나면 1).
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import re
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mem_guard  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipelines"))
import checked_days as cd  # noqa: E402
import work_mark  # noqa: E402

NATIVE_DOCKER = (
    "/usr/bin/docker"  # Docker Desktop WSL 연동을 켜면 생김(Windows-WSL 연결을 안 거침, T-026)
)
DOCKER = NATIVE_DOCKER if Path(NATIVE_DOCKER).exists() else "docker.exe"
NAME = "upbit-dc"
LAKE = "hdfs://upbit/lake"
SPARK = [
    "--master=local[2]",
    "--driver-memory=1g",
    "--conf=spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
    "--conf=spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "--conf=spark.sql.session.timeZone=Asia/Seoul",
]
OK, FAILED, LIMIT, GUARD_DIED, BUSY, INFRA = 0, 1, 2, 3, 4, 5
# docker run 자체가 못 돈 것(125: 이름 충돌·데몬 연결 실패), 신호로 죽은 것(<0)은 인프라 실패로 본다
INFRA_RC = (125,)
DAILY_RETAIN_HOURS = 24  # 스트림 MERGE·배치가 읽는 버전보다 충분히 김. 장기 보관은 S3 백업(예정)
# 도는 Gold 스트림과 같은 표에 MERGE해 지면 다시 해도 같은 결과(실패한 시도는 커밋 안 됨).
# 12-06 실측: 12-05 다시 만들기 첫 시도가 ConcurrentAppendException, 두 번째 성공(T-018)
RETRIES = {"gold_recompute": 3}
# ai_ready --checked(day_checked=true, 11 A-010)는 그날 이 검사들이 마지막으로 돈 결과가
# 통과일 때만.
# DAG 순서만 믿으면 Airflow `tasks test`·손 실행에서 검사 없이 true가 붙는다(12-15 검토, 14 T-044)
CHECKED_BY = cd.CHECKED_BY
PROBES = Path("data/probes")
RETRY_WAIT = 20
# Windows-WSL 연결(T-011)이 끊기면 docker.exe 호출이 끝없이 기다린다(14 T-026).
STOP_TIMEOUT = 60  # docker stop 호출 상한(초). 넘으면 docker 클라이언트를 죽인다
WAIT_TIMEOUT = 120  # 멈춘 뒤 클라이언트가 끝나기를 기다리는 상한(초)
IDLE_TIMEOUT = 900  # 이만큼 출력이 없으면 걸린 것으로 보고 멈춘다(Spark는 평소 몇 초마다 찍음)


def lost_to_stream(lines: list[str]) -> bool:
    return any("ConcurrentAppendException" in x or "DELTA_CONCURRENT" in x for x in lines)


def remove_orphan(run=None) -> None:
    """앞 실행이 연결 끊김으로 못 지운 배치 컨테이너를 지운다(12-08 이름 충돌 125, T-026).

    공용 잠금 안에서만 부르므로 같은 이름의 컨테이너는 이 실행의 것이 아니다. 실패해도 넘어간다.
    """
    run = run or subprocess.run  # 시험에서 바꾼 subprocess.run을 쓰게 늦게 고름
    try:
        run([DOCKER, "rm", "-f", NAME], stdin=subprocess.DEVNULL, capture_output=True, timeout=60)
    except (OSError, subprocess.SubprocessError):
        pass


def run_with_retry(job: str, cmd: list[str], log, guard, run=None, sleep=time.sleep):
    """(rc, 줄, 감시 생존, 시도 수). 스트림에 진 gold_recompute만 다시 한다."""
    run = run or run_job
    most = RETRIES.get(job, 1)
    for tries in range(1, most + 1):
        rc, lines, alive = run(cmd, log, guard)
        if rc == 0 or not alive or not lost_to_stream(lines) or tries == most:
            return rc, lines, alive, tries
        print(f"### {job} 스트림과 충돌, {RETRY_WAIT}초 뒤 다시 ({tries})", flush=True)
        sleep(RETRY_WAIT)
    raise AssertionError("도달하지 않음")


LOCK = Path(__file__).resolve().parents[1] / "data/ops/run_checks.lock"


class BatchBusy(Exception):
    pass


@contextmanager
def batch_lock(path=None):
    """같은 PC의 모든 실행이 공유한다. 파일을 지우지 않아 inode 경쟁을 막는다."""
    path = LOCK if path is None else Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as e:
            raise BatchBusy("다른 배치 실행 중") from e
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def peak_commit(path: Path, initial: int, start_at: int = 0):
    """이번 감시 파일의 정상 표본과 시작값만 사용한다. 조회 실패는 0으로 바꾸지 않는다."""
    values = [initial]
    if path.exists():
        with path.open("rb") as stream:
            stream.seek(start_at)
            lines = stream.read().decode("utf-8").splitlines()
        for line in lines:
            fields = line.split("\t")
            if len(fields) >= 2:
                try:
                    values.append(mem_guard.parse_commit_pct(fields[1]))
                except ValueError:
                    pass
    return max(values)


def finished_before(day: str, now: datetime) -> date:
    """compact의 기존 UTC 1시간 유예를 미래/부분 날짜 요청에도 적용한다."""
    before = date.fromisoformat(day) + timedelta(days=1)
    if before > (now.astimezone(timezone.utc) - timedelta(hours=1)).date():
        raise ValueError("UTC 날짜 종료 뒤 1시간이 지나지 않았습니다")
    return before


job_ok, not_passed, GOLD_WRITERS = cd.job_ok, cd.not_passed, cd.GOLD_WRITERS


def job_args(job: str, a) -> list[str]:
    """검사 이름 → 파이프라인 파일과 인자."""
    if (
        job == "vacuum_daily"
    ):  # 일일 배치 마지막: 모든 표의 24시간 지난 옛 파일 삭제(사용자 확정 12-06)
        return [
            "/app/pipelines/compact.py", f"--lake={LAKE}", "--contracts=/contracts",
            "--action=vacuum", f"--retain-hours={DAILY_RETAIN_HOURS}", "--tables=all",
        ]  # fmt: skip
    if job == "retention":  # 손으로만, 저장 앱을 멈춘 뒤(메타데이터 커밋이 스트림과 충돌, T-019)
        return [
            "/app/pipelines/compact.py", f"--lake={LAKE}", "--contracts=/contracts",
            "--action=retention", f"--retain-hours={DAILY_RETAIN_HOURS}", "--tables=all",
        ]  # fmt: skip
    if (
        job == "gold_dv"
    ):  # 손으로만, 저장 앱을 멈춘 뒤(메타데이터 커밋이 스트림과 충돌, T-019·T-023)
        return [
            "/app/pipelines/compact.py", f"--lake={LAKE}", "--contracts=/contracts", "--action=dv",
        ]  # fmt: skip
    if job == "ml-build":  # 손으로만: dev Gold로 학습셋(Delta + 노트북에 보낼 Parquet), 05 3절
        start = getattr(a, "start", "") or a.date
        fv = getattr(a, "feature_version", "") or "v1"
        extra = [f"--markets={a.markets}"] if getattr(a, "markets", 0) else []
        if getattr(a, "select_until", ""):
            extra.append(f"--select-until={a.select_until}")
        return [
            "/app/ml/build_dataset.py", f"--lake={LAKE}", f"--from={start}", f"--to={a.date}",
            f"--feature-version={fv}", *extra,
        ]  # fmt: skip
    if job == "ml-spark-gbt":  # 손으로만: 같은 학습셋으로 Spark MLlib 비교(--since에 학습셋 버전)
        return ["/app/ml/spark_gbt.py", f"--data=/ml-out/{a.since}"]
    if job == "compact_gold":  # 일일 배치: gold_recompute 뒤 Gold 사실 표의 그날만 합침(T-023)
        return [
            "/app/pipelines/compact.py", f"--lake={LAKE}", "--contracts=/contracts",
            f"--before={date.fromisoformat(a.date) + timedelta(days=1)}", f"--from={a.date}",
            "--verify", "--gold",
        ]  # fmt: skip
    if job in ("compact", "recompress", "vacuum"):
        before = date.fromisoformat(a.date) + timedelta(days=1)
        out = ["/app/pipelines/compact.py", f"--lake={LAKE}", "--contracts=/contracts"]
        tables = [f"--tables={a.tables}"] if getattr(a, "tables", "") else []
        if job == "compact":  # 일일 배치는 그날 하루만 (T-017: 전체 날짜를 다시 씀)
            return out + [f"--before={before}", f"--from={a.date}", "--verify", *tables]
        if job == "recompress":  # 손으로만: 그 날까지의 zstd 아닌 파일을 zstd로
            return out + [f"--before={before}", "--action=recompress", "--verify", *tables]
        if getattr(a, "retain_hours", None) is None or not tables:
            raise ValueError("vacuum은 --tables와 --retain-hours가 필요합니다")
        return out + ["--action=vacuum", f"--retain-hours={a.retain_hours}", *tables]
    if job == "gold_recompute":
        # 손으로만: 스트림이 지나간 분에 늦게 들어온 Silver 행(재개 뒤 REST 보충 등)을
        # 그날 하루 단위로 다시 만든다(12-06 실측: 12-04 UTC 22~23시 캔들 빠짐)
        tables = getattr(a, "tables", "") or "fact_candle_1m"
        return [
            "/app/pipelines/gold_stream.py", f"--lake={LAKE}", "--contracts=/contracts",
            f"--from={a.date}", f"--to={a.date}", f"--tables={tables}",
        ]  # fmt: skip
    if job == "ai_ready":  # Gold → ai_ready feat_market_1m 그날(11 A-010, 사전 12)
        checked = ["--checked"] if getattr(a, "checked", False) else []
        return ["/app/pipelines/ai_ready.py", f"--lake={LAKE}", f"--date={a.date}", *checked]
    if job == "recon_candles":
        return [
            "/app/pipelines/recon_candles.py",
            f"--lake={LAKE}",
            f"--date={a.date}",
            "--out=/recon",
        ]
    if job == "recon":
        return [
            "/app/pipelines/recon_row_count.py",
            f"--lake={LAKE}",
            "--contracts=/contracts",
            f"--date={a.date}",
        ]
    if job == "recon-cases":
        return ["/tests/scenarios/recon_row_count_cases.py", "--contracts=/contracts"]
    if job in ("silver-cases", "silver-replay"):
        # Silver 시나리오 시험(합성 자료, 임시 Delta). 손으로 띄우면 Delta 설정이 빠짐(13 C-058)
        f = "silver_bad_cases.py" if job == "silver-cases" else "silver_replay.py"
        return [f"/tests/scenarios/{f}", "--pipelines=/app/pipelines", "--contracts=/contracts"]
    if job == "gold-dv-cases":
        # 운영 Gold는 읽기만, 쓰기는 시험 경로(hdfs /tmp)에만 하고 끝나면 지움(14 T-023)
        args = ["/tests/scenarios/gold_dv_cases.py", f"--lake={LAKE}", f"--date={a.date}"]
        tables = getattr(a, "tables", "")
        return args + ([f"--table={tables}"] if tables else [])
    if job == "gold-conflict-cases":
        # 다시 계산이 다른 날 칸의 실시간 MERGE와 부딪히는지(14 T-039). 운영 Gold는 속성만 읽음
        return ["/tests/scenarios/gold_conflict_cases.py", f"--lake={LAKE}"]
    if job == "gold-idem-cases":
        # 다시 계산·합치기를 두 번 돌려도 같은지(notes/09 5절 4번). 운영 Gold·Silver는 읽기만
        return ["/tests/scenarios/gold_idempotency_cases.py", f"--lake={LAKE}", f"--date={a.date}"]
    if job == "gold-wap-cases":
        # 다시 계산 WAP: 망가진 결과가 표에 안 들어가는지(notes/09 5절 5번). 운영은 읽기만
        return ["/tests/scenarios/gold_wap_cases.py", f"--lake={LAKE}", f"--date={a.date}"]
    if job == "ai-ready-cases":
        # ai_ready 쓰기 전 검사: 걸리면 표에 안 쓰는지(14 T-051). 운영은 읽기만
        return ["/tests/scenarios/ai_ready_cases.py", f"--lake={LAKE}", f"--date={a.date}"]
    if job == "rest-backfill-check":
        # 운영 Silver는 읽기만, REST 보충분을 공식 체결과 비교(14 T-024)
        until = getattr(a, "until", "")
        return [
            "/tests/scenarios/rest_backfill_check.py",
            f"--lake={LAKE}",
            f"--since={a.since}",
        ] + ([f"--until={until}"] if until else [])
    if job == "bronze":
        return ["/app/pipelines/bronze_check.py", f"--lake={LAKE}"]
    if job == "silver":
        return [
            "/app/pipelines/silver_check.py",
            f"--lake={LAKE}",
            "--contracts=/contracts",
            f"--date={a.date}",
        ]
    if job == "contract":
        return [
            "/app/pipelines/contract_check.py",
            f"--lake={LAKE}",
            "--contracts=/contracts",
            f"--date={a.date}",
        ]
    if job == "gold":
        out = [
            "/app/pipelines/gold_check.py",
            f"--lake={LAKE}",
            "--contracts=/contracts",
            f"--from={a.date}",
            f"--to={a.date}",
        ]
        return out + (["--partial"] if a.partial else [])
    raise ValueError(f"모르는 검사: {job}")


def docker_cmd(win_root: str, job: list[str], docker: str | None = None) -> list[str]:
    """win_root가 /로 시작하면 WSL 안 docker용 경로, 아니면 docker.exe용 Windows 경로로 묶는다."""
    sep = "/" if win_root.startswith("/") else "\\"

    def host(sub: str) -> str:
        return win_root + sep + sub.replace("/", sep)

    def vol(sub: str, dst: str) -> str:
        return f"{host(sub)}:{dst}:ro"

    # 저장 배치·그 시험은 기존 HDFS 쓰기 사용자로, 읽기 전용 검사는 기존 root로.
    writers = ("recon_row_count", "compact", "gold_stream", "/ml/", "ai_ready")
    user = "spark" if job and any(x in job[0] for x in writers) else "0"
    # ai_ready도 마켓별 파이썬 계산이라 compact 예산을 쓴다
    compact = bool(job and job[0].endswith(("/compact.py", "/ai_ready.py", "/ai_ready_cases.py")))
    # M31에서 확인한 compact 실행 예산을 재사용한다. 기존 검사 예산은 그대로.
    memory = "2560m" if compact else "2g"
    spark = ["--driver-memory=1536m" if compact and x == "--driver-memory=1g" else x for x in SPARK]
    if "--action=recompress" in job:  # snappy 560MB 파일 둘을 함께 읽으면 힙 부족(12-06 실측)
        spark = ["--master=local[1]" if x == "--master=local[2]" else x for x in spark]
    return [
        docker or DOCKER, "run", "--rm", "--name", NAME, "--network", "docker_default",
        "--memory", memory,
        "-e", "HADOOP_CONF_DIR=/opt/hadoop-conf", "-e", "MALLOC_ARENA_MAX=2", "-u", user,
        "-v", vol("docker/hadoop", "/opt/hadoop-conf"), "-v", vol("pipelines", "/app/pipelines"),
        "-v", vol("contracts", "/contracts"), "-v", vol("tests", "/tests"),
        "-v", vol("features", "/app/features"), "-v", vol("ml", "/app/ml"),
        "-v", vol("data/probes", "/app/data/probes"),
        "-v", f"{host('data/recon')}:/recon:rw",
        "-v", f"{host('data/ml')}:/ml-out:rw",
        "--entrypoint", "/opt/spark/bin/spark-submit", "upbit-spark:local", *spark, *job,
    ]  # fmt: skip


def summarize(lines: list[str]) -> dict:
    count = {k: sum(1 for x in lines if re.match(rf"^{k}\b", x)) for k in ("PASS", "FAIL", "SKIP")}
    count["errors"] = sum(1 for x in lines if re.search(r"Traceback|Exception in thread", x))
    # 다시 계산(WAP)이 운영 표를 실제로 바꿨는지.
    # 안 바꿨으면 그 뒤에도 앞 검사 통과가 유효(checked_days)
    gold = [x for x in lines if x.startswith("GOLD ") and '"wap"' in x]
    if gold:
        count["changed"] = any('"wap": "publish"' in x for x in gold)
    return count


def run_job(
    cmd: list[str], log, guard: subprocess.Popen, every: float = 1.0, idle: float = IDLE_TIMEOUT
) -> tuple[int, list[str], bool]:
    """검사 하나. (rc, 출력 줄, 감시가 살아 있었는지).

    감시는 출력과 따로 every초마다 본다. Spark가 몇 분 동안 아무것도 찍지 않아도
    감시가 죽으면 곧바로 검사 컨테이너를 멈춘다(2026-12-03 Codex 리뷰 지적).
    """
    lines: list[str] = []
    stopped = threading.Event()
    lock = threading.Lock()
    last = [time.monotonic()]

    def stop() -> None:  # 출력 쪽과 감시 쪽이 겹쳐도 한 번만 멈춘다
        with lock:
            if stopped.is_set():
                return
            stopped.set()
        try:
            subprocess.run(
                [DOCKER, "stop", "-t", "10", NAME], stdin=subprocess.DEVNULL, timeout=STOP_TIMEOUT
            )
        except subprocess.TimeoutExpired:  # 연결이 끊겨 stop도 걸림: 클라이언트라도 끝낸다
            print(f"docker stop이 {STOP_TIMEOUT}초 안에 안 끝남, 클라이언트를 끝냄", flush=True)
            p.kill()

    p = subprocess.Popen(
        cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )

    def watch() -> None:
        while p.poll() is None and not stopped.is_set():
            if guard.poll() is not None:  # 감시가 죽었으면 감시 없이 돌리지 않는다
                stop()
                return
            if time.monotonic() - last[0] > idle:
                print(f"{idle:.0f}초 동안 출력 없음, 걸린 것으로 보고 멈춤", flush=True)
                stop()
                return
            time.sleep(every)

    t = threading.Thread(target=watch, daemon=True)
    t.start()
    try:
        for line in p.stdout:
            last[0] = time.monotonic()
            log.write(line)
            lines.append(line.rstrip("\n"))
            if re.match(r"^(PASS|FAIL|SKIP|범위|[A-Z][a-z]+ 검사)", line):
                print(line.rstrip("\n")[:240], flush=True)
            if guard.poll() is not None:
                stop()
                break
        if stopped.is_set():
            try:
                rc = p.wait(timeout=WAIT_TIMEOUT)
            except subprocess.TimeoutExpired:
                p.kill()
                rc = p.wait()
        else:
            rc = p.wait()
    except BaseException:
        # 출력 읽기·기록 실패/취소 때도 소유한 배치를 정리한 뒤 공용 잠금을 해제한다.
        stop()
        p.wait()
        raise
    finally:
        t.join(timeout=every + 1)
    return rc, lines, not stopped.is_set() and guard.poll() is None


def main_locked(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument(
        "jobs",
        nargs="+",
        choices=[
            "bronze",
            "silver",
            "gold",
            "contract",
            "recon",
            "recon-cases",
            "silver-cases",
            "silver-replay",
            "gold-dv-cases",
            "gold-conflict-cases",
            "gold-idem-cases",
            "gold-wap-cases",
            "ai-ready-cases",
            "rest-backfill-check",
            "compact",
            "recon_candles",
            "recompress",
            "vacuum",
            "vacuum_daily",
            "compact_gold",
            "gold_dv",
            "ml-build",
            "ml-spark-gbt",
            "gold_recompute",
            "retention",
            "ai_ready",
        ],
    )
    ap.add_argument(
        "--date",
        required=True,
        help=(
            "대상 날짜. Silver·contract는 KST 수신일, Gold는 UTC 이벤트일. recon은 단계별 범위 사용"
        ),
    )
    ap.add_argument("--partial", action="store_true", help="gold: 아직 만드는 날")
    ap.add_argument(
        "--checked", action="store_true", help="ai_ready: 그날 대사·contract 통과(day_checked)"
    )
    ap.add_argument("--start", default="", help="ml-v1: 학습 기간 첫 날")
    ap.add_argument(
        "--feature-version", default="v1", choices=("v1", "v2"), help="ml-build: 피처 버전"
    )
    ap.add_argument("--markets", type=int, default=0, help="ml-build: 후보 마켓 수(0이면 기본 15)")
    ap.add_argument("--select-until", default="", help="ml-build: 후보 마켓 고르기 끝 날짜(UTC)")
    ap.add_argument("--since", default="", help="rest-backfill-check: 이 UTC 시각 뒤 보충만(ISO)")
    ap.add_argument("--until", default="", help="rest-backfill-check: 이 UTC 시각 전 공백만(ISO)")
    ap.add_argument(
        "--out", default="", help="기록 파일 이름 앞부분 (기본 data/probes/checks_<날짜>_<시각>)"
    )
    ap.add_argument("--stop-on-fail", action="store_true", help="첫 실패 뒤 다음 검사를 생략")
    ap.add_argument("--tables", default="", help="compact·recompress·vacuum: 쉼표로 나눈 표 이름")
    ap.add_argument("--retain-hours", type=int, help="vacuum: 남길 시간 (스트림을 멈춘 뒤에만 0)")
    a = ap.parse_args(argv)
    if a.out.endswith(".json"):
        # 앞부분만 받는다: x.json을 주면 x.json.json이 생겨 결과를 못 찾았다(12-16, 13 C-084)
        ap.error("--out은 이름 앞부분만(.json은 붙이지 않음, 결과는 <앞부분>.json)")
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipelines"))
    from check_scope import finished_day, today_kst

    try:
        # gold_recompute도: 끝나지 않은 날을 다시 계산하면 스트림이 막 쓴 분을 지울 수 있다
        # (14 T-044)
        if any(
            job in ("compact", "compact_gold", "recon_candles", "recompress", "gold_recompute")
            for job in a.jobs
        ):
            finished_day(a.date, today_kst())
            finished_before(a.date, datetime.now(timezone.utc))
        if "vacuum" in a.jobs:
            job_args("vacuum", a)
        if a.checked:
            # ai_ready는 맨 끝에만. 같은 실행의 앞 검사는 돌린 뒤 결과 파일로 다시 본다
            # (아래 실행 고리·컨테이너 안)
            if a.jobs[-1] != "ai_ready" or "ai_ready" in a.jobs[:-1]:
                raise ValueError("--checked는 ai_ready를 맨 끝에 둘 때만 씀")
            bad = [j for j in not_passed(a.date) if j not in a.jobs]
            if bad:
                raise ValueError(
                    f"{a.date} {', '.join(bad)} 통과 기록이 없어 day_checked=true를 못 붙임"
                )
    except ValueError as e:
        print("범위 오류:", e, file=sys.stderr)
        return FAILED
    try:
        commit, avail = mem_guard.read_now()
    except (OSError, ValueError, subprocess.SubprocessError) as e:
        print("메모리를 읽지 못해 시작하지 않음:", e, file=sys.stderr)
        return LIMIT
    if mem_guard.judge((commit, avail), 0, 90, 2048) != mem_guard.OK:
        print(f"메모리 기준이라 시작하지 않음: 커밋 {commit}%, WSL 여유 {avail}MB", file=sys.stderr)
        return LIMIT
    out = Path(a.out or f"data/probes/checks_{a.date}_{time.strftime('%H%M%S')}")
    out.parent.mkdir(parents=True, exist_ok=True)
    Path("data/recon").mkdir(parents=True, exist_ok=True)
    guard_path = Path(f"{out}.guard.tsv")
    # 과거 기록을 지우지 않고 이번 실행에서 추가한 표본만 최대값에 반영한다.
    guard_start = guard_path.stat().st_size if guard_path.exists() else 0
    win_root = (
        str(Path.cwd())
        if DOCKER == NATIVE_DOCKER
        else subprocess.run(
            ["wslpath", "-w", str(Path.cwd())], capture_output=True, text=True, check=True
        ).stdout.strip()
    )
    work_mark.start(work_mark.DEFAULT, f"실행기: 검사 {' '.join(a.jobs)} ({a.date})")
    guard = None
    # airflow: 전용 SSH 진입점(tools/ssh_batch.py)이 부른 일일 배치. 그 밖은 manual(06 3절)
    source = "airflow" if os.environ.get("UPBIT_BATCH_SOURCE") == "airflow" else "manual"
    result = {"date": a.date, "jobs": {}, "start": time.strftime("%F %T"), "source": source}
    code = OK
    try:
        guard = subprocess.Popen(
            [sys.executable, "tools/mem_guard.py", "--stop", NAME, "--out", str(guard_path)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(2)
        if guard.poll() is not None:
            print("감시가 시작하자마자 꺼짐", file=sys.stderr)
            code = GUARD_DIED  # JSON에도 같은 값을 남긴다(Codex 리뷰 지적)
            return code
        with open(f"{out}.log", "a", encoding="utf-8") as log:
            for job in a.jobs:
                if job == "ai_ready" and a.checked and not_passed(a.date):
                    print(f"FAIL ai_ready: {a.date} 검사 통과 기록 없음 {not_passed(a.date)}")
                    result["jobs"][job] = {"rc": 1, "FAIL": 1, "errors": 0}
                    code = FAILED
                    break
                log.write(f"### {job} {time.strftime('%T')}\n")
                print(f"### {job} 시작 {time.strftime('%T')}", flush=True)
                t0 = time.time()
                remove_orphan()
                cmd = docker_cmd(win_root, job_args(job, a))
                rc, lines, alive, tries = run_with_retry(job, cmd, log, guard)
                r = {
                    **summarize(lines),
                    "rc": rc,
                    "secs": round(time.time() - t0),
                    "guard_alive": alive,
                    "tries": tries,
                }
                result["jobs"][job] = r
                print(f"### {job} rc={rc} {r}", flush=True)
                # 실패 판정을 먼저 하고 쓴다: 전에는 code를 갱신하기 전에 써서, 같은 실행의 뒤 작업
                # (ai_ready --checked)이 실패한 앞 검사를 통과(code 0)로 읽을 수 있었다(14 T-049)
                stop = False
                if not alive:
                    code, stop = GUARD_DIED, True
                elif rc in INFRA_RC or rc < 0:
                    code, stop = INFRA, True
                elif rc != 0 or r["FAIL"] or r["errors"]:
                    code, stop = FAILED, a.stop_on_fail
                # 작업마다 결과를 남긴다: 같은 실행의 뒤 작업(ai_ready --checked)이 앞 검사를 본다
                Path(f"{out}.json").write_text(
                    json.dumps({**result, "code": code}, ensure_ascii=False, indent=1),
                    encoding="utf-8",
                )
                if stop:
                    break
    except BaseException:  # 도중에 터지면 결과 파일에 0(통과)이 남지 않게 한다
        if code == OK:
            code = FAILED
        raise
    finally:
        try:
            if guard is not None:
                guard.terminate()
                guard.wait()
        finally:
            work_mark.stop(work_mark.DEFAULT)
        result["max_commit_pct"] = peak_commit(guard_path, commit, guard_start)
        result["end"] = time.strftime("%F %T")
        result["code"] = code
        Path(f"{out}.json").write_text(
            json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8"
        )
    print("결과:", f"{out}.json", "code", code)
    return code


def main(argv: list[str] | None = None) -> int:
    try:
        with batch_lock():
            return main_locked(argv)
    except BatchBusy:
        print("다른 배치가 실행 중이므로 시작하지 않음", file=sys.stderr)
        return BUSY


if __name__ == "__main__":
    sys.exit(main())
