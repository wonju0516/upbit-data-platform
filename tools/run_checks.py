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
0 = 모두 통과, 1 = 검사 FAIL 또는 실행 오류, 2 = 시작 전 메모리 기준, 3 = 감시가 죽음.
결과 JSON의 code는 종료 코드와 같다(중간에 오류가 나면 1).
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mem_guard  # noqa: E402
import work_mark  # noqa: E402

DOCKER = "docker.exe"
NAME = "upbit-dc"
LAKE = "hdfs://upbit/lake"
SPARK = [
    "--master=local[2]",
    "--driver-memory=1g",
    "--conf=spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
    "--conf=spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "--conf=spark.sql.session.timeZone=Asia/Seoul",
]
OK, FAILED, LIMIT, GUARD_DIED = 0, 1, 2, 3


def job_args(job: str, a) -> list[str]:
    """검사 이름 → 파이프라인 파일과 인자."""
    if job == "recon":
        return [
            "/app/pipelines/recon_row_count.py",
            f"--lake={LAKE}",
            "--contracts=/contracts",
            f"--date={a.date}",
        ]
    if job == "recon-cases":
        return ["/tests/scenarios/recon_row_count_cases.py", "--contracts=/contracts"]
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


def docker_cmd(win_root: str, job: list[str]) -> list[str]:
    def vol(sub: str, dst: str) -> str:
        return f"{win_root}\\{sub}:{dst}:ro"

    # 저장 배치·그 시험은 기존 HDFS 쓰기 사용자로, 읽기 전용 검사는 기존 root로.
    user = "spark" if job and "recon_row_count" in job[0] else "0"
    return [
        DOCKER, "run", "--rm", "--name", NAME, "--network", "docker_default", "--memory", "2g",
        "-e", "HADOOP_CONF_DIR=/opt/hadoop-conf", "-e", "MALLOC_ARENA_MAX=2", "-u", user,
        "-v", vol("docker\\hadoop", "/opt/hadoop-conf"), "-v", vol("pipelines", "/app/pipelines"),
        "-v", vol("contracts", "/contracts"), "-v", vol("tests", "/tests"),
        "--entrypoint", "/opt/spark/bin/spark-submit", "upbit-spark:local", *SPARK, *job,
    ]  # fmt: skip


def summarize(lines: list[str]) -> dict:
    count = {k: sum(1 for x in lines if re.match(rf"^{k}\b", x)) for k in ("PASS", "FAIL", "SKIP")}
    count["errors"] = sum(1 for x in lines if re.search(r"Traceback|Exception in thread", x))
    return count


def run_job(
    cmd: list[str], log, guard: subprocess.Popen, every: float = 1.0
) -> tuple[int, list[str], bool]:
    """검사 하나. (rc, 출력 줄, 감시가 살아 있었는지).

    감시는 출력과 따로 every초마다 본다. Spark가 몇 분 동안 아무것도 찍지 않아도
    감시가 죽으면 곧바로 검사 컨테이너를 멈춘다(2026-12-03 Codex 리뷰 지적).
    """
    lines: list[str] = []
    stopped = threading.Event()
    lock = threading.Lock()

    def stop() -> None:  # 출력 쪽과 감시 쪽이 겹쳐도 한 번만 멈춘다
        with lock:
            if stopped.is_set():
                return
            stopped.set()
        subprocess.run([DOCKER, "stop", "-t", "10", NAME], stdin=subprocess.DEVNULL)

    p = subprocess.Popen(
        cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )

    def watch() -> None:
        while p.poll() is None and not stopped.is_set():
            if guard.poll() is not None:  # 감시가 죽었으면 감시 없이 돌리지 않는다
                stop()
                return
            time.sleep(every)

    t = threading.Thread(target=watch, daemon=True)
    t.start()
    for line in p.stdout:
        log.write(line)
        lines.append(line.rstrip("\n"))
        if re.match(r"^(PASS|FAIL|SKIP|범위|[A-Z][a-z]+ 검사)", line):
            print(line.rstrip("\n")[:240], flush=True)
        if guard.poll() is not None:
            stop()
            break
    rc = p.wait()
    t.join(timeout=every + 1)
    return rc, lines, not stopped.is_set() and guard.poll() is None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument(
        "jobs", nargs="+", choices=["bronze", "silver", "gold", "contract", "recon", "recon-cases"]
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
        "--out", default="", help="기록 파일 이름 앞부분 (기본 data/probes/checks_<날짜>_<시각>)"
    )
    a = ap.parse_args(argv)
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
    win_root = subprocess.run(
        ["wslpath", "-w", str(Path.cwd())], capture_output=True, text=True, check=True
    ).stdout.strip()
    work_mark.start(work_mark.DEFAULT, f"Codex: 검사 {' '.join(a.jobs)} ({a.date})")
    guard = subprocess.Popen(
        [sys.executable, "tools/mem_guard.py", "--stop", NAME, "--out", f"{out}.guard.tsv"],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )  # fmt: skip
    result = {"date": a.date, "jobs": {}, "start": time.strftime("%F %T")}
    code = OK
    try:
        time.sleep(2)
        if guard.poll() is not None:
            print("감시가 시작하자마자 꺼짐", file=sys.stderr)
            code = GUARD_DIED  # JSON에도 같은 값을 남긴다(Codex 리뷰 지적)
            return code
        with open(f"{out}.log", "a", encoding="utf-8") as log:
            for job in a.jobs:
                log.write(f"### {job} {time.strftime('%T')}\n")
                print(f"### {job} 시작 {time.strftime('%T')}", flush=True)
                t0 = time.time()
                rc, lines, alive = run_job(docker_cmd(win_root, job_args(job, a)), log, guard)
                r = {
                    **summarize(lines),
                    "rc": rc,
                    "secs": round(time.time() - t0),
                    "guard_alive": alive,
                }
                result["jobs"][job] = r
                print(f"### {job} rc={rc} {r}", flush=True)
                if not alive:
                    code = GUARD_DIED
                    break
                if rc != 0 or r["FAIL"] or r["errors"]:
                    code = FAILED
    except BaseException:  # 도중에 터지면 결과 파일에 0(통과)이 남지 않게 한다
        if code == OK:
            code = FAILED
        raise
    finally:
        guard.terminate()
        work_mark.stop(work_mark.DEFAULT)
        result["end"] = time.strftime("%F %T")
        result["code"] = code
        Path(f"{out}.json").write_text(
            json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8"
        )
    print("결과:", f"{out}.json", "code", code)
    return code


if __name__ == "__main__":
    sys.exit(main())
