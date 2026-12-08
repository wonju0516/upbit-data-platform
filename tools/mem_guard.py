"""부하 시험용 메모리 감시. 값을 못 읽으면 "괜찮다"로 보지 않고 멈춘다. 표준 라이브러리만 쓴다.

WSL 안에서 실행한다(ssh를 거친 따옴표 문제로 값이 비었던 일이 있음, docs/06 부하 시험 감시).

    python3 tools/mem_guard.py --check
    python3 tools/mem_guard.py --stop upbit-loadgen --stop upbit-bronze-lt --out data/mem.tsv

--check는 한 번 읽고 끝낸다. 0 = 시작해도 됨, 2 = 멈춤 기준, 3 = 값을 못 읽음.
감시 중 멈춤 기준이거나 연속으로 못 읽으면 --stop 컨테이너를 멈추고 같은 번호로 끝난다.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

POWERSHELL = "/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe"
DOCKER = "/usr/bin/docker" if Path("/usr/bin/docker").exists() else "docker.exe"  # T-026
COMMIT_QUERY = "(Get-CimInstance Win32_PerfFormattedData_PerfOS_Memory).PercentCommittedBytesInUse"
# tools/win_mem_sampler.ps1이 5초마다 쓰는 파일. 30초 안의 값이면 powershell.exe를 안 부름
SAMPLE_FILE = Path(__file__).resolve().parents[1] / "data/ops/win_mem.txt"
SAMPLE_MAX_AGE = 30
OK, LIMIT, UNREADABLE = 0, 2, 3


def parse_available_mb(meminfo: str) -> int:
    for line in meminfo.splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) // 1024
    raise ValueError("MemAvailable 줄이 없음")


def parse_commit_pct(text: str) -> int:
    pct = int(text.strip())
    if not 0 < pct <= 100:
        raise ValueError(f"커밋 값이 범위 밖: {pct}")
    return pct


def parse_sample(text: str, now: float, max_age: float = SAMPLE_MAX_AGE) -> int | None:
    """샘플 파일 한 줄 "유닉스초 퍼센트" → 퍼센트. 낡았거나 깨졌으면 None(그때는 직접 읽음)."""
    try:
        t, pct = text.split()
        age = now - float(t)
        return parse_commit_pct(pct) if -5 <= age <= max_age else None
    except ValueError:
        return None


def read_now() -> tuple[int, int]:
    """(커밋 %, WSL 여유 MB). 못 읽으면 예외."""
    with open("/proc/meminfo", encoding="ascii") as f:
        avail = parse_available_mb(f.read())
    try:
        pct = parse_sample(SAMPLE_FILE.read_text(encoding="ascii"), time.time())
    except OSError:
        pct = None
    if pct is not None:
        return pct, avail
    out = subprocess.run(
        [POWERSHELL, "-NoProfile", "-Command", COMMIT_QUERY],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    ).stdout
    return parse_commit_pct(out), avail


def judge(value: tuple[int, int] | None, misses: int, max_commit: int, min_avail: int) -> int:
    """value가 None이면 이번에 못 읽은 것. misses는 이번까지 연속으로 못 읽은 횟수."""
    if value is None:
        return UNREADABLE if misses >= 3 else OK
    commit, avail = value
    return LIMIT if commit >= max_commit or avail < min_avail else OK


def stop_containers(names: list[str]) -> bool:
    if not names:
        return True
    try:
        r = subprocess.run(
            [DOCKER, "stop", "-t", "10", *names], stdin=subprocess.DEVNULL, timeout=60
        )
    except subprocess.TimeoutExpired:  # 연결이 끊겨 걸려도 감시는 멈췄다고 알린다
        return False
    return r.returncode == 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="한 번 읽고 끝냄")
    ap.add_argument("--max-commit", type=int, default=90)
    ap.add_argument("--min-avail", type=int, default=2048)
    ap.add_argument("--interval", type=float, default=10)
    ap.add_argument("--stop", action="append", default=[], help="멈출 컨테이너 이름")
    ap.add_argument("--out", help="기록 파일")
    a = ap.parse_args()
    misses = 0
    while True:
        try:
            value, why = read_now(), ""
            misses = 0
        except (OSError, ValueError, subprocess.SubprocessError) as e:
            value, why = None, f"{type(e).__name__}: {e}"
            misses += 1
        state = judge(value, 3 if a.check and value is None else misses, a.max_commit, a.min_avail)
        c, m = value if value else ("못읽음", "못읽음")
        line = f"{time.strftime('%F %T')}\t{c}\t{m}\t{why}".rstrip()
        print(line, flush=True)
        if a.out:
            with open(a.out, "a", encoding="utf-8") as f:
                f.write(line + "\n")
        if state != OK and not a.check:
            print(f"멈춤: {'멈춤 기준' if state == LIMIT else '값을 못 읽음'}", flush=True)
            if not stop_containers(a.stop):
                print("컨테이너를 멈추지 못함. 직접 확인 필요", file=sys.stderr, flush=True)
        if state != OK or a.check:
            return state
        time.sleep(a.interval)


if __name__ == "__main__":
    sys.exit(main())
