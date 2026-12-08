"""재부팅 뒤 Docker가 시작할 때 마운트 실패로 꺼진 채 남은 컨테이너만 골라 다시 켠다(14 T-029).

WSL 안 docker로 만든 컨테이너는 설정 파일을 WSL(Ubuntu) 경로로 붙인다. 재부팅 직후에는 Docker가
Ubuntu보다 먼저 켜져 그 경로를 못 찾고 "error mounting"으로 시작에 실패하며, 다시 시도하지 않는다.
로그인 때 작업 스케줄러가 이 스크립트를 WSL에서 돌리면(그 사이 Ubuntu가 켜짐) 그런 것만 다시 켠다.
사람이 일부러 멈춘 컨테이너(오류 없이 꺼짐)와 한 번만 도는 컨테이너(재시작 정책 no)는
건드리지 않는다.
  python3 tools/boot_start.py [--wait 300]
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time

DOCKER = "/usr/bin/docker"


def to_start(containers: list[dict]) -> list[str]:
    """docker inspect 결과 중 다시 켤 이름.

    꺼져 있고, 재시작 정책이 unless-stopped·always이고, 시작 오류가 남은 것만 고른다.
    """
    out = []
    for c in containers:
        st, pol = c.get("State", {}), c.get("HostConfig", {}).get("RestartPolicy", {}).get("Name")
        if st.get("Status") == "exited" and pol in ("unless-stopped", "always") and st.get("Error"):
            out.append(c["Name"].lstrip("/"))
    return sorted(out)


def run(*args: str) -> str:
    return subprocess.run(
        [DOCKER, *args], capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=60
    ).stdout


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--wait", type=int, default=300, help="Docker가 켜지길 기다릴 최대 초")
    a = ap.parse_args()
    end = time.time() + a.wait
    while time.time() < end:
        try:
            if (
                subprocess.run(
                    [DOCKER, "info"], capture_output=True, stdin=subprocess.DEVNULL, timeout=30
                ).returncode
                == 0
            ):
                break
        except subprocess.TimeoutExpired:
            pass
        time.sleep(5)
    else:
        print("Docker가 켜지지 않음", flush=True)
        return 1
    time.sleep(20)  # Docker가 자기 재시작 정책으로 켤 것은 먼저 켜게 둔다
    ids = run("ps", "-aq", "--filter", "status=exited").split()
    names = to_start(json.loads(run("inspect", *ids))) if ids else []
    for n in names:
        print("다시 켬", n, run("start", n).strip(), flush=True)
    print("끝, 다시 켠 것", len(names), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
