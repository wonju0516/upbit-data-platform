"""운영 PC에서 조사·시험을 돌리는 동안 "작업 중" 표시를 남긴다. 표준 라이브러리만 쓴다.

그 동안 울린 경보에 "그때 작업"이 붙어, 끊김·지연이 작업 때문인지 가릴 수 있다(09 경보 운영 규칙).
exporter가 data/ops/work.json을 읽어 upbit_work_info{work}로 내보낸다. WSL 저장소 폴더에서 실행한다.

    python3 tools/work_mark.py start "Claude: verify.sh"
    python3 tools/work_mark.py stop
    python3 tools/work_mark.py show

0 = 됨, 2 = 잘못 부름(설명이 비었음 등).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

DEFAULT = Path("data/ops/work.json")


def start(path: Path, what: str, now: float | None = None) -> None:
    what = what.strip()
    if not what:
        raise ValueError("무엇을 돌리는지 적어야 합니다")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"what": what, "since": now or time.time()}, ensure_ascii=False))
    os.replace(tmp, path)


def stop(path: Path) -> bool:
    """표시를 지운다. 지울 것이 있었으면 True."""
    try:
        path.unlink()
        return True
    except FileNotFoundError:
        return False


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("action", choices=["start", "stop", "show"])
    ap.add_argument("what", nargs="?", default="")
    ap.add_argument("--file", type=Path, default=DEFAULT)
    a = ap.parse_args(argv)
    if a.action == "start":
        try:
            start(a.file, a.what)
        except ValueError as e:
            print("오류:", e, file=sys.stderr)
            return 2
        print("작업 중 표시:", a.what)
    elif a.action == "stop":
        print("작업 중 표시를 지움" if stop(a.file) else "지울 표시가 없음")
    else:
        print(a.file.read_text(encoding="utf-8") if a.file.exists() else "없음")
    return 0


if __name__ == "__main__":
    sys.exit(main())
