"""전용 SSH 강제 진입점. stdin JSON으로 허용된 날짜·검사만 받아 기존 실행기를 호출한다.

Windows bridge/authorized_keys 적용은 관리자가 한다. 임의 셸/원격 경로/옵션을 평가하지 않는다.
"""

from __future__ import annotations

import json
import os
import re
import sys
from datetime import date
from pathlib import Path

JOBS = frozenset(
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
    )
)
ROOT = Path(__file__).resolve().parents[1]


def request_args(raw: str) -> list[str]:
    if len(raw) > 4096:
        raise ValueError("요청 크기 초과")

    def unique(pairs):
        d = {}
        for k, v in pairs:
            if k in d:
                raise ValueError("중복 필드")
            d[k] = v
        return d

    x = json.loads(raw, object_pairs_hook=unique)
    if not isinstance(x, dict) or set(x) != {"job", "date"}:
        raise ValueError("허용 필드만 지정해야 함")
    job, day = x["job"], x["date"]
    if not isinstance(job, str) or job not in JOBS:
        raise ValueError("허용 검사 아님")
    if not isinstance(day, str) or re.fullmatch(r"\d{4}-\d{2}-\d{2}", day) is None:
        raise ValueError("ISO 날짜 필요")
    date.fromisoformat(day)
    # DAG는 ai_ready를 건수 대사·공식 캔들 대사·contract가 성공한 뒤에만 부른다(A-010).
    # run_checks가 그날 세 검사의 결과 파일을 다시 보고, 통과가 아니면 거절한다(14 T-044)
    checked = ["--checked"] if job == "ai_ready" else []
    return ["--date", day, "--stop-on-fail", *checked, job]


def main(stream=None, execute=os.execv) -> int:
    stream = sys.stdin if stream is None else stream
    try:
        raw = stream.readline(4098)
        # 요청은 JSON 한 줄뿐이다. 뒤에 무엇이 더 오면 받지 않는다(14 T-045)
        if stream.read(1):
            raise ValueError("요청 뒤에 다른 입력")
        args = request_args(raw)
    except (ValueError, TypeError):
        print("허용하지 않는 배치 요청", file=sys.stderr)
        return 2
    os.chdir(ROOT)
    # 사용자 환경의 PYTHONPATH 등으로 다른 모듈이 끼어들지 않게 한다.
    for key in ("PYTHONPATH", "PYTHONHOME", "PYTHONSTARTUP", "LD_PRELOAD"):
        os.environ.pop(key, None)
    # 결과 파일에 source=airflow로 남는다. exporter는 이것만 일일 배치 완료로 센다(06 3절)
    os.environ["UPBIT_BATCH_SOURCE"] = "airflow"
    execute("/usr/bin/python3", ["/usr/bin/python3", str(ROOT / "tools/run_checks.py"), *args])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
