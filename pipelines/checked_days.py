"""그날 검사가 통과했는지(11 A-010 day_checked)를 결과 파일로 본다. 표준 라이브러리만.

run_checks(시작 전)와 ai_ready(컨테이너 안, --checked일 때)가 함께 쓴다.
ai_ready를 run_checks 밖에서 직접 돌려도 결과 파일을 다시 보므로
검사 없이 true가 붙지 않는다(14 T-044·T-046).
"""

from __future__ import annotations

import json
from pathlib import Path

CHECKED_BY = ("recon", "recon_candles", "contract")  # recon: 사용자 승인 12-15
# Gold 내용을 바꾸는 배치. 검사가 통과한 뒤에 돌았으면 그 통과는 옛 Gold의 것이다
GOLD_WRITERS = ("gold_recompute",)


def job_ok(r) -> bool:
    return isinstance(r, dict) and r.get("rc") == 0 and not r.get("FAIL") and not r.get("errors")


def rewrote(r) -> bool:
    """Gold를 실제로 바꾼 다시 계산인가. 'changed'가 없는 옛 결과는 바꾼 것으로 본다."""
    return job_ok(r) and r.get("changed", True) is not False


def not_passed(day: str, jobs=CHECKED_BY, probes: Path | None = None) -> list[str]:
    """이 날짜에 jobs가 마지막으로 돈 결과가 통과가 아닌 것.

    결과 파일은 probes 바로 아래 *.json 가운데 본문 date가 그날이고 jobs가 있는 것
    (기본 이름 checks_<날짜>_*와 --out 이름 모두, 이름에 날짜가 없어도 셈 — 14 T-051).
    통과로 치지 않는 것: 결과가 없음, 실패, 같은 실행 안에 다른 실패(파일 code가 0이 아님),
    그 통과보다 뒤에 GOLD_WRITERS가 성공함.
    순서는 수정 시각, 같으면 이름.
    """
    base = probes or Path("data/probes")
    latest: dict = {}
    wrote = -1
    files = sorted(base.glob("*.json"), key=lambda f: (f.stat().st_mtime, f.name))
    for i, f in enumerate(files):
        try:
            d = json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(d, dict) or d.get("date") != day or not isinstance(d.get("jobs"), dict):
            continue
        done = d["jobs"]
        clean = d.get("code") in (0, None)
        for j in jobs:
            if j in done:
                latest[j] = (job_ok(done[j]) and clean, i)
        if any(rewrote(done.get(w)) for w in GOLD_WRITERS):
            wrote = i
    return [j for j in jobs if not (j in latest and latest[j][0] and latest[j][1] > wrote)]
