"""측정 기록 검사: 09 문서의 측정(M번호)이 모두 원장의 run_id를 가리키는지 본다. 표준 라이브러리만.

M1~M11은 원장을 만들기 전 측정이라 뺀다(docs/RULES.md 4절).
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import ledger  # noqa: E402

DOC = "docs/09_결정현황.md"
FIRST = 12
ROW_RE = re.compile(r"^\| M(\d+) \|", re.M)
RUN_RE = re.compile(r"R\d{8}-\d{6}-[0-9a-f]{6}")


def check(doc: str, ledger_text: str) -> list[str]:
    known = {r["run_id"] for r in ledger.parse(ledger_text)}
    errors, seen = [], set()
    for line in doc.splitlines():
        m = ROW_RE.match(line)
        if not m:
            continue
        n = int(m[1])
        if n in seen:
            errors.append(f"M{n}: 번호가 겹칩니다")
        seen.add(n)
        if n < FIRST:
            continue
        runs = RUN_RE.findall(line)
        if not runs:
            errors.append(
                f"M{n}: 원장 run_id가 없습니다 (tools/ledger.py append_run으로 적고 09에 넣기)"
            )
        errors += [f"M{n}: {r}가 원장에 없습니다" for r in runs if r not in known]
    if not seen:
        errors.append(f"{DOC}에서 측정(M번호)을 찾지 못했습니다")
    return errors


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    errors = check(
        (root / DOC).read_text(encoding="utf-8"),
        (root / ledger.LEDGER_PATH).read_text(encoding="utf-8"),
    )
    for e in errors:
        print(f"[records] {e}", file=sys.stderr)
    if not errors:
        print("[records] 통과")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
