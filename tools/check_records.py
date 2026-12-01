"""측정 기록 검사: 09의 측정(M번호)과 06의 시험 결과가 모두 원장의 run_id를 가리키는지 본다.
표준 라이브러리만.

06의 행은 원장 run_id가 있거나, run_id를 가진 09의 M번호를 가리켜야 한다.
실행일이 날짜가 아닌 행(미시험)은 뺀다.

M1~M11은 원장을 만들기 전 측정이라 뺀다(docs/RULES.md 4절).
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import ledger  # noqa: E402

DOC = "docs/09_결정현황.md"
TEST_DOC = "docs/06_신뢰성검증계획.md"
TEST_HEAD = "### 1단계 시험 결과"
FIRST = 12
ROW_RE = re.compile(r"^\| M(\d+) \|", re.M)
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}")
M_RE = re.compile(r"\bM(\d+)\b")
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


def check_tests(test_doc: str, doc: str, ledger_text: str) -> list[str]:
    known = {r["run_id"] for r in ledger.parse(ledger_text)}
    recorded = set()
    for line in doc.splitlines():
        m = ROW_RE.match(line)
        if m and any(r in known for r in RUN_RE.findall(line)):
            recorded.add(m[1])
    errors, found, inside = [], 0, False
    for line in test_doc.splitlines():
        if line.startswith("#"):
            inside = line.strip() == TEST_HEAD
            continue
        cells = [c.strip() for c in line.split("|")]
        if not inside or len(cells) < 4 or not DATE_RE.match(cells[2]):
            continue
        found += 1
        name = f"06 {cells[1]} {cells[2]}"
        runs = RUN_RE.findall(line)
        errors += [f"{name}: {r}가 원장에 없습니다" for r in runs if r not in known]
        if not runs and not any(n in recorded for n in M_RE.findall(line)):
            errors.append(f"{name}: 원장 run_id가 없습니다 (append_run으로 적고 06에 넣기)")
    if not found:
        errors.append(f"{TEST_DOC}에서 시험 결과를 찾지 못했습니다")
    return errors


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    doc = (root / DOC).read_text(encoding="utf-8")
    rows = (root / ledger.LEDGER_PATH).read_text(encoding="utf-8")
    errors = check(doc, rows)
    errors += check_tests((root / TEST_DOC).read_text(encoding="utf-8"), doc, rows)
    for e in errors:
        print(f"[records] {e}", file=sys.stderr)
    if not errors:
        print("[records] 통과")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
