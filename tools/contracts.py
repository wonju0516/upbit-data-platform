"""매핑 규칙과 데이터 사전(contracts/*.tsv) 읽기·검사·문서 만들기. 표준 라이브러리만 쓴다.

python tools/contracts.py --check   # 앞뒤가 맞는지, 문서가 최신인지
python tools/contracts.py --write   # docs/11, docs/12를 다시 만든다
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
from pathlib import Path

LAYERS = ["bronze", "silver", "gold", "ai_ready"]
TYPE_RE = re.compile(
    r"^(STRING|INT|BIGINT|DOUBLE|BOOLEAN|DATE|TIMESTAMP|ARRAY<STRING>|DECIMAL\((\d+),(\d+)\))$"
)
RULE_STATUS = {"확정", "제안", "미정"}
TABLE_STATUS = {"구현", "규칙", "초안"}
TRACE = ["src_topic", "src_partition", "src_offset"]
RUN_TIME_NAMES = {"ingested_at", "processed_at", "created_at", "updated_at", "quarantined_at"}
RULE_PREFIX = {"bronze": "M-", "silver": "M-", "gold": "G-", "ai_ready": "A-"}


def read(path: Path) -> list[dict[str, str]]:
    with open(path, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE))


def load(root: Path) -> dict[str, list[dict[str, str]]]:
    return {
        n: read(root / "contracts" / f"{n}.tsv") for n in ("tables", "columns", "rules", "quality")
    }


def validate(c: dict[str, list[dict[str, str]]]) -> list[str]:
    err: list[str] = []
    rules = {r["id"]: r for r in c["rules"]}
    tables = {t["table"]: t for t in c["tables"]}
    if len(rules) != len(c["rules"]):
        err.append("규칙 ID 중복")
    for r in c["rules"]:
        if r["status"] not in RULE_STATUS or not r["rule"]:
            err.append(f"{r['id']}: 상태·내용 오류")
        if r["status"] != "미정" and r["evidence"] in ("", "-"):
            err.append(f"{r['id']}: 근거 없음")
    used, seen = set(), {}
    for x in c["columns"]:
        name = f"{x['table']}.{x['column']}"
        t = tables.get(x["table"])
        if t is None or t["layer"] != x["layer"] or t["status"] != x["status"]:
            err.append(f"{name}: tables.tsv와 다름")
        if x["layer"] not in LAYERS or (t and t["status"] not in TABLE_STATUS):
            err.append(f"{name}: 계층·상태 오류")
        m = TYPE_RE.match(x["type"])
        if not m:
            err.append(f"{name}: 타입 {x['type']}")
        elif m[2] and not (0 <= int(m[3]) <= int(m[2]) <= 38):
            err.append(f"{name}: DECIMAL 범위")
        if x["nullable"] not in "YN" or x["key"] not in "KP-":
            err.append(f"{name}: nullable·key")
        if x["key"] == "K" and x["nullable"] == "Y":
            err.append(f"{name}: 키는 비울 수 없음")
        rule = rules.get(x["rule"])
        if rule is None:
            err.append(f"{name}: 없는 규칙 {x['rule']}")
        elif not x["rule"].startswith(RULE_PREFIX.get(x["layer"], "?")):
            err.append(f"{name}: 다른 계층의 규칙 {x['rule']}")
        if not x["source"] or not x["meaning"]:
            err.append(f"{name}: 원천·뜻 없음")
        if x["layer"] != "bronze" and x["column"] in RUN_TIME_NAMES:
            err.append(f"{name}: 본문에 실행 시각 금지 (M-019)")
        used.add(x["rule"])
        cols = seen.setdefault(x["table"], [])
        if x["column"] in cols or x["pos"] != str(len(cols) + 1):
            err.append(f"{name}: 칸 중복·순서")
        cols.append(x["column"])
    for t, meta in tables.items():
        cols = seen.get(t, [])
        if not cols:
            err.append(f"{t}: 칸 없음")
        if meta["layer"] == "silver" and not set(TRACE) <= set(cols):
            err.append(f"{t}: 추적 칸 없음 (M-002)")
        if not any(x["table"] == t and x["key"] == "K" for x in c["columns"]):
            err.append(f"{t}: 키 없음")
    for rid in rules:
        if rid not in used and rid != "M-019":
            err.append(f"{rid}: 쓰는 칸이 없음")
    return err


def mapping_md(c: dict[str, list[dict[str, str]]]) -> str:
    o = [
        "# 11. 매핑 규칙서",
        "",
        "원천을 각 계층의 칸으로 옮기는 규칙과 근거입니다. `contracts/*.tsv`에서 "
        "`python tools/contracts.py --write`로 만들므로 직접 고치지 않습니다.",
        "",
        "상태: **확정**(앞서 정함) · **제안**(실제 데이터로 정했고 사용자 확인 전) · **미정**.",
        "",
        "## 규칙 (결정 ID)",
        "",
        "| ID | 이름 | 규칙 | 근거 | 상태 |",
        "|---|---|---|---|---|",
    ]
    o += [
        f"| {r['id']} | {r['name']} | {r['rule']} | {r['evidence']} | {r['status']} |"
        for r in c["rules"]
    ]
    o += ["", "## 품질 규칙 (격리 사유, M-018)", "", "| 코드 | 대상 | 규칙 |", "|---|---|---|"]
    o += [f"| `{q['code']}` | {q['applies']} | {q['rule']} |" for q in c["quality"]]
    for layer in LAYERS[1:]:
        o += ["", f"## {layer} 매핑"]
        for t in (t for t in c["tables"] if t["layer"] == layer):
            o += [
                "",
                f"### {t['table']} ({t['status']})",
                "",
                "| 칸 | 원천 | 규칙 |",
                "|---|---|---|",
            ]
            o += [
                f"| `{x['column']}` | `{x['source'].replace('|', chr(92) + '|')}` | {x['rule']} |"
                for x in c["columns"]
                if x["table"] == t["table"]
            ]
    return "\n".join(o) + "\n"


def dictionary_md(c: dict[str, list[dict[str, str]]]) -> str:
    o = [
        "# 12. 데이터 사전",
        "",
        "계층별 표의 칸·타입·뜻입니다. `contracts/*.tsv`에서 "
        "`python tools/contracts.py --write`로 만들므로 직접 고치지 않습니다.",
        "",
        "표 상태: **구현**(만들어져 있음) · **규칙**(규칙을 정했고 아직 표는 없음) · "
        "**초안**(설계만 있음). 키: K 기본 키, P 파티션.",
    ]
    for layer in LAYERS:
        o += ["", f"## {layer}"]
        for t in (t for t in c["tables"] if t["layer"] == layer):
            o += ["", f"### {t['table']} ({t['status']}) — 한 행 = {t['grain']}", ""]
            o += ["| 칸 | 타입 | 비움 | 키 | 뜻 | 규칙 |", "|---|---|---|---|---|---|"]
            o += [
                f"| `{x['column']}` | {x['type']} | {x['nullable']} | {x['key']} "
                f"| {x['meaning']} | {x['rule']} |"
                for x in c["columns"]
                if x["table"] == t["table"]
            ]
    return "\n".join(o) + "\n"


DOCS = {"docs/11_매핑규칙서.md": mapping_md, "docs/12_데이터사전.md": dictionary_md}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--root", default=str(Path(__file__).resolve().parents[1]))
    a = ap.parse_args()
    root = Path(a.root)
    c = load(root)
    err = validate(c)
    for path, make in DOCS.items():
        if a.write and not err:
            (root / path).write_text(make(c), encoding="utf-8")
        elif not (root / path).exists() or (root / path).read_text(encoding="utf-8") != make(c):
            err.append(f"{path}: contracts와 다름 (--write 필요)")
    for e in err:
        print("FAIL", e)
    print(
        f"[contracts] 표 {len(c['tables'])}, 칸 {len(c['columns'])}, 규칙 {len(c['rules'])}:",
        "FAIL" if err else "PASS",
    )
    return 1 if err else 0


if __name__ == "__main__":
    sys.exit(main())
