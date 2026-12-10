"""비밀값 전수 검사: git 기록 전체의 경로 이름·내용에서 비밀값을 찾는다(표준 라이브러리만).

pre-commit은 이번에 커밋될 내용만 본다. 이 검사는 이미 기록에 들어간 것까지 본다(13 C-063).
값은 출력하지 않고 경로·종류·줄 번호만 낸다. verify.sh 7단계와 CI(기록 전체를 받음)에서 돈다.
"""

from __future__ import annotations

import hashlib
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pre_commit_check as pcc  # noqa: E402

# 확인을 마친 걸린 줄(검사 정규식 문자열 등). 경로·종류·줄 sha256만 적어 값이 안 드러남.
# 줄이 바뀌거나 새 곳이 걸리면 다시 실패한다. 더할 때는 이유를 함께 적는다.
ALLOW_FILE = Path(__file__).resolve().parent / "secret_scan_allow.tsv"

# pre-commit 내용 검사에 더해, 기록 전체에서 볼 모양
EXTRA_PATTERNS = [
    # scheme://user:비밀번호@ (비밀번호 자리가 ${변수}·<자리표시>·*** 이면 통과)
    (
        "접속 주소 안 비밀번호",
        re.compile(r"[a-z][a-z0-9+]*://[^/\s:@'\"]+:(?![$<{*])[^@\s/'\"]{3,}@"),
    ),
    (
        "비밀번호 대입",
        re.compile(
            r"(?i)\b\w*(password|passwd|secret|token|api_?key)(?!\w*_FILE\b)\w*\s*[:=][ \t]*['\"]?"
            r"(?![ \t'\"]*(\$|<|\{|\./|/|~|None\b|null\b|\*\*\*|os\.environ|getenv|required\b))"
            r"[A-Za-z0-9+/_.!@#%^&-]{8,}"
        ),
    ),
    ("Tailscale 키", re.compile(r"\btskey-[a-z]+-[A-Za-z0-9-]{10,}")),
]


def content_hits(text: str) -> list[tuple[str, int]]:
    """(종류, 줄 번호) 목록. 값은 돌려주지 않는다."""
    return [(label, line) for label, line, _ in content_hits_fp(text)]


def line_fp(line: str) -> str:
    return hashlib.sha256(line.strip().encode("utf-8")).hexdigest()


def content_hits_fp(text: str) -> list[tuple[str, int, str]]:
    """(종류, 줄 번호, 줄 내용 sha256)."""
    lines = text.split("\n")
    out = []
    for label, pat in [*pcc.SECRET_PATTERNS, *EXTRA_PATTERNS]:
        for m in pat.finditer(text):
            n = text.count("\n", 0, m.start()) + 1
            out.append((label, n, line_fp(lines[n - 1])))
    return out


def load_allow(path: Path = ALLOW_FILE) -> set[tuple[str, str, str]]:
    """경로\t종류\t줄 sha256\t이유. 이유가 비면 무효."""
    out = set()
    if not path.exists():
        return out
    for row in path.read_text(encoding="utf-8").splitlines():
        if not row.strip() or row.startswith("#"):
            continue
        cols = row.split("\t")
        if len(cols) == 4 and cols[3].strip() and re.fullmatch(r"[0-9a-f]{64}", cols[2]):
            out.add((cols[0], cols[1], cols[2]))
    return out


def name_hits(path: str) -> list[str]:
    return pcc.check_path(path)


def _git(*args: str, data: bytes | None = None) -> bytes:
    return subprocess.run(["git", *args], input=data, capture_output=True, check=True).stdout


def history_objects(rev: str = "--all") -> dict[str, str]:
    """기록에 있었던 모든 blob과 지금 스테이징된 blob → 경로.

    스테이징된 것도 봐야 커밋되기 전에 잡는다(12-10 이 도구 자체가 커밋 뒤에야 걸림, 13 C-064).
    """
    paths: dict[str, str] = {}
    try:
        listed = _git("rev-list", "--objects", rev).decode("utf-8", "replace")
    except subprocess.CalledProcessError:  # 커밋이 하나도 없는 저장소
        listed = ""
    for line in listed.splitlines():
        sha, _, path = line.partition(" ")
        if path:
            paths.setdefault(sha, path)
    for line in _git("ls-files", "-s").decode("utf-8", "replace").splitlines():
        meta, _, path = line.partition("\t")
        parts = meta.split()
        if len(parts) == 3 and path:
            paths.setdefault(parts[1], path)
    return paths


def read_blobs(shas: list[str]) -> dict[str, bytes]:
    """git cat-file --batch 한 번으로 내용을 읽는다(트리·커밋은 건너뜀)."""
    raw = _git("cat-file", "--batch", data="\n".join(shas).encode() + b"\n")
    out, i = {}, 0
    while i < len(raw):
        nl = raw.index(b"\n", i)
        head = raw[i:nl].split()
        i = nl + 1
        if len(head) < 3:
            continue
        sha, kind, size = head[0].decode(), head[1].decode(), int(head[2])
        if kind == "blob":
            out[sha] = raw[i : i + size]
        i += size + 1
    return out


def scan(rev: str = "--all", allow: set[tuple[str, str, str]] | None = None) -> list[str]:
    allow = load_allow() if allow is None else allow
    errors = []
    objs = history_objects(rev)
    for path in sorted(set(objs.values())):
        errors += [f"이름: {e}" for e in name_hits(path)]
    for sha, data in read_blobs(list(objs)).items():
        if b"\0" in data[:8000]:
            continue
        for label, line, fp in content_hits_fp(data.decode("utf-8", "replace")):
            if (objs[sha], label, fp) not in allow:
                errors.append(f"내용: {objs[sha]} {line}줄 — {label} (줄 sha256 {fp[:12]})")
    return sorted(set(errors))


def main() -> int:
    errors = scan()
    if errors:
        print(f"[secret-scan] 기록 전체에서 {len(errors)}곳(값은 출력하지 않음):")
        for e in errors:
            print("   ", e)
        return 1
    print("[secret-scan] 통과: 기록 전체에 비밀값 이름·모양 없음")
    return 0


if __name__ == "__main__":
    sys.exit(main())
