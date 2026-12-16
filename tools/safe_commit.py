"""안전한 커밋: verify 통과·금지 파일·스테이징 범위·작성자·커밋 성공을 코드로 확인하고 커밋한다.

에이전트·사람 모두 원격에서 커밋할 때 이것만 쓴다(13 C-033·C-040, RULES 3.4절).
    python3 tools/safe_commit.py -m <메시지 파일> 파일 [파일 ...]
- 파일은 하나씩 적는다('.', '-A' 거절).
- 금지 경로·비밀값 모양은 pre_commit_check와 같은 기준으로 거절
- ./verify.sh가 통과해야 커밋한다. WSL 연결 오류(T-011)로만 실패하면 한 번만 다시 돌린다
- 적은 파일 밖의 것이 이미 스테이징돼 있으면 거절한다
- user.name이 없으면 직전 커밋의 작성자(GitHub noreply)로 커밋한다
- 커밋 뒤 HEAD가 실제로 바뀌었는지 보고 `COMMITTED <sha>`를 찍는다. 아니면 종료 코드 1
표준 라이브러리만 쓴다. push는 하지 않는다(승인 필요, RULES 2절).
"""

from __future__ import annotations

import argparse
import fcntl
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_commit_msg as ccm  # noqa: E402
import pre_commit_check as pcc  # noqa: E402

WSL_FLAKE = ("UtilAcceptVsock", "Wsl/Service/", "0x8007274c")


def git(root: Path, *args: str, check: bool = False) -> subprocess.CompletedProcess:
    return subprocess.run(["git", *args], cwd=root, capture_output=True, text=True, check=check)


def file_problems(root: Path, files: list[str]) -> list[str]:
    """커밋하려는 파일의 금지 경로·비밀값 문제. 빈 목록이면 통과."""
    out = []
    if not files:
        return ["커밋할 파일을 하나 이상 적어야 함"]
    for f in files:
        if f in (".", "-A", "--all", "*") or f.endswith("/"):
            out.append(f"{f}: 파일을 하나씩 적어야 함(폴더·전체 추가 금지)")
            continue
        out += [f"{f}: {e}" for e in pcc.check_path(f)]
        p = root / f
        if p.is_file():
            out += [f"{f}: {e}" for e in pcc.check_content(f, p.read_bytes())]
    return out


# verify는 평소 2~4분. WSL 연결 오류(T-011)로 걸리면 잠금을 쥔 채 끝없이 기다렸다(12-15 후속 검토)
VERIFY_TIMEOUT = 1800


def run_verify(
    root: Path, cmd: list[str], retries: int = 1, timeout: float = VERIFY_TIMEOUT
) -> tuple[bool, str]:
    """verify를 돌려 (통과, 출력 끝). WSL 연결 오류 때문에만 실패하면 retries번까지 다시.

    timeout초를 넘기면 verify와 그 자식을 모두 끝내고 실패로 본다.
    """
    for attempt in range(retries + 1):
        p = subprocess.Popen(
            cmd, cwd=root, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True, start_new_session=True,
        )  # fmt: skip
        try:
            out, err = p.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            p.communicate()
            return False, f"verify가 {timeout:.0f}초 안에 끝나지 않아 멈춤"
        text = out + err
        if p.returncode == 0:
            return True, text[-400:]
        if attempt < retries and any(s in text for s in WSL_FLAKE):
            print("verify가 WSL 연결 오류(T-011)로 실패해 한 번 다시 돌림", flush=True)
            continue
        return False, text[-2500:]
    return False, ""


def author_args(root: Path) -> list[str]:
    if git(root, "config", "user.name").stdout.strip():
        return []
    last = git(root, "log", "-1", "--format=%an%n%ae").stdout.split("\n")
    if len(last) < 2 or not last[0] or "noreply" not in last[1]:
        raise SystemExit(
            "작성자 설정이 없고 직전 커밋 작성자도 noreply가 아님: 멈춤(개인 정보 보호)"
        )
    return ["-c", f"user.name={last[0]}", "-c", f"user.email={last[1]}"]


def main(argv: list[str] | None = None, verify_cmd: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("-m", "--message-file", required=True)
    ap.add_argument("files", nargs="*")
    a = ap.parse_args(argv)
    root = Path(git(Path.cwd(), "rev-parse", "--show-toplevel", check=True).stdout.strip())

    # 한 번에 하나만: 다시 보내기로 safe_commit이 겹쳐 돌아 verify·커밋이 둘씩 돌았다(12-15)
    # --absolute-git-dir: 하위 폴더에서 돌려도 같은 곳(상대 '.git'을 현재 폴더 기준으로 풀던 것)
    gitdir = Path(git(root, "rev-parse", "--absolute-git-dir", check=True).stdout.strip())
    with open(gitdir / "safe_commit.lock", "a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            lock.seek(0)
            who = lock.read().strip() or "모름"
            print(
                f"거절: 다른 safe_commit이 실행 중({who}). 끝난 뒤 git log로 커밋됐는지 먼저 확인",
                file=sys.stderr,
            )
            return 1
        lock.seek(0)
        lock.truncate()
        lock.write(f"pid {os.getpid()} {time.strftime('%F %T')}\n")
        lock.flush()
        return _commit(root, a, verify_cmd)


def message_problems(root: Path, message: str, files: list[str]) -> list[str]:
    """commit-msg 훅과 같은 검사. 원장은 커밋할 파일이면 작업 트리, 아니면 HEAD 것을 쓴다."""
    path = ccm.ledger.LEDGER_PATH
    head = git(root, "show", f"HEAD:{path}").stdout or None
    led = (root / path).read_text(encoding="utf-8") if path in files else head
    return ccm.check(message, led, files, head)


def _commit(root: Path, a, verify_cmd: list[str] | None) -> int:
    msg = Path(a.message_file)
    if not msg.is_file() or not msg.read_text(encoding="utf-8").strip():
        print("거절: 메시지 파일이 없거나 비어 있음", file=sys.stderr)
        return 1
    probs = file_problems(root, a.files)
    if probs:
        print("거절:\n  " + "\n  ".join(probs), file=sys.stderr)
        return 1
    already = set(git(root, "diff", "--cached", "--name-only").stdout.split())
    extra = already - set(a.files)
    if extra:
        print(f"거절: 적지 않은 파일이 이미 스테이징됨 {sorted(extra)}", file=sys.stderr)
        return 1

    # 메시지 형식(type·scope·트레일러)을 verify 앞에서 본다: 범위 이름을 짐작으로 써서
    # verify 몇 분을 돌린 뒤에야 commit-msg 훅에 거절된 일(12-16, 13 C-084)
    errs = message_problems(root, msg.read_text(encoding="utf-8"), a.files)
    if errs:
        print("거절: 커밋 메시지\n  " + "\n  ".join(errs), file=sys.stderr)
        return 1

    ok, tail = run_verify(root, verify_cmd or ["./verify.sh"])
    if not ok:
        print("거절: verify 실패, 커밋하지 않음\n" + tail, file=sys.stderr)
        return 1

    add = git(root, "add", "--", *a.files)
    if add.returncode != 0:
        print("거절: git add 실패\n" + add.stderr, file=sys.stderr)
        return 1
    staged = set(git(root, "diff", "--cached", "--name-only").stdout.split())
    if not staged or staged - set(a.files):
        print(f"거절: 스테이징 결과가 예상과 다름 {sorted(staged)}", file=sys.stderr)
        git(root, "reset", "-q", "--", *a.files)
        return 1

    before = git(root, "rev-parse", "-q", "--verify", "HEAD").stdout.strip()
    c = git(root, *author_args(root), "commit", "-q", "-F", str(msg.resolve()))
    after = git(root, "rev-parse", "-q", "--verify", "HEAD").stdout.strip()
    if c.returncode != 0 or not after or after == before:
        print("실패: 커밋되지 않음(스테이징은 남김)\n" + c.stdout + c.stderr, file=sys.stderr)
        return 1
    subject = git(root, "log", "-1", "--format=%s").stdout.strip()
    print(f"COMMITTED {after[:7]} {subject}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
