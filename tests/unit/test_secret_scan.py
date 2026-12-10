"""tools/secret_scan.py 시험: 걸러야 할 모양·통과할 모양, 지운 비밀값도 기록에서 찾는지(13 C-063).

비밀값 모양은 문자열을 나눠 이어 붙여 이 파일 자체가 검사에 걸리지 않게 한다.
"""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))
import secret_scan as ss  # noqa: E402


def labels(text):
    return {label for label, _ in ss.content_hits(text)}


class ContentTest(unittest.TestCase):
    def test_real_values_are_caught(self):
        cases = {
            "접속 주소 안 비밀번호": "dsn: postgresql://serve:" + "Real" + "Pass123@db:5432/x",
            "비밀번호 대입": "SERVE_PG_PASSWORD=" + "Real" + "Pass12345",
            "Tailscale 키": "key " + "tskey-" + "auth-" + "kAbCdEf123456",
            "Discord 웹훅": "https://discord.com/api/" + "webhooks/123456/" + "a" * 30,
        }
        for label, text in cases.items():
            with self.subTest(label=label):
                self.assertIn(label, labels(text))

    def test_references_and_paths_pass(self):
        # 12-10 전수 검사에서 걸렸던 세 모양(진짜 값 아님)과 흔한 참조
        ok = [
            "      AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_"
            + "PASSWORDS_FILE: /opt/airflow/secrets/x.json",
            "      - ./secrets:/opt/airflow/secrets:ro",
            "      POSTGRES_" + "PASSWORD: ${SERVE_PG_PASSWORD:?SERVE_PG_PASSWORD가 필요합니다}",
            "UPBIT_SERVE_DSN: postgresql://serve:${SERVE_PG_PASSWORD}@serve-postgres:5432/upbit_serve",
            "token = os.environ['X']",
            "password: <비밀번호>",
        ]
        for text in ok:
            with self.subTest(text=text):
                self.assertEqual(ss.content_hits(text), [])

    def test_line_number_no_value(self):
        hits = ss.content_hits("a\nb\nAPI_" + "KEY=" + "abcdefgh12345\n")
        self.assertEqual(hits, [("비밀번호 대입", 3)])


class VerifyWiringTest(unittest.TestCase):
    def test_scan_failure_fails_verify(self):
        # 12-10 처음 넣을 때 '|| fail=1' 없이 판정 뒤에 둬서 걸려도 verify가 통과했음(13 C-064)
        text = (ROOT / "verify.sh").read_text(encoding="utf-8")
        call = '"$PY" tools/secret_scan.py || fail=1'
        self.assertIn(call, text)
        self.assertLess(text.index(call), text.index('if [ "$fail" -ne 0 ]'))


class HistoryTest(unittest.TestCase):
    def _repo(self):
        d = tempfile.mkdtemp()
        env = {
            **os.environ,
            "GIT_AUTHOR_NAME": "t",
            "GIT_AUTHOR_EMAIL": "t@example.invalid",
            "GIT_COMMITTER_NAME": "t",
            "GIT_COMMITTER_EMAIL": "t@example.invalid",
        }

        def run(*a):
            subprocess.run(a, cwd=d, env=env, check=True, capture_output=True)

        run("git", "init", "-q")
        return d, run

    def test_deleted_secret_still_found(self):
        d, run = self._repo()
        Path(d, "app.py").write_text("print(1)\n")
        Path(d, "serve" + ".env").write_text("X=1\n")
        Path(d, "cfg.yml").write_text("db_password: " + "Real" + "Pass12345\n")
        run("git", "add", "app.py", "serve" + ".env", "cfg.yml")
        run("git", "commit", "-qm", "a")
        run("git", "rm", "-q", "serve" + ".env", "cfg.yml")
        run("git", "commit", "-qm", "b")
        cwd = os.getcwd()
        try:
            os.chdir(d)
            errors = ss.scan()
        finally:
            os.chdir(cwd)
        self.assertTrue(any(e.startswith("이름: serve" + ".env") for e in errors), errors)
        self.assertTrue(any("cfg.yml 1줄 — 비밀번호 대입" in e for e in errors), errors)
        self.assertFalse(any("Real" in e for e in errors), "값이 출력되면 안 됨")

    def test_allow_list_only_exact_line(self):
        d, run = self._repo()
        line = "db_password: " + "Real" + "Pass12345"
        Path(d, "cfg.yml").write_text(line + "\n")
        run("git", "add", "cfg.yml")
        run("git", "commit", "-qm", "a")
        Path(d, "cfg.yml").write_text(line + "\n" + line + "X\n")
        run("git", "add", "cfg.yml")
        run("git", "commit", "-qm", "b")
        allow_file = Path(d, "allow.tsv")
        allow_file.write_text(f"cfg.yml\t비밀번호 대입\t{ss.line_fp(line)}\t시험\n")
        no_reason = Path(d, "noreason.tsv")
        no_reason.write_text(f"cfg.yml\t비밀번호 대입\t{ss.line_fp(line)}\t\n")
        cwd = os.getcwd()
        try:
            os.chdir(d)
            allowed = ss.scan(allow=ss.load_allow(allow_file))
            unexplained = ss.scan(allow=ss.load_allow(no_reason))
        finally:
            os.chdir(cwd)
        # 등록한 줄만 빠지고, 한 글자 다른 둘째 줄은 계속 걸림
        self.assertEqual(len([e for e in allowed if "비밀번호 대입" in e]), 1, allowed)
        self.assertIn("2줄", " ".join(allowed))
        # 이유 없는 허용은 무효
        self.assertEqual(len([e for e in unexplained if "비밀번호 대입" in e]), 2, unexplained)

    def test_staged_secret_caught_before_commit(self):
        d, run = self._repo()
        Path(d, "app.py").write_text("print(1)\n")
        run("git", "add", "app.py")
        run("git", "commit", "-qm", "a")
        Path(d, "db.yml").write_text("dsn: postgresql://u:" + "Real" + "Pass123@h/x\n")
        run("git", "add", "db.yml")
        cwd = os.getcwd()
        try:
            os.chdir(d)
            errors = ss.scan()
        finally:
            os.chdir(cwd)
        self.assertTrue(any("db.yml 1줄 — 접속 주소 안 비밀번호" in e for e in errors), errors)

    def test_clean_history_passes(self):
        d, run = self._repo()
        Path(d, "app.py").write_text("print(1)\n")
        run("git", "add", "app.py")
        run("git", "commit", "-qm", "a")
        cwd = os.getcwd()
        try:
            os.chdir(d)
            self.assertEqual(ss.scan(), [])
        finally:
            os.chdir(cwd)


if __name__ == "__main__":
    unittest.main()
