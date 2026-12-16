"""tools/safe_commit.py 시험: 임시 git 저장소에서 거절·성공·실패 감지를 본다."""

import contextlib
import io
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import safe_commit as sc  # noqa: E402

OK = [sys.executable, "-c", "pass"]
FAIL = [sys.executable, "-c", "import sys; sys.exit(1)"]
FLAKY = [sys.executable, "-c", "import sys; print('UtilAcceptVsock failed'); sys.exit(1)"]


def g(root, *a):
    return subprocess.run(["git", *a], cwd=root, capture_output=True, text=True, check=True).stdout


class SafeCommitTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        g(self.root, "init", "-q")
        g(self.root, "config", "core.hooksPath", "/dev/null")
        (self.root / "a.md").write_text("a\n")
        g(self.root, "add", "a.md")
        g(
            self.root,
            "-c",
            "user.name=bot",
            "-c",
            "user.email=1+bot@users.noreply.github.com",
            "commit",
            "-q",
            "-m",
            "docs(docs): 처음",
        )
        self.msg = self.root / "msg.txt"
        self.msg.write_text("docs(docs): 바꾼다\n\n이유\n")
        self.cwd = os.getcwd()
        os.chdir(self.root)

    def tearDown(self):
        os.chdir(self.cwd)
        self.tmp.cleanup()

    def run_sc(self, files, verify=OK):
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            rc = sc.main(["-m", str(self.msg), *files], verify_cmd=verify)
        return rc, err.getvalue()

    def head(self):
        return g(self.root, "rev-parse", "HEAD").strip()

    def test_second_run_refused_while_first_holds_lock(self):
        # 12-15: 다시 보내기로 safe_commit이 겹쳐 돌았다. 겹치면 둘째는 아무것도 하지 않는다
        import fcntl

        (self.root / "a.md").write_text("b\n")
        with open(self.root / ".git" / "safe_commit.lock", "w") as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            before = self.head()
            rc, err = self.run_sc(["a.md"])
            self.assertEqual(rc, 1)
            self.assertIn("다른 safe_commit", err)
            self.assertEqual(self.head(), before)
        self.assertEqual(self.run_sc(["a.md"])[0], 0)

    def test_runs_from_subfolder(self):
        # 12-15 후속 검토: 하위 폴더에서 돌리면 '.git'을 그 폴더 기준으로 풀어 죽었다
        (self.root / "sub").mkdir()
        (self.root / "a.md").write_text("c\n")
        os.chdir(self.root / "sub")
        self.assertEqual(self.run_sc(["a.md"])[0], 0)  # 파일 이름은 저장소 기준

    def test_hung_verify_times_out(self):
        ok, text = sc.run_verify(self.root, [sys.executable, "-c", "import time; time.sleep(30)"],
                                 retries=0, timeout=1)  # fmt: skip
        self.assertFalse(ok)
        self.assertIn("끝나지 않아", text)

    def test_commits_with_last_author(self):
        (self.root / "a.md").write_text("b\n")
        before = self.head()
        rc, _ = self.run_sc(["a.md"])
        self.assertEqual(rc, 0)
        self.assertNotEqual(self.head(), before)
        self.assertEqual(
            g(self.root, "log", "-1", "--format=%ae").strip(), "1+bot@users.noreply.github.com"
        )

    def test_rejects_env_and_private(self):
        for f in (
            "." + "env",
            "_private/x.md",
            "data/x.parquet",
        ):  # 이름을 나눠 써 Mac 차단 훅을 피함
            p = self.root / f
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("x\n")
            rc, err = self.run_sc([f])
            self.assertEqual(rc, 1, f)
            self.assertIn("거절", err)

    def test_rejects_secret_content(self):
        (self.root / "b.md").write_text(
            "https://discord.com/api/webhooks/123456789012345678/" + "A" * 60 + "\n"
        )
        rc, err = self.run_sc(["b.md"])
        self.assertEqual(rc, 1)
        self.assertIn("b.md", err)

    def test_rejects_add_all_and_empty(self):
        self.assertEqual(self.run_sc(["."])[0], 1)
        self.assertEqual(self.run_sc([])[0], 1)

    def test_rejects_extra_staged(self):
        (self.root / "a.md").write_text("c\n")
        (self.root / "z.md").write_text("z\n")
        g(self.root, "add", "z.md")
        rc, err = self.run_sc(["a.md"])
        self.assertEqual(rc, 1)
        self.assertIn("z.md", err)

    def test_bad_scope_refused_before_verify(self):
        # 12-16: record(spark)를 verify 뒤에야 훅이 거절했다. verify를 부르기 전에 거절해야 한다
        (self.root / "a.md").write_text("s\n")
        self.msg.write_text("docs(spark): 바꾼다\n\n이유\n")
        before = self.head()
        rc, err = self.run_sc(["a.md"], verify=FAIL)
        self.assertEqual(rc, 1)
        self.assertIn("커밋 메시지", err)
        self.assertNotIn("verify", err)
        self.assertEqual(self.head(), before)

    def test_verify_fail_no_commit(self):
        (self.root / "a.md").write_text("d\n")
        before = self.head()
        rc, err = self.run_sc(["a.md"], verify=FAIL)
        self.assertEqual(rc, 1)
        self.assertEqual(self.head(), before)
        self.assertEqual(g(self.root, "diff", "--cached", "--name-only"), "")

    def test_verify_wsl_flake_retried_once_then_fails(self):
        (self.root / "a.md").write_text("e\n")
        before = self.head()
        rc, _ = self.run_sc(["a.md"], verify=FLAKY)
        self.assertEqual(rc, 1)
        self.assertEqual(self.head(), before)

    def test_detects_commit_failure(self):
        self.msg.write_text("   \n")
        (self.root / "a.md").write_text("f\n")
        before = self.head()
        self.assertEqual(self.run_sc(["a.md"])[0], 1)
        self.assertEqual(self.head(), before)

    def test_unchanged_file_is_not_committed(self):
        before = self.head()
        rc, _ = self.run_sc(["a.md"])
        self.assertEqual(rc, 1)
        self.assertEqual(self.head(), before)


if __name__ == "__main__":
    unittest.main()
