"""tools/ 훅·원장 도구 테스트. 표준 라이브러리 unittest만 쓴다."""

import datetime as dt
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))

import check_commit_msg as ccm  # noqa: E402
import ledger  # noqa: E402
import pre_commit_check as pcc  # noqa: E402

SHA = "a" * 40
NOW = dt.datetime(2026, 11, 26, 3, 15, 0, tzinfo=dt.timezone.utc)


def _ledger_with_one_row(tmp: Path) -> tuple[str, str, str]:
    """임시 저장소에 원장 한 행을 쓰고 (원장 내용, run_id, config_sha256)를 돌려준다."""
    rid = ledger.append_run(
        stage="P0",
        script="ingest/p0_profile.py",
        config={"seconds": 600, "markets": "KRW-ALL"},
        sample="KRW 전체, 600초",
        status="ok",
        metrics={"orderbook_msgs_per_s": 512.3},
        repo=tmp,
        now=NOW,
        git_sha=SHA,
    )
    text = (tmp / ledger.LEDGER_PATH).read_text(encoding="utf-8")
    return text, rid, ledger.parse(text)[0]["config_sha256"]


class LedgerTest(unittest.TestCase):
    def test_append_and_validate(self):
        with tempfile.TemporaryDirectory() as d:
            text, rid, _ = _ledger_with_one_row(Path(d))
            self.assertTrue(text.startswith(ledger.HEADER))
            self.assertTrue(ledger.RUN_ID_RE.match(rid))
            self.assertEqual(ledger.validate(text), [])

    def test_bad_header(self):
        self.assertTrue(ledger.validate("x\ty\n"))

    def test_wrong_column_count(self):
        self.assertTrue(ledger.validate(ledger.HEADER + "only\tthree\tcells\n"))

    def test_append_only(self):
        with tempfile.TemporaryDirectory() as d:
            text, _, _ = _ledger_with_one_row(Path(d))
            self.assertEqual(ledger.check_append_only(text, text + "more\n"), [])
            edited = text.replace("512.3", "999.9")
            self.assertTrue(ledger.check_append_only(text, edited))
            self.assertTrue(ledger.check_append_only(text, ledger.HEADER))

    def test_rejects_tab_in_value(self):
        with tempfile.TemporaryDirectory() as d, self.assertRaises(ValueError):
            ledger.append_run(
                stage="P0",
                script="x.py",
                config={},
                sample="a\tb",
                status="ok",
                metrics={},
                repo=Path(d),
                now=NOW,
                git_sha=SHA,
            )

    def test_config_hash_is_order_independent(self):
        self.assertEqual(
            ledger.config_sha256({"a": 1, "b": 2}), ledger.config_sha256({"b": 2, "a": 1})
        )


class CommitMsgTest(unittest.TestCase):
    def ok(self, msg, ledger_text=None, files=()):
        return ccm.check(msg, ledger_text, list(files))

    def test_valid_docs(self):
        self.assertEqual(self.ok("docs(docs): 결정 문서를 정리한다\n\n이유를 적는다\n"), [])

    def test_bad_format(self):
        self.assertTrue(self.ok("update docs"))

    def test_unknown_scope_and_type(self):
        errs = self.ok("feature(db): 무언가를 한다")
        self.assertTrue(any("type" in e for e in errs))
        self.assertTrue(any("scope" in e for e in errs))

    def test_period_and_length(self):
        self.assertTrue(self.ok("docs(docs): 마침표로 끝난다."))
        self.assertTrue(self.ok("docs(docs): " + "가" * 70 + "다"))

    def test_korean_declarative(self):
        self.assertTrue(self.ok("docs(docs): add rules"))

    def test_blank_line_after_title(self):
        self.assertTrue(self.ok("docs(docs): 규칙을 고친다\n본문이 바로 붙음"))

    def test_bot_author(self):
        self.assertTrue(ccm.is_bot("49699333+dependabot[bot]@users.noreply.github.com"))
        self.assertFalse(ccm.is_bot("21000000+someone@users.noreply.github.com"))

    def test_merge_is_allowed(self):
        self.assertEqual(self.ok("Merge pull request #3 from x/y"), [])

    def test_fix_needs_invalidates(self):
        self.assertTrue(self.ok("fix(ingest): 재연결을 고친다\n\n이유\n"))
        self.assertEqual(self.ok("fix(ingest): 재연결을 고친다\n\n이유\n\nInvalidates: none\n"), [])

    def test_record(self):
        with tempfile.TemporaryDirectory() as d:
            text, rid, cfg = _ledger_with_one_row(Path(d))
            msg = (
                "record(ingest): 0단계 호가 초당 건수를 기록한다\n\n이유\n\n"
                f"Run-Id: {rid}\nLedger: experiments/LEDGER.tsv\nConfig-SHA256: {cfg}\n"
            )
            self.assertEqual(self.ok(msg, text, ["experiments/LEDGER.tsv"]), [])
            self.assertTrue(self.ok(msg, text, ["experiments/LEDGER.tsv", "ingest/x.py"]))
            self.assertTrue(self.ok(msg.replace(rid, "R20261126-000000-ffffff"), text))
            self.assertTrue(self.ok(msg.replace(cfg, "b" * 64), text))
            self.assertTrue(self.ok("record(ingest): 기록한다\n\n이유\n", text))

    def test_record_needs_run_id_for_every_added_row(self):
        # 13 C-074: 원장 두 행을 한 커밋에 넣고 두 번째 Run-Id 줄 이름이 빠졌는데 통과했다
        with tempfile.TemporaryDirectory() as d:
            first, rid1, cfg1 = _ledger_with_one_row(Path(d))
            rid2 = ledger.append_run(
                stage="P0",
                script="ingest/p0_profile.py",
                config={"seconds": 1},
                sample="x",
                status="ok",
                metrics={},
                repo=Path(d),
                now=NOW + dt.timedelta(seconds=5),
                git_sha=SHA,
            )
            text = (Path(d) / ledger.LEDGER_PATH).read_text(encoding="utf-8")
            msg = (
                "record(ingest): 두 측정을 기록한다\n\n이유\n\n"
                f"Run-Id: {rid1}\nLedger: experiments/LEDGER.tsv\nConfig-SHA256: {cfg1}\n"
            )
            files = ["experiments/LEDGER.tsv"]
            errs = ccm.check(msg, text, files, first)
            self.assertTrue(any(rid2 in e for e in errs), errs)
            self.assertEqual(ccm.check(msg, first, files, ledger.HEADER), [])
            both = msg + f"Run-Id: {rid2}\n"
            # 12-15 후속 검토: 둘째 행의 Config-SHA256이 빠진 것도 잡아야 한다
            errs = ccm.check(both, text, files, first)
            self.assertTrue(any("Config-SHA256" in e and rid2 in e for e in errs), errs)
            cfg2 = ledger.parse(text)[1]["config_sha256"]
            self.assertEqual(ccm.check(both + f"Config-SHA256: {cfg2}\n", text, files, first), [])
            # record가 아닌 커밋에 원장 행이 섞이면 막는다
            errs = ccm.check("docs(docs): 문서를 고친다\n\n이유\n", text, files, first)
            self.assertTrue(any("record 커밋으로만" in e for e in errs), errs)
            self.assertEqual(ccm.check("docs(docs): 문서를 고친다\n\n이유\n", text, [], text), [])


class PreCommitTest(unittest.TestCase):
    def test_forbidden_paths(self):
        self.assertTrue(pcc.check_path("data/raw/x.json"))
        self.assertTrue(pcc.check_path("_private/LOCAL.md"))
        self.assertTrue(pcc.check_path(".env"))
        self.assertTrue(pcc.check_path("docker/.env.local"))
        self.assertEqual(pcc.check_path(".env.example"), [])
        self.assertTrue(pcc.check_path("notes/sample.parquet"))
        self.assertEqual(pcc.check_path("tools/ledger.py"), [])

    def test_secret_file_names(self):
        # 이름만으로 막아야 하는 비밀값 파일과 백업본(내용 검사에 안 걸림, 13 C-063)
        bad = [
            "docker/serve/serve.env",
            "serve.env.bak",
            "app.env.local",
            "webhook.conf",
            "ops/webhook.conf.bak-20261210",
            "certs/server.pem",
            "tls/server.key",
            "keys/id_" + "rsa",
            "keys/id_" + "ed25519",
            "docker/airflow/secrets/runtime" + ".json",
        ]
        for path in bad:
            with self.subTest(path=path):
                self.assertTrue(pcc.check_path(path), path)
        ok = [".env.example", "env/requirements.txt", "web/src/api.ts", "tools/keys.py"]
        for path in ok:
            with self.subTest(path=path):
                self.assertEqual(pcc.check_path(path), [], path)

    def test_size_and_binary(self):
        self.assertTrue(pcc.check_content("big.txt", b"a" * (pcc.MAX_BYTES + 1)))
        self.assertTrue(pcc.check_content("x.bin", b"\0\1\2"))

    def test_secrets(self):
        token = "gh" + "p_" + "A" * 36
        self.assertTrue(pcc.check_content("a.py", token.encode()))
        hook = "https://discord.com/api/" + "webhooks/123456/abcDEF_-x"
        self.assertTrue(pcc.check_content("a.md", hook.encode()))
        key = "-----BEGIN OPENSSH " + "PRIVATE KEY-----"
        self.assertTrue(pcc.check_content("k", key.encode()))
        self.assertEqual(pcc.check_content("a.md", b"DISCORD_WEBHOOK_GENERAL="), [])

    def test_notebook_outputs(self):
        nb = b'{"cells": [{"outputs": [{"text": "x"}]}]}'
        self.assertTrue(pcc.check_content("a.ipynb", nb))
        self.assertEqual(pcc.check_content("a.ipynb", b'{"cells": [{"outputs": []}]}'), [])

    def test_ledger_append_only(self):
        with tempfile.TemporaryDirectory() as d:
            text, _, _ = _ledger_with_one_row(Path(d))
            self.assertEqual(pcc.check_ledger(text, text), [])
            self.assertEqual(pcc.check_ledger(text, ledger.HEADER), [])  # 새 행 추가
            self.assertTrue(pcc.check_ledger(ledger.HEADER, text))  # 행 삭제
            self.assertTrue(pcc.check_ledger(text.replace("512.3", "1.0"), text))  # 행 수정


if __name__ == "__main__":
    unittest.main()


ROOT = Path(__file__).resolve().parents[2]
RUFF = pcc.find_ruff(ROOT)


@unittest.skipIf(RUFF is None, "ruff 미설치")
class PreCommitRuffTest(unittest.TestCase):
    def check(self, path, src):
        return pcc.check_python(path, src.encode(), RUFF, ROOT)

    def test_clean_code_passes(self):
        self.assertEqual(self.check("tools/x.py", "X = 1\n"), [])

    def test_unformatted_code_is_rejected(self):
        errs = self.check("dags/x.py", "X = f(\n    1\n)\n")
        self.assertTrue(any("포맷" in e for e in errs), errs)

    def test_lint_error_is_rejected(self):
        errs = self.check("pipelines/x.py", "import os\n")
        self.assertTrue(any("린트" in e for e in errs), errs)

    def test_other_paths_and_missing_ruff_are_skipped(self):
        self.assertEqual(self.check("web/x.py", "import os\n"), [])
        self.assertEqual(self.check("docs/x.md", "import os\n"), [])
        self.assertEqual(pcc.check_python("tools/x.py", b"import os\n", None, ROOT), [])
