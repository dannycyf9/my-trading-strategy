"""Exercise the handoff in a disposable Git repository. No real model calls."""
from pathlib import Path
import json
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import agent_review as ar


class AgentReviewTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.repo = Path(tmp.name).resolve()
        root = patch.object(ar, "ROOT", self.repo)
        root.start()
        self.addCleanup(root.stop)
        ar.git("init", "-q")
        (self.repo / ".gitignore").write_text("review/\n.env\nstate/\n")
        (self.repo / ".env").write_text("DO_NOT_SEND")
        for name in ("AGENTS.md", "README.md", "TRADING_SYSTEM_DESIGN.md"):
            (self.repo / name).write_text("trusted\n")
        self.base = self.commit("initial")
        self.head = self.commit("code")
        self.task = ar.task_dir("fixture")
        ar.init(self.task, self.base, "antigravity")
        self.handoff = self.task / "HANDOFF.md"
        self.handoff.write_text("objective and tests\n" + ar.PRIVATE + "\nPRIVATE_NOT_FOR_MODEL")
        self.answer = dict(base=self.base, head=self.head, verdict="PASS",
                           evidence="static", limitations="no runtime verification", findings=[])

    def commit(self, text):
        (self.repo / "example.py").write_text("# " + text + "\n")
        ar.git("add", "--all")
        ar.git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
               "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", "commit", "-qm", text)
        return ar.git("rev-parse", "HEAD").decode().strip()

    def test_preview_does_not_invoke_or_write_report(self):
        with patch.object(ar, "invoke") as model:
            self.assertIn("example.py", ar.run(self.task, self.head))
            model.assert_not_called()
        self.assertFalse(list(self.task.glob("r*-*")))
        self.assertRaises(FileExistsError, ar.init, self.task, self.base, "antigravity")
        self.assertRaises(ValueError, ar.task_dir, "../state")

    def test_snapshot_redaction_and_repeat_review(self):
        old = self.head
        (self.repo / "AGENTS.md").write_text("candidate\n")
        self.head = self.commit("fixed")
        self.answer["head"] = self.head

        def fake(snap, prompt):
            self.assertNotIn("PRIVATE_NOT_FOR_MODEL", prompt)
            self.assertIn("objective and tests", prompt)
            self.assertFalse((snap / ".env").exists())
            self.assertFalse((snap / ".git").exists())
            self.assertEqual((snap / "AGENTS.md").read_text(), "trusted\n")
            self.assertEqual((snap / "candidate-AGENTS.md").read_text(), "candidate\n")
            self.assertIn("-# initial", (snap / "changes.patch").read_text())
            self.assertIn("-# code", (snap / "previous.patch").read_text())
            return self.answer

        with patch.object(ar, "invoke", side_effect=fake) as model:
            out = Path(ar.run(self.task, self.head, old, send=True))
            self.assertIn(self.head, out.read_text())
            self.assertEqual((out.parent / "status").read_text().strip(), "PASS")
            self.assertRaises(ValueError, ar.run, self.task, self.head, old, True)
            model.assert_called_once()

    def test_version_drift_during_review(self):
        def fake(*args):
            self.commit("later")
            return self.answer
        with patch.object(ar, "invoke", side_effect=fake):
            self.assertRaisesRegex(ValueError, "STALE", ar.run, self.task, self.head, send=True)
        self.assertEqual(next(self.task.glob("*/status")).read_text().strip(), "STALE")
        self.assertFalse(list(self.task.glob("*/report.md")))

    def test_data_and_unauthorized_edits_are_blocked(self):
        with patch.object(ar, "invoke") as model:
            (self.repo / "untracked.py").write_text("# pending")
            self.assertRaisesRegex(ValueError, "STALE", ar.run, self.task, self.head, send=True)
            (self.repo / "private.csv").write_text("sensitive")
            head = self.commit("extra files")
            self.assertRaisesRegex(ValueError, "路径", ar.run, self.task, head, send=True)
            model.assert_not_called()

    def test_bad_task_or_private_content_never_sent(self):
        with patch.object(ar, "invoke") as model:
            for text in ("no boundary", ar.BRIEF, "api_key='" + "a"*28 + "'\n" + ar.PRIVATE):
                self.handoff.write_text(text)
                self.assertRaises(ValueError, ar.run, self.task, self.head, send=True)
            (self.task / "task.json").write_text(json.dumps(dict(base=self.base, author="codex")))
            self.assertRaisesRegex(ValueError, "另一方", ar.run, self.task, self.head, send=True)
            model.assert_not_called()

    def test_mismatch_and_inconsistent_verdict(self):
        issue = dict(id="X", severity="P0", file_line="example.py:1", trigger="t", cause="c",
                     fix="f", regression="r")
        for invalid in (dict(head=self.base), dict(evidence=""), dict(findings=[issue]), dict(verdict="")):
            self.assertRaises(ValueError, ar.render, {**self.answer, **invalid}, self.base, self.head)
        self.answer.update(verdict="CHANGES_REQUESTED", findings=[issue])
        self.assertIn("example.py:1", ar.render(self.answer, self.base, self.head))

    def test_verdict_matrix(self):
        issue = dict(id="X", file_line="example.py:1", trigger="t", cause="c", fix="f", regression="r")
        for levels, expected in (
            ([], "PASS"), (["P2"], "PASS_WITH_NOTES"), (["P2", "P2"], "PASS_WITH_NOTES"),
            (["P1"], "CHANGES_REQUESTED"), (["P0", "P2"], "CHANGES_REQUESTED"),
        ):
            findings = [dict(issue, id=str(i), severity=s) for i, s in enumerate(levels)]
            for verdict in ("PASS", "PASS_WITH_NOTES", "CHANGES_REQUESTED", "BLOCKED"):
                with self.subTest(levels=levels, verdict=verdict):
                    data = dict(self.answer, verdict=verdict, findings=findings)
                    if verdict in (expected, "BLOCKED"):
                        self.assertIn("# " + verdict, ar.render(data, self.base, self.head))
                    else:
                        self.assertRaisesRegex(ValueError, "结论与发现冲突", ar.render, data, self.base, self.head)

    def test_no_report_on_contradiction(self):
        with patch.object(ar, "invoke", return_value=dict(self.answer, verdict="PASS_WITH_NOTES")):
            self.assertRaisesRegex(ValueError, "结论与发现冲突", ar.run, self.task, self.head, send=True)
        self.assertEqual(next(self.task.glob("*/status")).read_text().strip(), "BLOCKED")
        self.assertFalse(list(self.task.glob("*/report.md")))

    def test_nightwatch_secret_never_sent_or_echoed(self):
        token = "nw_" + "a1-B" * 8
        token_dash = "nw_" + "abc-defg"
        token_num = "nw_" + "live_12345678"
        token_long = "nw_" + "a" * 20
        assignment = "export YEHANGSHE_API_KEY=" + "Z"*24
        with patch.object(ar, "invoke") as model:
            for value in (token, token_dash, token_num, token_long, assignment):
                self.handoff.write_text(value + "\n" + ar.PRIVATE)
                with self.assertRaisesRegex(ValueError, "敏感") as error:
                    ar.run(self.task, self.head, send=True)
                self.assertNotIn(value, str(error.exception))
            self.handoff.write_text("public brief\n" + ar.PRIVATE)
            self.head = self.commit(token)
            self.assertRaisesRegex(ValueError, "敏感", ar.run, self.task, self.head, send=True)
            model.assert_not_called()
        for safe_text in ('get_secret("YEHANGSHE_API_KEY")', "nw_ws_market", "nw_client_mock"):
            self.assertEqual(ar.checked(safe_text, "code"), safe_text)

    def test_duplicate_report_check_uses_full_sha_when_scope_present(self):
        colliding_other_head = self.head[:10] + ("0" if self.head[-1] != "0" else "1") * 30
        prior = self.task / f"r01-{self.head[:10]}"
        prior.mkdir()
        (prior / "report.md").write_text("# PASS\n")
        (prior / "scope.json").write_text(json.dumps({"base": self.base, "head": colliding_other_head}) + "\n")
        with patch.object(ar, "invoke", return_value=self.answer):
            out = Path(ar.run(self.task, self.head, send=True))
        self.assertEqual(out.parent.name, f"r02-{self.head[:10]}")
        with patch.object(ar, "invoke") as model:
            self.assertRaisesRegex(ValueError, "已有报告", ar.run, self.task, self.head, send=True)
            model.assert_not_called()

    def test_duplicate_report_check_falls_back_on_invalid_scope_head(self):
        prior = self.task / f"r01-{self.head[:10]}"
        prior.mkdir()
        (prior / "report.md").write_text("# PASS\n")
        for bad_head in ("", self.head[:10], "not-a-sha"):
            with self.subTest(bad_head=bad_head):
                (prior / "scope.json").write_text(json.dumps({"base": self.base, "head": bad_head}) + "\n")
                with patch.object(ar, "invoke") as model:
                    self.assertRaisesRegex(ValueError, "已有报告", ar.run, self.task, self.head, send=True)
                    model.assert_not_called()

    def test_sparse_round_numbers(self):
        for name in ("r01-0123456789", "r03-" + self.head[:10], "r-old"):
            (self.task / name).mkdir()
        with patch.object(ar, "invoke", return_value=self.answer):
            report = Path(ar.run(self.task, self.head, send=True))
        self.assertEqual(report.parent.name, "r04-" + self.head[:10])

    def test_cli_failure_classification(self):
        for stderr, code in (("401 Unauthorized", "AUTH"), ("usage limit", "QUOTA"),
                             ("sandbox failure", "SANDBOX"), ("DNS error", "NETWORK"),
                             ("other", "CLI_ERROR")):
            err = subprocess.CalledProcessError(2, "stub", stderr=stderr + " PRIVATE_TEST")
            message = str(ar.cli_failure(err))
            self.assertTrue(message.startswith(code))
            self.assertNotIn("PRIVATE_TEST", message)
        self.assertIn("TIMEOUT", str(ar.cli_failure(subprocess.TimeoutExpired("stub", 900))))

    def test_cli_error_diagnostic_is_safe_and_single_attempt(self):
        real_run = subprocess.run
        attempts = []

        def stub(cmd, **kwargs):
            if cmd[0] == "git":
                return real_run(cmd, **kwargs)
            attempts.append(cmd)
            self.assertEqual(kwargs["stderr"], subprocess.PIPE)
            raise subprocess.CalledProcessError(1, cmd, stderr="429 Too many requests PRIVATE_TEST")

        with patch.object(ar.subprocess, "run", side_effect=stub), patch.dict(ar.os.environ, {"CODEX_THREAD_ID": ""}):
            with self.assertRaisesRegex(ar.CliFailure, "QUOTA") as error:
                ar.run(self.task, self.head, send=True)
        self.assertEqual(len(attempts), 1)
        diag = next(self.task.glob("*/diagnostic.txt"))
        self.assertEqual(diag.read_text().strip(), str(error.exception))
        self.assertNotIn("PRIVATE_TEST", diag.read_text())
        self.assertEqual((diag.parent / "status").read_text().strip(), "BLOCKED")
        self.assertFalse((diag.parent / "report.md").exists())

    def test_timeout_has_no_pass_or_retry(self):
        with patch.object(ar, "invoke", side_effect=subprocess.TimeoutExpired("stub", 1)) as model:
            self.assertRaises(subprocess.TimeoutExpired, ar.run, self.task, self.head, send=True)
            model.assert_called_once()
        self.assertEqual(next(self.task.glob("*/status")).read_text().strip(), "BLOCKED")
        self.assertFalse(list(self.task.glob("*/report.md")))

    def test_cli_contract_uses_read_only_and_final_file(self):
        snap = self.repo / "snapshot"
        snap.mkdir()

        def stub(cmd, **kwargs):
            self.assertEqual(cmd[cmd.index("--sandbox")+1], "read-only")
            self.assertEqual(cmd[cmd.index("-c")+1], 'web_search="disabled"')
            self.assertNotIn("--search", cmd)
            self.assertIn("--ephemeral", cmd)
            self.assertEqual(kwargs["cwd"], snap)
            self.assertNotIn("YEHANGSHE_API_KEY", kwargs["env"])
            self.assertEqual(kwargs["input"], "task")
            Path(cmd[cmd.index("-o")+1]).write_text(json.dumps(self.answer))
        with patch.object(ar.subprocess, "run", side_effect=stub), patch.dict(
                ar.os.environ, {"CODEX_THREAD_ID": "", "YEHANGSHE_API_KEY": "test"}):
            self.assertEqual(ar.invoke(snap, "task"), self.answer)
        with patch.dict(ar.os.environ, {"CODEX_THREAD_ID": "existing"}):
            self.assertRaisesRegex(ValueError, "递归", ar.invoke, snap, "task")
