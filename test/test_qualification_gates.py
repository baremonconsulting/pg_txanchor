import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))
import qualification_scope
import verify_repository


class QualificationScopeTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.source = Path(temporary.name)
        self.git("init", "-q")
        self.file("README.md", "original docs")
        self.file("lab/shared.py", "original helper")
        self.base = self.commit()

    def git(self, *args):
        return subprocess.check_output(
            ["git", "-C", self.source, "-c", "user.name=Test", "-c", "user.email=test@example.com",
             "-c", "commit.gpgsign=false", *args], text=True,
        ).strip()

    def file(self, name, contents):
        path = self.source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(contents + "\n")

    def commit(self):
        self.git("add", "-A")
        self.git("commit", "-qm", "fixture")
        return self.git("rev-parse", "HEAD")

    def select(self, head, *, base=None, event="pull_request"):
        return qualification_scope.selection(self.source, head, self.base if base is None else base, event)

    def test_documentation_and_data_evidence_can_skip_the_full_suite(self):
        self.file("README.md", "revised docs")
        self.file("docs/guide.md", "guide")
        self.file("evidence/summary.json", "{}")
        result = self.select(self.commit())
        self.assertFalse(result["full_required"])
        self.assertEqual(result["changed_files"], 3)
        self.assertEqual(result["reason"], "documentation-only")

    def test_technical_and_unknown_files_require_the_full_suite(self):
        old = self.base
        for path in ("src/extension.c", "sql/update.sql", "lab/shared.py", "test/suite.py",
                     "model/Model.tla", ".github/workflows/ci.yml", "Makefile",
                     "evidence/reproduction.py", "new/unknown"):
            with self.subTest(path=path):
                self.file(path, "changed")
                head = self.commit()
                self.assertTrue(self.select(head, base=old)["full_required"])
                old = head

    def test_rename_or_delete_of_a_technical_file_is_not_documentation_only(self):
        self.git("mv", "lab/shared.py", "lab/TXA-3.md")
        self.assertTrue(self.select(self.commit())["full_required"])
        self.file("lab/another.py", "helper")
        old = self.commit()
        (self.source / "lab/another.py").unlink()
        self.assertTrue(self.select(self.commit(), base=old)["full_required"])

    def test_documentation_mode_changes_require_qualification(self):
        (self.source / "README.md").chmod(0o755)
        self.assertTrue(self.select(self.commit())["full_required"])

    def test_manual_schedule_and_missing_comparison_require_the_full_suite(self):
        for event in ("schedule", "workflow_dispatch"):
            self.assertTrue(self.select(self.base, event=event)["full_required"])
        for base in ("", "0" * 40, "1" * 40):
            self.assertTrue(self.select(self.base, base=base)["full_required"])

    def test_wrong_or_dirty_source_cannot_produce_a_plan(self):
        with self.assertRaises(RuntimeError):
            self.select("0" * 40)
        self.file("README.md", "dirty")
        with self.assertRaises(RuntimeError):
            self.select(self.base)

    def test_preflight_refuses_ignored_cache_and_hidden_untracked_files(self):
        self.file(".gitignore", "*.pyc")
        head = self.commit()
        verify_repository.clean_tree(self.source, head)
        self.file("lab/old.pyc", "stale cache")
        with self.assertRaises(verify_repository.VerificationBlocked):
            verify_repository.clean_tree(self.source, head)
        (self.source / "lab/old.pyc").unlink()
        self.git("config", "status.showUntrackedFiles", "no")
        self.file("lab/extra.py", "untracked module")
        with self.assertRaises(verify_repository.VerificationBlocked):
            verify_repository.clean_tree(self.source, head)

    def test_preflight_refuses_executable_mode_hidden_from_git_status(self):
        self.git("config", "core.filemode", "false")
        self.git("update-index", "--assume-unchanged", "lab/shared.py")
        (self.source / "lab/shared.py").chmod(0o755)
        with self.assertRaises(RuntimeError):
            verify_repository.clean_tree(self.source, self.base)


class QualificationDecisionTests(unittest.TestCase):
    def test_workflow_always_produces_a_decision(self):
        workflow = (ROOT / ".github/workflows/direct-profile.yml").read_text()
        self.assertNotIn("paths:", workflow)
        self.assertIn("fetch-depth: 0", workflow)
        self.assertIn("needs: [plan, qualify-direct-profile]", workflow)
        self.assertIn("if: ${{ always() }}", workflow)
        self.assertIn("if: ${{ needs.plan.outputs.full_required == 'true' }}", workflow)
        self.assertNotIn("continue-on-error", workflow)
        script = workflow.split("      - name: Determine the direct-profile result\n", 1)[1]
        script = "\n".join(line[10:] for line in script.split("        run: |\n", 1)[1].splitlines())
        for plan in ("success", "failure", "cancelled", "skipped"):
            for full in ("true", "false", "", "unexpected"):
                for qualification in ("success", "failure", "cancelled", "skipped"):
                    with self.subTest(plan=plan, full=full, qualification=qualification):
                        env = dict(os.environ, PLAN_RESULT=plan, FULL_REQUIRED=full,
                                   QUALIFICATION_RESULT=qualification)
                        result = subprocess.run(["bash", "-e", "-c", script], env=env, capture_output=True)
                        allowed = (plan, full, qualification) in {
                            ("success", "true", "success"), ("success", "false", "skipped")}
                        self.assertEqual(allowed, result.returncode == 0)

    def test_repository_report_is_checked_before_upload(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        self.assertIn("python3 -B lab/verify_repository.py", workflow)
        self.assertIn("steps.repository_verification.outcome != 'skipped'", workflow)
        self.assertIn("sha256sum --strict --check SHA256SUMS", workflow)
        self.assertIn("steps.repository_public_evidence.outcome == 'success'", workflow)
        self.assertIn("path: ${{ env.TXA_REPOSITORY_ROOT }}/", workflow)


class RepositoryGateTests(unittest.TestCase):
    def test_a_failed_or_skipped_required_test_cannot_qualify(self):
        for name, body, expected in (
                ("pass", "self.assertTrue(VALUE)", None),
                ("fail", "self.assertTrue(False)", RuntimeError),
                ("skip", "self.skipTest('missing required input')", verify_repository.VerificationBlocked)):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "test").mkdir()
                (root / "gate_fixture_package").mkdir()
                (root / "gate_fixture_package/__init__.py").write_text("VALUE = True\n")
                (root / "test" / f"test_gate_fixture_{name}.py").write_text(
                    "import unittest\nfrom gate_fixture_package import VALUE\nclass Case(unittest.TestCase):\n"
                    f"    def test_value(self):\n        {body}\n")
                report = {}
                with contextlib.redirect_stderr(io.StringIO()):
                    if expected is None:
                        verify_repository.repository_tests(root, report, verify_repository.local_environment())
                    else:
                        with self.assertRaises(expected):
                            verify_repository.repository_tests(root, report, verify_repository.local_environment())
                self.assertEqual(report["tests"]["total"], 1)
                self.assertEqual(report["tests"]["skipped"], int(name == "skip"))
                self.assertEqual(report["tests"]["failures"], int(name == "fail"))

    def test_failed_preflight_retains_a_checksummed_report(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "verification"
            args = ["verify_repository", "--revision", "0" * 40, "--root", str(root)]
            with (patch.object(sys, "argv", args),
                  patch.object(verify_repository, "qualification", side_effect=RuntimeError("fixture failure"))):
                self.assertEqual(verify_repository.main(), 1)
            report = json.loads((root / "report.json").read_text())
            self.assertEqual(report["result"], "FAIL")
            subprocess.run(["sha256sum", "--strict", "--check", "SHA256SUMS"],
                           cwd=root, check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    unittest.main()
