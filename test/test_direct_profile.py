import contextlib
import inspect
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))
import verify_direct_profile as profile


class DirectProfileTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.source = self.root / "source"
        self.source.mkdir()
        subprocess.run(["git", "init", "-q", self.source], check=True)
        (self.source / "fixture.txt").write_text("qualification input\n")
        self.git("add", "fixture.txt")
        self.git("-c", "user.name=Test", "-c", "user.email=test@example.com",
                 "-c", "commit.gpgsign=false", "commit", "-qm", "fixture")
        self.revision = self.git("rev-parse", "HEAD")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", self.source, *args], text=True).strip()

    def test_pinned_source_manifest_and_snapshot(self):
        self.assertEqual(profile.pinned_tree(self.source, self.revision),
                         self.git("rev-parse", "HEAD^{tree}"))
        manifest = self.root / "source.sha256"
        manifest.write_text(profile.source_manifest(self.source))
        snapshot = self.root / "snapshot"
        profile.snapshot(self.source, self.revision, snapshot)
        profile.verify_snapshot(snapshot, manifest)
        (snapshot / "fixture.txt").write_text("different bytes")
        with self.assertRaises(RuntimeError):
            profile.verify_snapshot(snapshot, manifest)

    def test_refuses_wrong_revision_and_dirty_source(self):
        with self.assertRaises(RuntimeError):
            profile.pinned_tree(self.source, "0" * 40)
        (self.source / "fixture.txt").write_text("dirty")
        with self.assertRaises(RuntimeError):
            profile.pinned_tree(self.source, self.revision)

    def test_source_manifest_detects_a_change_hidden_from_git_status(self):
        self.git("update-index", "--assume-unchanged", "fixture.txt")
        (self.source / "fixture.txt").write_text("different bytes\n")
        profile.pinned_tree(self.source, self.revision)
        manifest = self.root / "source.sha256"
        manifest.write_text(profile.source_manifest(self.source, self.revision))
        with self.assertRaises(RuntimeError):
            profile.verify_snapshot(self.source, manifest)

    def test_qualification_requires_its_entry_point_to_match_the_selected_checkout(self):
        args = SimpleNamespace(source=self.source)
        with self.assertRaisesRegex(RuntimeError, "selected source checkout"):
            profile.qualification(args, None, None, {}, {})

    def test_failure_audit_is_never_pass(self):
        path = self.root / "audit.json"
        path.write_text('{"result": "FAIL"}')
        with self.assertRaises(RuntimeError):
            profile.read_pass(path)
        path.write_text('{"result": "PASS"}\n{"result": "PASS"}\n')
        with self.assertRaises(RuntimeError):
            profile.single_record(path)

    def test_missing_or_blocked_audit_is_not_a_qualification_pass(self):
        path = self.root / "audit.json"
        with self.assertRaises(profile.QualificationBlocked):
            profile.read_pass(path)
        path.touch()
        with self.assertRaises(profile.QualificationBlocked):
            profile.read_pass(path)
        path.write_text('{"result": "BLOCKED"}')
        with self.assertRaises(profile.QualificationBlocked):
            profile.read_pass(path)

    def test_subprocess_environment_has_no_connection_or_ci_channels(self):
        variables = {"PATH": "/usr/bin", "LANG": "C", "PGHOST": "unrelated",
                     "GITHUB_ACTIONS": "true", "GITHUB_STEP_SUMMARY": "summary",
                     "GITHUB_ENV": "env", "GITHUB_OUTPUT": "output",
                     "GITHUB_PATH": "path", "GITHUB_STATE": "state", "GH_TOKEN": "fixture"}
        with patch.dict(os.environ, variables, clear=True):
            self.assertEqual(profile.local_environment(),
                             {"PATH": "/usr/bin", "LANG": "C", "PYTHONDONTWRITEBYTECODE": "1"})

    def test_failed_qualification_preserves_checked_failure_report(self):
        run = self.root / "run"
        tool = self.root / "tool"
        tool.touch()
        args = ["verify_direct_profile", "--source", str(self.source),
                "--revision", self.revision, "--postgres-source", str(self.source),
                "--root", str(run), "--pgbouncer", str(tool), "--tlc", str(tool)]
        with (patch.object(sys, "argv", args),
              patch.object(profile, "qualification", side_effect=RuntimeError("private diagnostic")),
              contextlib.redirect_stderr(io.StringIO())):
            self.assertEqual(profile.main(), 1)
        report = json.loads((run / "public/report.json").read_text())
        self.assertEqual(report["result"], "FAIL")
        self.assertEqual(report["manifest_sha256"],
                         profile.digest(run / "public/manifest.json"))
        subprocess.run(["sha256sum", "--strict", "--check", "SHA256SUMS"],
                       cwd=run / "public", stdout=subprocess.DEVNULL, check=True)
        self.assertIn("private diagnostic", (run / "private/failure.txt").read_text())
        self.assertNotIn("private diagnostic", (run / "public/report.json").read_text())


class IssuingLineagePhaseTests(unittest.TestCase):
    """The issuing-lineage suite and its audit as phases of the qualification."""

    SOURCE, POSTGRES, EXTENSION = "c" * 64, "a" * 64, "b" * 64

    def summary(self, **changes):
        result = dict(result="PASS", step="qualification", seeds=[59001, 59002], source_manifest_sha256=self.SOURCE,
                      binaries=[dict(postgres_sha256=self.POSTGRES, extension_sha256=self.EXTENSION)],
                      reads=152, satisfied=88, refused=64, false_satisfied=0, false_diverged=0, eligible_refusals=0,
                      not_as_required=0, limitation_witnesses=dict(reads=48, satisfied_without_commit=32),
                      callers={name: dict(reads=76, satisfied=44, refused=32) for name in ("application", "receipt")},
                      findings=[], gaps=[], inconsistencies=[],
                      groups=[dict(seed=59001, group="siblings", build=dict(configure="--prefix=/private/prefix"))])
        result.update(changes)
        return profile.lineage_summary(result, self.SOURCE,
                                       {"postgres": self.POSTGRES, "pg_txanchor.so": self.EXTENSION})

    def test_the_public_summary_keeps_the_counts_and_leaves_the_reads_private(self):
        summary = self.summary()
        self.assertNotIn("groups", summary)
        self.assertNotIn("/private/prefix", json.dumps(summary))
        self.assertEqual((summary["reads"], summary["satisfied"], summary["refused"]), (152, 88, 64))
        # A limitation witness is reported and decides nothing.
        self.assertEqual(summary["limitation_witnesses"], dict(reads=48, satisfied_without_commit=32))

    def test_the_audit_must_prove_the_configured_inputs_and_outcomes(self):
        other = dict(postgres_sha256="d" * 64, extension_sha256=self.EXTENSION)
        for changes in (dict(source_manifest_sha256="d" * 64), dict(seeds=[59001]), dict(seeds=[59002, 59001]),
                        dict(step="sensitivity"), dict(binaries=[]), dict(binaries=[other]),
                        dict(false_satisfied=1), dict(false_diverged=1), dict(eligible_refusals=1),
                        dict(not_as_required=1), dict(satisfied=0), dict(refused=0),
                        dict(callers={"application": dict(reads=152, satisfied=88, refused=64)}), dict(callers={})):
            with self.subTest(changes=changes), self.assertRaisesRegex(RuntimeError, "issuing lineage audit"):
                self.summary(**changes)

    def test_the_qualification_runs_the_suite_and_its_audit_before_the_models(self):
        source = inspect.getsource(profile.qualification)
        phases = re.findall(r'phase\("([a-z-]+)"', source)
        self.assertEqual(phases[phases.index("fault-timing-audit") + 1:phases.index("shared-core")],
                         ["issuing-lineage", "issuing-lineage-audit"])
        self.assertEqual(len(phases), len(set(phases)))
        self.assertIn('observed_suite("issuing-lineage", "verify_issuing_lineage"', source)
        self.assertIn('"lab/audit_issuing_lineage.py"', source)
        self.assertIn('public / "issuing-lineage-audit.json"', source)
        self.assertIn('"lineage_seeds": LINEAGE_SEEDS', source)

    def test_the_seeds_are_those_of_the_schedule(self):
        import issuing_lineage_schedule
        self.assertEqual(profile.LINEAGE_SEEDS, issuing_lineage_schedule.SEEDS)
        self.assertEqual(profile.LINEAGE_SEEDS, (59001, 59002))


class SharedCorePhaseTests(unittest.TestCase):
    """The shared-core suite and its audit as phases of the qualification."""

    SOURCE, POSTGRES, EXTENSION = "c" * 64, "a" * 64, "b" * 64

    def summary(self, **changes):
        result = dict(result="PASS", source_manifest_sha256=self.SOURCE, findings=[], untrue_results=0,
                      core_disagreements=0,
                      binaries=[dict(postgres_sha256=self.POSTGRES, extension_sha256=self.EXTENSION)],
                      writes={"EXACT": 42, "COMMIT_UNKNOWN": 24}, reads={"SATISFIED": 30, "TOPOLOGY_CHANGED": 28},
                      topology={"SATISFIED": 25}, endpoints_without_proof=20,
                      limitation_witnesses=[dict(case="witness-twin", caller="application")])
        result.update(changes)
        return profile.core_summary(result, self.SOURCE,
                                    {"postgres": self.POSTGRES, "pg_txanchor.so": self.EXTENSION})

    def test_the_public_summary_is_the_report_of_the_audit(self):
        summary = self.summary()
        self.assertEqual(summary["writes"], {"EXACT": 42, "COMMIT_UNKNOWN": 24})
        self.assertEqual(summary["limitation_witnesses"], [dict(case="witness-twin", caller="application")])

    def test_the_audit_must_prove_the_configured_inputs_and_outcomes(self):
        other = dict(postgres_sha256="d" * 64, extension_sha256=self.EXTENSION)
        for changes in (dict(source_manifest_sha256="d" * 64), dict(binaries=[]), dict(binaries=[other]),
                        dict(findings=[dict(code="other-case")]), dict(untrue_results=1), dict(core_disagreements=1),
                        dict(writes={"COMMIT_UNKNOWN": 24}), dict(reads={"TOPOLOGY_CHANGED": 28})):
            with self.subTest(changes=changes), self.assertRaisesRegex(RuntimeError, "shared core audit"):
                self.summary(**changes)

    def test_the_qualification_runs_the_suite_and_its_audit_before_the_models(self):
        source = inspect.getsource(profile.qualification)
        phases = re.findall(r'phase\("([a-z-]+)"', source)
        self.assertEqual(phases[phases.index("issuing-lineage-audit") + 1:phases.index("tlc-model")],
                         ["shared-core", "shared-core-audit"])
        self.assertIn('observed_suite("shared-core", "verify_shared_core"', source)
        self.assertIn('"lab/audit_shared_core.py"', source)
        self.assertIn('public / "shared-core-audit.json"', source)


class DirectProfileWorkflowTests(unittest.TestCase):
    def test_scheduled_qualification_checks_public_files_before_upload(self):
        workflow = (ROOT / ".github/workflows/direct-profile.yml").read_text()
        self.assertIn("schedule:", workflow)
        self.assertIn("workflow_dispatch:", workflow)
        self.assertIn('lab/verify_direct_profile.py', workflow)
        self.assertIn('--revision "$(git rev-parse HEAD)"', workflow)
        self.assertIn(profile.PG_COMMIT, workflow)
        self.assertIn(profile.TLC_SHA256, workflow)
        self.assertIn("sha256sum --strict --check SHA256SUMS", workflow)
        self.assertIn("python3 test/check_public_evidence.py", workflow)
        self.assertIn("steps.public_evidence.outcome == 'success'", workflow)
        self.assertIn("/direct-profile/public/", workflow)
        self.assertNotIn("/direct-profile/private/", workflow)


if __name__ == "__main__":
    unittest.main()
