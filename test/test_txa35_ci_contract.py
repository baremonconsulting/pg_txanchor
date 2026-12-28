import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PINNED = "5c839a2a08b9b87a349be97371fac6c5a2873b10"
UPLOAD_ARTIFACT_V7 = "cf430e030ddbb5b0abf93d22962f4752f3646cd9"


class ServerLogScanWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")

    def test_server_logs_are_scanned_after_each_matrix(self):
        scans = [match.start() for match in re.finditer(r"python3 lab/scan_server_logs\.py", self.ci)]
        self.assertEqual(8, len(scans))
        runners = ("./lab/verify_exact_capture.sh", "./lab/verify_report_capture.sh",
                   "./lab/verify_replay.sh", "lab/verify_report_client.py", "./lab/verify_lineage.sh",
                   "lab/verify_history_cache.py", "lab/verify_negotiation.py", "lab/verify_shared_core.py")
        self.assertLess(self.ci.index("lab/verify_call_cache.py"),
                        self.ci.index("lab/verify_history_cache.py"))
        for runner, scan in zip(runners, scans):
            self.assertLess(self.ci.index(runner), scan)
        for scan, runner in zip(scans, runners[1:]):
            self.assertLess(scan, self.ci.index(runner))
        self.assertLess(scans[1], self.ci.index("make installcheck"))
        # The lab servers keep writing until they stop, so the third scan follows the stop.
        self.assertLess(self.ci.index("./lab/stop_lab.sh"), scans[2])
        self.assertIn("if: always() && steps.lab.outcome != 'skipped'", self.ci)
        self.assertEqual(8, self.ci.count("--known-issues lab/known_server_log_issues.json"))
        self.assertEqual(8, self.ci.count('--pg-ref "$PG_TAG"'))

    def test_lab_evidence_is_uploaded_with_complete_server_logs(self):
        upload = self.ci.index("name: pg-txanchor-lab-evidence")
        self.assertLess(self.ci.index("./lab/stop_lab.sh"), upload)
        self.assertLess(self.ci.index('--label "PGXS regression, replay proof and lab shutdown"'), upload)

    def test_piped_steps_fail_when_any_command_fails(self):
        # Without an explicit shell, a run step uses "bash -e" without pipefail, so a
        # failure before "| tee" would leave the step green.
        def script(step):
            if "run: |" not in step:
                return ""
            lines = step.split("run: |", 1)[1].splitlines()
            return "\n".join(line for line in lines if not line.lstrip().startswith("#"))

        steps = re.split(r"(?m)^      - ", self.ci)[1:]
        pipe = re.compile(r"(?m)(?:^[ \t]*|[^|\s][ \t]*)\|&?(?:[ \t]|$)")
        piped = {step.splitlines()[0]: step for step in steps if pipe.search(script(step))}
        self.assertIn("name: Run PGXS regression and physical replay proof", piped)
        self.assertIn("name: Run TXA-3 lineage matrix", piped)
        for name, step in piped.items():
            self.assertRegex(step, r"(?m)^        shell: bash$", name)

    def test_txa3_evidence_is_scanned_and_checked_after_a_cancelled_matrix(self):
        # A cancelled matrix must still be scanned and report the missing audit.
        condition = "if: always() && steps.lineage.outcome != 'skipped'"
        scan = self.ci.index('--label "TXA-3 lineage matrix"')
        upload = self.ci.index("name: pg-txanchor-lineage-evidence")
        self.assertEqual(2, self.ci.count(condition))
        self.assertLess(self.ci.rindex(condition, 0, scan), scan)
        self.assertLess(scan, self.ci.rindex(condition, 0, upload))
        self.assertIn("steps.lineage_public_evidence.outcome == 'success'", self.ci)
        self.assertNotIn("steps.lineage.outcome == 'success'", self.ci)

    def test_txa52_check_evidence_is_scanned_and_uploaded(self):
        # TXA-52: a check stops at the first wrong result, so its logs matter most then.
        condition = "if: always() && steps.txa52_checks.outcome != 'skipped'"
        scan = self.ci.index('--label "TXA-52 checks"')
        upload = self.ci.index("name: pg-txanchor-txa52-evidence")
        self.assertEqual(2, self.ci.count(condition))
        self.assertLess(self.ci.index("./lab/verify_lineage.sh"), self.ci.index("lab/verify_call_cache.py"))
        self.assertLess(self.ci.index("lab/verify_history_cache.py"), scan)
        self.assertLess(scan, upload)

    def test_the_shared_core_evidence_is_audited_scanned_and_uploaded_without_credentials(self):
        # TXA-61: both callers of the protected cycle against replaced sessions and backends.
        condition = "if: always() && steps.txa61_checks.outcome != 'skipped'"
        suite, audit = self.ci.index("lab/verify_shared_core.py"), self.ci.index("lab/audit_shared_core.py")
        scan, upload = self.ci.index('--label "TXA-61 checks"'), self.ci.index("name: pg-txanchor-txa61-evidence")
        self.assertEqual(sorted((suite, audit, scan, upload)), [suite, audit, scan, upload])
        self.assertEqual(2, self.ci.count(condition))
        for variable in ("TXA61_ROOT", "TXA61_MANIFEST"):
            self.assertIn(f'echo "{variable}=$RUNNER_TEMP/', self.ci)
        section = self.ci[upload:].split("\n      - name:", 1)[0]
        self.assertEqual(["${{ env.TXA61_ROOT }}/*/*.jsonl", "${{ env.TXA61_ROOT }}/*/*.log",
                          "${{ env.TXA61_ROOT }}/*.json"], re.findall(r"(?m)^ {12}(\S.*)$", section))
        # Two parts with a block of ports each, behind the blocks of every other suite.
        ports = [int(port) for port in re.findall(r"--port ([0-9]+)", self.ci)]
        self.assertEqual(16500, max(ports))
        self.assertLessEqual(24, 16500 - sorted(ports)[-2])
        # The servers log every statement of the cases, but not the ones that create the logins.
        cases = (ROOT / "lab/shared_core_cases.py").read_text(encoding="utf-8")
        self.assertEqual(1, cases.count('log_statement="all"'))
        self.assertIn('self.reload(node, log_statement="all")', cases.split("def init_writer", 1)[1][:500])

    def test_txa3_only_checked_summaries_are_uploaded(self):
        self.assertIn('> "$RUNNER_TEMP/txa3-lineage-run.log" 2>&1', self.ci)
        self.assertIn("python3 test/check_public_evidence.py \"${files[@]}\"", self.ci)
        upload = self.ci.index("name: pg-txanchor-lineage-evidence")
        section = self.ci[upload:].split("\n      - name:", 1)[0]
        self.assertIn("path: ${{ env.TXA3_PUBLIC }}/", section)
        self.assertNotIn("TXA3_ROOT", section)
        self.assertNotIn("*.log", section)
        self.assertNotIn("*.jsonl", section)

    def test_artifact_uploads_use_the_node24_release(self):
        uses = re.findall(r"(?m)^[ \t]+uses: actions/upload-artifact@([0-9a-f]{40})[ \t]+# (v\d+)$", self.ci)
        self.assertEqual([(UPLOAD_ARTIFACT_V7, "v7")] * 6, uses)
        self.assertNotIn("upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02", self.ci)

    def test_rel_19_stable_runs_as_a_separate_non_blocking_job(self):
        self.assertRegex(self.ci, rf"pg_ref: REL_19_0\s+pg_commit: {PINNED}\s+early_warning: false")
        self.assertRegex(self.ci, r'pg_ref: REL_19_STABLE\s+pg_commit: ""\s+early_warning: true')
        # Non-blocking for pushes and pull requests; a failed weekly or manual run fails,
        # so GitHub reports it.
        self.assertIn(
            "continue-on-error: ${{ matrix.early_warning && "
            "(github.event_name == 'push' || github.event_name == 'pull_request') }}",
            self.ci,
        )
        self.assertIn("fail-fast: false", self.ci)
        self.assertRegex(self.ci, r"(?m)^  schedule:\n    - cron: ")
        self.assertIn("artifact_suffix", self.ci)


class BuildStepSourceCommitTests(unittest.TestCase):
    """The build step checks the pinned commit or names the commit of an early-warning build."""

    def branch(self):
        ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        step = ci.split("      - name: Build PostgreSQL 19\n", 1)[1].split("\n      - name: ", 1)[0]
        lines = [line[10:] for line in step.split("        run: |\n", 1)[1].splitlines()]
        start = next(i for i, line in enumerate(lines) if line.startswith("pg_head="))
        return "\n".join(lines[start:lines.index("fi", start) + 1]) + "\n"

    def run_branch(self, pg_source_commit):
        with tempfile.TemporaryDirectory() as directory:
            tmp = Path(directory)
            source = tmp / "postgresql-19"
            source.mkdir()

            def git(*args):
                return subprocess.run(
                ["git", "-C", str(source), "-c", "user.name=t", "-c", "user.email=t@example.com",
                     "-c", "commit.gpgsign=false", *args],
                    check=True, capture_output=True, text=True,
                ).stdout.strip()

            git("init", "-q")
            (source / "README").write_text("fixture\n", encoding="utf-8")
            git("add", "README")
            git("commit", "-q", "-m", "fixture")
            head = git("rev-parse", "HEAD")
            github_env, summary = tmp / "github-env", tmp / "summary.md"
            github_env.touch()
            summary.touch()
            env = dict(os.environ, PG_SRC=str(source), PG_TAG="REL_19_STABLE", GITHUB_ENV=str(github_env),
                       GITHUB_STEP_SUMMARY=str(summary),
                       PG_SOURCE_COMMIT=head if pg_source_commit == "HEAD" else pg_source_commit)
            # A run step without an explicit shell runs as "bash -e".
            result = subprocess.run(["bash", "-e", "-c", self.branch()], env=env, capture_output=True,
                                    text=True, check=False)
            return result, head, github_env.read_text(encoding="utf-8"), summary.read_text(encoding="utf-8")

    def test_pinned_build_fails_on_another_commit(self):
        result, _, github_env, _ = self.run_branch("0" * 40)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", github_env)

    def test_pinned_build_at_its_commit_names_no_early_warning_commit(self):
        result, _, github_env, summary = self.run_branch("HEAD")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual("", github_env)
        self.assertEqual("", summary)

    def test_early_warning_build_names_its_commit_for_the_txa3_matrix(self):
        result, head, github_env, summary = self.run_branch("")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(f"TXA3_PG_COMMIT={head}\n", github_env)
        self.assertIn(f"PostgreSQL REL_19_STABLE at {head}: early warning, not release evidence", summary)


class LineagePinTests(unittest.TestCase):
    def start(self, override):
        with tempfile.TemporaryDirectory() as directory:
            tmp = Path(directory)
            source = tmp / "postgresql"
            source.mkdir()

            def git(*args):
                return subprocess.run(
            ["git", "-C", str(source), "-c", "user.name=t", "-c", "user.email=t@example.com",
                     "-c", "commit.gpgsign=false", *args],
                    check=True, capture_output=True, text=True,
                ).stdout.strip()

            git("init", "-q")
            (source / "README").write_text("fixture\n", encoding="utf-8")
            git("add", "README")
            git("commit", "-q", "-m", "fixture")
            head = git("rev-parse", "HEAD")
            pg_config = tmp / "pg_config"
            pg_config.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
            pg_config.chmod(0o755)
            root = tmp / "txa3"
            env = dict(os.environ, PG_CONFIG=str(pg_config), TXA3_PG_SRC=str(source), TXA3_ROOT=str(root))
            env.pop("TXA3_PG_COMMIT", None)
            if override is not None:
                env["TXA3_PG_COMMIT"] = head if override == "HEAD" else override
            result = subprocess.run(
                [str(ROOT / "lab/verify_lineage.sh")], env=env, capture_output=True, text=True, check=False
            )
            return result, root.exists()

    def test_default_run_requires_the_pinned_rel_19_0_commit(self):
        result, started = self.start(None)
        self.assertNotEqual(0, result.returncode)
        self.assertFalse(started)

    def test_explicit_commit_lets_an_early_warning_run_start(self):
        result, started = self.start("HEAD")
        self.assertTrue(started, result.stdout + result.stderr)

    def test_explicit_commit_must_match_the_source_head(self):
        result, started = self.start("0" * 40)
        self.assertNotEqual(0, result.returncode)
        self.assertFalse(started)


if __name__ == "__main__":
    unittest.main()
