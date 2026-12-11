import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SCANNER = ROOT / "lab" / "scan_server_logs.py"
KNOWN = ROOT / "lab" / "known_server_log_issues.json"

CLEAN = (
    "2026-12-11 16:59:21.478 UTC [2032280] LOG:  checkpoint starting: end-of-recovery fast wait\n"
    "2026-12-11 16:59:21.492 UTC [2032280] LOG:  database system is ready to accept connections\n"
)
KNOWN_TRAP = (
    'TRAP: failed Assert("TransactionIdPrecedesOrEquals(TransactionXmin, RecentXmin)"), '
    'File: "/build/postgresql-19/src/backend/storage/ipc/procarray.c", Line: 2071, PID: 4242\n'
)
# The same assertion in GetSnapshotData() is a different site and not the known race.
SAME_ASSERT_OTHER_SITE = KNOWN_TRAP.replace("Line: 2071", "Line: 2446")
OTHER_TRAP = 'TRAP: failed Assert("AllocBlockIsValid(block)"), File: "aset.c", Line: 1197, PID: 4243\n'
PANIC = (
    "2026-12-11 17:00:00.000 UTC [4244] PANIC:  could not write to file "
    '"pg_wal/xlogtemp.4244": No space left on device\n'
)


class ScanServerLogsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.env = {
            key: value
            for key, value in os.environ.items()
            if key not in ("GITHUB_ACTIONS", "GITHUB_STEP_SUMMARY")
        }

    def tearDown(self):
        self.tmp.cleanup()

    def write(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return path

    def scan(self, *roots, pg_ref="REL_19_0", env=None):
        command = [sys.executable, str(SCANNER), "--known-issues", str(KNOWN), "--pg-ref", pg_ref]
        command += [str(root) for root in (roots or (self.root,))]
        return subprocess.run(
            command, capture_output=True, text=True, env=env or self.env, check=False
        )

    def test_clean_server_logs_pass(self):
        self.write("evidence/primary.log", CLEAN)
        result = self.scan()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("scanned 1 log file", result.stdout)
        self.assertIn("0 known, 0 unknown", result.stdout)

    def test_unknown_assertion_failure_fails_with_its_location(self):
        log = self.write("matrix/s1/writer.log", CLEAN + OTHER_TRAP)
        result = self.scan()
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"{log}:3: UNKNOWN: TRAP: failed Assert", result.stdout)

    def test_panic_fails(self):
        self.write("evidence/standby.log", CLEAN + PANIC)
        result = self.scan()
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("UNKNOWN: 2026-12-11 17:00:00.000 UTC [4244] PANIC:  could not write", result.stdout)

    def test_known_upstream_issue_is_reported_and_allowed_on_rel_19_0(self):
        self.write("matrix/s41033/identical-writer.log", CLEAN + KNOWN_TRAP)
        result = self.scan(pg_ref="REL_19_0")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("KNOWN pg19.0-end-of-recovery-snapshot-assert", result.stdout)
        self.assertIn("5fb01666854eca0af6b689b2149e9a03b0c437e6", result.stdout)
        self.assertIn("1 known, 0 unknown", result.stdout)

    def test_known_issue_requires_its_assertion_site(self):
        self.write("matrix/s41033/identical-writer.log", CLEAN + SAME_ASSERT_OTHER_SITE)
        result = self.scan(pg_ref="REL_19_0")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("0 known, 1 unknown", result.stdout)

    def test_invalid_known_issue_pattern_is_an_error(self):
        self.write("primary.log", CLEAN)
        broken = self.write("known.json", json.dumps({"issues": [{
            "id": "x", "pattern": "^TRAP: (", "pg_refs": ["REL_19_0"], "summary": "s",
            "upstream_fix": "https://github.com/postgres/postgres/commit/" + "0" * 40}]}))
        result = subprocess.run(
            [sys.executable, str(SCANNER), "--known-issues", str(broken), "--pg-ref", "REL_19_0", str(self.root)],
            capture_output=True, text=True, env=self.env, check=False,
        )
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn("cannot read known issues: invalid pattern in x", result.stderr)

    def test_known_issue_fails_on_a_ref_that_contains_the_fix(self):
        self.write("matrix/s41033/identical-writer.log", CLEAN + KNOWN_TRAP)
        result = self.scan(pg_ref="REL_19_STABLE")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("UNKNOWN: TRAP", result.stdout)

    def test_known_issue_does_not_hide_an_unknown_failure(self):
        self.write("a.log", KNOWN_TRAP)
        self.write("b.log", OTHER_TRAP)
        result = self.scan()
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("1 known, 1 unknown", result.stdout)

    def test_mentions_outside_the_failure_positions_are_ignored(self):
        self.write(
            "primary.log",
            CLEAN
            + "2026-12-11 17:00:00.000 UTC [7] STATEMENT:  SELECT 'TRAP: failed Assert(\"x\")'\n"
            + "2026-12-11 17:00:00.000 UTC [7] LOG:  a message that mentions PANIC: once\n",
        )
        result = self.scan()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_only_log_files_are_scanned(self):
        self.write("primary.log", CLEAN)
        self.write("commands.jsonl", OTHER_TRAP)
        result = self.scan()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_symlinked_log_files_are_not_followed(self):
        outside = tempfile.TemporaryDirectory()
        self.addCleanup(outside.cleanup)
        target = Path(outside.name) / "other.log"
        target.write_text(OTHER_TRAP, encoding="utf-8")
        self.write("primary.log", CLEAN)
        (self.root / "linked.log").symlink_to(target)
        result = self.scan()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_missing_root_is_an_error(self):
        result = self.scan(self.root / "missing")
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn("not a directory", result.stderr)

    def test_no_log_files_is_an_error(self):
        self.write("evidence/result.json", "{}\n")
        result = self.scan()
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn("no server log files", result.stderr)

    def test_unreadable_known_issues_file_is_an_error(self):
        self.write("primary.log", CLEAN)
        broken = self.write("known.json", "{")
        result = subprocess.run(
            [sys.executable, str(SCANNER), "--known-issues", str(broken), "--pg-ref", "REL_19_0", str(self.root)],
            capture_output=True, text=True, env=self.env, check=False,
        )
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn("cannot read known issues", result.stderr)

    @unittest.skipIf(os.geteuid() == 0, "root can read any directory")
    def test_unreadable_directory_is_an_error(self):
        self.write("primary.log", CLEAN)
        hidden = self.root / "matrix" / "s1"
        self.write("matrix/s1/writer.log", OTHER_TRAP)
        hidden.chmod(0)
        try:
            result = self.scan()
        finally:
            hidden.chmod(0o755)
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn("cannot read", result.stderr)

    @unittest.skipIf(os.geteuid() == 0, "root can read any file")
    def test_unreadable_log_file_is_an_error(self):
        self.write("primary.log", CLEAN)
        log = self.write("standby.log", OTHER_TRAP)
        log.chmod(0)
        result = self.scan()
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn("cannot read", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_malformed_known_issues_list_is_an_error(self):
        self.write("primary.log", CLEAN)
        for content in ('{"issues": {"id": "x"}}', '{"issues": "x"}', '{"issues": [1]}', "[]"):
            broken = self.write("known.json", content)
            result = subprocess.run(
                [sys.executable, str(SCANNER), "--known-issues", str(broken), "--pg-ref", "REL_19_0", str(self.root)],
                capture_output=True, text=True, env=self.env, check=False,
            )
            self.assertEqual(2, result.returncode, content + result.stdout + result.stderr)
            self.assertIn("cannot read known issues", result.stderr, content)
            self.assertNotIn("Traceback", result.stderr, content)

    def test_github_annotations_and_step_summary(self):
        self.write("a.log", KNOWN_TRAP)
        self.write("b.log", OTHER_TRAP)
        summary = self.root / "summary.md"
        env = dict(self.env, GITHUB_ACTIONS="true", GITHUB_STEP_SUMMARY=str(summary))
        result = self.scan(env=env)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertRegex(
            result.stdout,
            r"(?m)^::warning file=[^,]*a\.log,line=1,title=Known PostgreSQL issue "
            r"pg19\.0-end-of-recovery-snapshot-assert::TRAP",
        )
        self.assertRegex(
            result.stdout,
            r"(?m)^::error file=[^,]*b\.log,line=1,title=PostgreSQL server log failure::TRAP",
        )
        text = summary.read_text(encoding="utf-8")
        self.assertIn("1 known, 1 unknown", text)
        self.assertIn("pg19.0-end-of-recovery-snapshot-assert", text)


class KnownServerLogIssuesTests(unittest.TestCase):
    def test_every_known_issue_is_bounded_and_names_its_upstream_fix(self):
        issues = json.loads(KNOWN.read_text(encoding="utf-8"))["issues"]
        self.assertTrue(issues)
        other_site = 'TRAP: failed Assert("x"), File: "/build/src/backend/a.c", Line: 1, PID: 1'
        for issue in issues:
            self.assertRegex(issue["id"], r"^[a-z0-9][a-z0-9.-]+$")
            pattern = re.compile(issue["pattern"])
            self.assertTrue(issue["pattern"].startswith("^"), issue["id"])
            if issue["pattern"].startswith("^TRAP: "):
                # A failed assertion is known only at its file and line.
                self.assertRegex(issue["pattern"], r'\\\.c", Line: [0-9]+, ', issue["id"])
            self.assertIsNone(pattern.search(other_site), issue["id"])
            self.assertTrue(any(pattern.search(line) for line in issue["examples"]), issue["id"])
            self.assertTrue(issue["pg_refs"])
            self.assertNotIn("REL_19_STABLE", issue["pg_refs"])
            self.assertRegex(
                issue["upstream_fix"],
                r"^https://github\.com/postgres/postgres/commit/[0-9a-f]{40}$",
            )
            self.assertTrue(issue["summary"])


if __name__ == "__main__":
    unittest.main()
