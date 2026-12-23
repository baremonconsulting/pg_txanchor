import importlib.util
import json
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from test_lab_ports import ephemeral_range, free_block


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))
import runtime_diagnostics as diagnostics
import verify_direct_profile as profile


SEED = profile.RUNTIME_SEED
SOURCE_HASH = "a" * 64


class RuntimeDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.reads = self.root / "reads.jsonl"
        self.progress = diagnostics.RuntimeProgress(SEED)
        self.progress.source_hash = SOURCE_HASH
        self.case = f"runtime-{SEED}-backend"
        self.progress.begin(self.case, dict(seed=SEED, fault="backend", phase="waiting",
                                           isolation="read committed"))
        self.progress.mark("fault-token", verified=True, wait_ms=15000, witness="pending")
        self.progress.read(self.case, "requested", "fault-read", "TOPOLOGY_CHANGED")

    def summary(self, error):
        record = self.progress.failure(error, self.reads)
        record["cleanup"] = "complete"
        return diagnostics.public_failure_summary(record, SEED, SOURCE_HASH)

    def test_missing_active_wait_witness_is_blocked(self):
        self.progress.mark("wait-witness", witness="missing", deadline_source="active-wait", deadline_ms=15000)
        result = self.summary(RuntimeError("BLOCKED: private fixture detail"))
        self.assertEqual((result["result"], result["category"]), ("BLOCKED", "MISSING_EVIDENCE"))
        self.assertEqual(result["last_verified_stage"], "fault-token")
        self.assertEqual(result["witness"], "missing")
        self.assertEqual(result["deadline_ms"], 15000)
        self.assertIsNone(result["observed"])

    def test_exact_current_read_mismatch_overrides_a_missing_witness(self):
        self.reads.write_text(
            json.dumps(dict(case=self.case, request="other", expected="TOPOLOGY_CHANGED",
                            outcome="TOPOLOGY_CHANGED", receipt=None, expected_receipt=None)) + "\n" +
            json.dumps(dict(case=self.case, request="requested", expected="TOPOLOGY_CHANGED",
                            outcome="SATISFIED", receipt=["private fixture row"], expected_receipt=None,
                            token="private token bytes")) + "\n")
        result = self.summary(RuntimeError("BLOCKED: private fixture detail"))
        self.assertEqual((result["result"], result["category"]), ("FAIL", "INVARIANT"))
        self.assertEqual(result["observed"], "SATISFIED")
        self.assertFalse(result["receipt_matches"])
        self.assertNotIn("private", json.dumps(result))

    def test_receipt_mismatch_is_an_invariant_even_with_the_expected_verdict(self):
        self.progress.read(self.case, "requested", "fault-revalidate", "SATISFIED")
        self.reads.write_text(json.dumps(dict(case=self.case, request="requested", expected="SATISFIED",
                                             outcome="SATISFIED", receipt=["wrong"], expected_receipt=["right"])) + "\n")
        self.assertEqual(self.summary(RuntimeError("private receipt mismatch"))["category"], "INVARIANT")

    def test_unavailable_wal_is_missing_evidence(self):
        self.progress.begin("runtime-load")
        self.progress.mark("load-wal", expected=diagnostics.VERIFIED, observed=diagnostics.WAL_UNKNOWN)
        self.assertEqual(self.summary(RuntimeError("BLOCKED: WAL was unavailable"))["result"], "BLOCKED")

    def test_infrastructure_timeout_and_unclassified_failures_have_distinct_categories(self):
        for error, wanted in ((FileNotFoundError("missing program"), "INFRASTRUCTURE"),
                              (diagnostics.RuntimeInfrastructureError("workload driver failed"), "INFRASTRUCTURE"),
                              (TimeoutError("worker wait"), "TIMEOUT"),
                              (RuntimeError("unknown fixture failure"), "UNCLASSIFIED")):
            with self.subTest(wanted=wanted):
                result = self.summary(error)
                self.assertEqual((result["result"], result["category"]), ("FAIL", wanted))

    def test_public_summary_accepts_only_typed_fields_and_the_expected_source(self):
        record = self.progress.failure(RuntimeError("detail"), self.reads)
        record["private_detail"] = "private fixture detail"
        self.assertNotIn("private_detail", diagnostics.public_failure_summary(record, SEED, SOURCE_HASH))
        with self.assertRaises(ValueError):
            diagnostics.public_failure_summary(record, SEED, "b" * 64)
        record["events"][0]["step"] = "private fixture detail"
        with self.assertRaises(ValueError):
            diagnostics.public_failure_summary(record, SEED, SOURCE_HASH)


@unittest.skipUnless(importlib.util.find_spec("psycopg2"), "psycopg2 is not installed")
class RuntimeFailureIntegrationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.private, self.public = self.root / "private", self.root / "public"
        (self.private / "tests").mkdir(parents=True)
        self.public.mkdir()
        manifest = self.public / "source.sha256"
        manifest.write_text("synthetic input\n")
        self.source_hash = profile.digest(manifest)

    def qualify(self, env, port=None):
        port = free_block(24) if port is None else port
        return profile.qualify_runtime(ROOT, self.private, self.public, env, str(port),
                                       self.source_hash, "b" * 64)

    def check_public_report(self):
        profile.finalize(self.public, {"source_manifest_sha256": self.source_hash},
                         {"result": "FAIL", "phases": {"production-runtime": "FAIL"}})
        subprocess.run(["sha256sum", "--strict", "--check", "SHA256SUMS"], cwd=self.public,
                       check=True, stdout=subprocess.DEVNULL)
        files = [arg for path in self.public.iterdir() for arg in ("--file", str(path))]
        subprocess.run([sys.executable, "-B", ROOT / "test/check_public_evidence.py", *files],
                       check=True, stdout=subprocess.DEVNULL)
        return json.loads((self.public / "runtime-failure.json").read_text())

    def test_real_child_setup_failure_survives_the_runner_and_log_scan(self):
        # A missing disposable program is enough to exercise the actual
        # subprocess failure path without starting a database server.
        env = dict(profile.local_environment(), PG_CONFIG=str(self.root / "missing-pg-config"))
        with self.assertRaises(subprocess.CalledProcessError):
            self.qualify(env)
        result = self.check_public_report()
        self.assertEqual(result["result"], "FAIL")
        self.assertEqual(result["runtime_exit_code"], 1)
        self.assertEqual(result["diagnostic"]["category"], "INFRASTRUCTURE")
        self.assertEqual(result["diagnostic"]["cleanup"], "not_started")
        self.assertNotIn("missing-pg-config", json.dumps(result))

    def test_real_setup_blocked_before_any_server_log_is_retained(self):
        low, _ = ephemeral_range()
        with self.assertRaises(profile.QualificationBlocked):
            self.qualify(profile.local_environment(), port=low)
        result = json.loads((self.public / "runtime-failure.json").read_text())
        self.assertEqual(result["result"], "BLOCKED")
        self.assertEqual(result["runtime_exit_code"], 2)
        self.assertEqual(result["server_log_scan"], "NOT_AVAILABLE")
        self.assertEqual(result["diagnostic"]["cleanup"], "not_started")
        self.assertEqual(result["diagnostic"]["category"], "MISSING_EVIDENCE")

    def blocked_child(self, log, command, **options):
        if Path(log).name == "runtime.log":
            directory = self.private / "tests/runtime"
            directory.mkdir()
            progress = diagnostics.RuntimeProgress(SEED)
            progress.source_hash = self.source_hash
            record = progress.failure(RuntimeError("BLOCKED: missing witness"), directory / "reads.jsonl")
            record["cleanup"] = "complete"
            profile.write_json(directory / "runtime-failure.json", record)
            raise subprocess.CalledProcessError(2, command)

    def test_valid_missing_evidence_report_is_blocked(self):
        with patch.object(profile, "run", side_effect=self.blocked_child):
            with self.assertRaises(profile.QualificationBlocked):
                self.qualify(profile.local_environment())
        result = json.loads((self.public / "runtime-failure.json").read_text())
        self.assertEqual(result["result"], "BLOCKED")
        self.assertEqual(result["server_log_scan"], "PASS")

    def test_a_server_log_scan_failure_cannot_be_hidden_by_missing_evidence(self):
        def child(log, command, **options):
            if Path(log).name == "runtime-scan.log":
                raise subprocess.CalledProcessError(1, command)
            self.blocked_child(log, command, **options)

        with patch.object(profile, "run", side_effect=child):
            with self.assertRaises(subprocess.CalledProcessError):
                self.qualify(profile.local_environment())
        result = json.loads((self.public / "runtime-failure.json").read_text())
        self.assertEqual(result["result"], "FAIL")
        self.assertEqual(result["server_log_scan"], "FAIL")
        self.assertEqual(result["diagnostic"]["result"], "BLOCKED")

    def test_wait_worker_failure_is_reconciled_with_the_actual_read(self):
        import verify_candidate_runtime as runtime

        for fault, observed, read_error_type in (
                ("backend", "TIMEOUT", RuntimeError),
                ("replay", "TIMEOUT", RuntimeError),
                ("backend", "TOPOLOGY_CHANGED", None),
                ("backend", "TIMEOUT", OSError)):
            with self.subTest(fault=fault, observed=observed, read_error_type=read_error_type):
                evidence = self.root / f"{fault}-{observed}-{getattr(read_error_type, '__name__', 'success')}"
                evidence.mkdir()
                fixture = Mock()
                fixture.evidence.path = evidence
                trial = dict(seed=SEED, fault=fault, phase="waiting",
                             isolation="read committed", timeout_ms=15000)
                progress = diagnostics.RuntimeProgress(SEED)
                progress.source_hash = self.source_hash
                worker_started = threading.Event()
                session = SimpleNamespace(_identity=(None, None, 42))

                def missing_wait(*args):
                    worker_started.set()
                    raise RuntimeError("BLOCKED: active WAIT witness was missed")

                def returned(fixture, node, case, token, wanted, *, handler, **options):
                    handler(session, "preliminary", {"verdict": "BEHIND"})
                    self.assertTrue(worker_started.wait(timeout=5))
                    if observed == "TIMEOUT":
                        handler(session, "wait_finished", {"status": "timeout"})
                    (evidence / "reads.jsonl").write_text(json.dumps(
                        dict(case=case, request="requested", expected=wanted, outcome=observed,
                             receipt=None, expected_receipt=["requested", "operation", "xid"]
                             if wanted == "SATISFIED" else None)) + "\n")
                    if read_error_type is not None:
                        raise read_error_type("planned read result was not observed")
                    return []

                wanted_error = OSError if read_error_type is OSError else RuntimeError
                with (patch.object(runtime, "held_commit", return_value="fixture token"),
                      patch.object(runtime, "parse_exact_token", return_value=SimpleNamespace(request="requested")),
                      patch.object(runtime, "read_case", side_effect=returned),
                      patch.object(runtime, "wait_for_query", side_effect=missing_wait)):
                    with self.assertRaises(wanted_error) as error:
                        runtime.fault_trial(fixture, object(), object(), object(), trial, progress)
                if read_error_type is RuntimeError:
                    self.assertIn("planned read result", str(error.exception.__cause__))
                record = progress.failure(error.exception, evidence / "reads.jsonl")
                if read_error_type is OSError:
                    self.assertEqual(record["result"], "FAIL")
                else:
                    self.assertEqual((record["result"], record["category"]), ("BLOCKED", "MISSING_EVIDENCE"))
                self.assertEqual(record["observed"], observed)
                self.assertEqual(record["witness"], "missing")
                self.assertFalse(record["fault_observed"])
                self.assertFalse(record["receipt_released"])
                self.assertEqual((record["deadline_source"], record["deadline_ms"]), ("active-wait", 15000))


if __name__ == "__main__":
    unittest.main()
