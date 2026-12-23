import importlib.util
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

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

    def test_promotion_window_evidence_does_not_hide_an_unsafe_result(self):
        case = f"runtime-{SEED}-promotion"
        self.progress.begin(case, dict(seed=SEED, fault="promotion", phase="waiting",
                                       isolation="read committed"))
        self.progress.mark("wait-witness", witness="observed", wait_ms=1,
                           promotion_requested=True, wait_start_elapsed_ms=0)
        self.progress.read(case, "requested", "fault-read", "TOPOLOGY_CHANGED")
        self.progress.mark("wait_finished", wait_status="timeout")
        error = diagnostics.RuntimePromotionEvidenceMissing("promotion window was unproved")
        time.sleep(.003)
        for timely, receipt, wanted in ((False, None, "BLOCKED"), (True, None, "FAIL"),
                                        (False, ["unexpected"], "FAIL")):
            with self.subTest(timely=timely, receipt=receipt):
                self.progress.mark("promotion-complete", promotion_completion_observed=True,
                                   promotion_completion_before_deadline=timely,
                                   promotion_completion_elapsed_ms=0 if timely else 1)
                self.reads.write_text(json.dumps(dict(case=case, request="requested", expected="TOPOLOGY_CHANGED",
                                                     outcome="TIMEOUT", receipt=receipt, expected_receipt=None)) + "\n")
                self.assertEqual(self.summary(error)["result"], wanted)

    def test_public_summary_rejects_inconsistent_promotion_observations(self):
        record = self.progress.failure(RuntimeError("detail"), self.reads)
        record["promotion_requested"] = True
        with self.assertRaises(ValueError):
            diagnostics.public_failure_summary(record, SEED, SOURCE_HASH)
        case = f"runtime-{SEED}-promotion"
        self.progress.begin(case, dict(seed=SEED, fault="promotion", phase="waiting",
                                       isolation="read committed"))
        self.progress.mark("promotion-complete", wait_ms=15000, witness="observed", promotion_requested=True,
                           promotion_completion_observed=True, promotion_completion_before_deadline=False,
                           wait_start_elapsed_ms=0, promotion_completion_elapsed_ms=0)
        record = self.progress.failure(RuntimeError("detail"), self.reads)
        with self.assertRaises(ValueError):
            diagnostics.public_failure_summary(record, SEED, SOURCE_HASH)

    def test_older_failure_reports_without_promotion_fields_remain_valid(self):
        record = self.progress.failure(RuntimeError("old failure"), self.reads)
        for key in tuple(record):
            if key.startswith("promotion_") or key == "wait_start_elapsed_ms":
                del record[key]
        self.assertEqual(diagnostics.public_failure_summary(record, SEED, SOURCE_HASH)["result"], "FAIL")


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
                      patch.object(runtime, "sample", return_value={}),
                      patch.object(runtime, "writer_proof", return_value={}),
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

    def test_promotion_request_closes_before_independent_completion_poll(self):
        import direct_fixture

        fixture = object.__new__(direct_fixture.ProtocolFixture)
        node = Mock()
        context = MagicMock()
        node.connection.return_value = context
        first, second = Mock(), Mock()
        observations = {first: (True, True), second: (False, None)}

        def wait(target, predicate, description, timeout):
            self.assertIs(target, node)
            self.assertEqual(timeout, 20)
            context.__exit__.assert_called_once()
            self.assertFalse(predicate(first))
            self.assertTrue(predicate(second))

        def query(conn, sql):
            if sql.startswith("SET "):
                return 0
            return [observations[conn]]

        with (patch.object(fixture, "wait", side_effect=wait),
              patch.object(direct_fixture, "value", return_value=True) as request,
              patch.object(direct_fixture, "query", side_effect=query)):
            fixture.promote(node)
        request.assert_called_once_with(context.__enter__.return_value, "SELECT pg_catalog.pg_promote(false, 20)")
        with (patch.object(direct_fixture, "value", return_value=False),
              patch.object(fixture, "await_promotion") as poll):
            with self.assertRaises(RuntimeError):
                fixture.promote(node)
        poll.assert_not_called()

    def test_detachment_proves_streaming_and_completed_replay_before_disconnect(self):
        import direct_fixture

        fixture = object.__new__(direct_fixture.ProtocolFixture)
        writer, node = SimpleNamespace(port=15491), SimpleNamespace(name="reader")
        calls = []
        fixture.evidence = Mock()

        def wait(target, predicate, description):
            self.assertIs(target, node)
            self.assertTrue(predicate(Mock()))
            calls.append(description)

        fixture.wait = wait
        fixture.capture = Mock(side_effect=lambda request: calls.append(request) or "token")
        fixture.await_replay = Mock(side_effect=lambda *args: calls.append("completed replay"))
        fixture.reconfigure_standby = Mock(side_effect=lambda *args: calls.append("detach"))
        anchor = SimpleNamespace(end=123, timeline=1)
        with (patch.object(direct_fixture, "parse_exact_token", return_value=anchor),
              patch.object(direct_fixture, "value", return_value=True) as value):
            fixture.detach_replayed_standby(writer, node, "promotion")
        self.assertEqual(calls, ["streaming from the intended writer", "promotion-before-detach",
                                 "completed replay", "detach",
                                 "disconnected standby waiting for WAL after completed replay"])
        fixture.await_replay.assert_called_once_with(node, 123, 1)
        self.assertIn("status = 'streaming'", value.call_args_list[0].args[1])
        self.assertIn("RecoveryRetrieveRetryInterval", value.call_args_list[1].args[1])
        self.assertIn("last_replayed_end_lsn = replay_end_lsn", value.call_args_list[1].args[1])

    def test_promotion_poll_connection_failure_is_distinct_from_unfinished_recovery(self):
        import direct_fixture
        import lineage_lab
        import psycopg2

        fixture = object.__new__(direct_fixture.ProtocolFixture)
        for connection_error in (None, psycopg2.OperationalError("connection lost")):
            with self.subTest(connection_error=connection_error):
                node = MagicMock()
                node.connection.side_effect = connection_error
                with (patch.object(lineage_lab.time, "monotonic", side_effect=[0, 0, 21]),
                      patch.object(lineage_lab.time, "sleep"),
                      patch.object(direct_fixture, "query", side_effect=[0, [(True, False)]])):
                    with self.assertRaises(RuntimeError) as error:
                        fixture.await_promotion(node)
                self.assertEqual(diagnostics.missing_evidence(error.exception), connection_error is None)
                if connection_error is not None:
                    self.assertIs(error.exception.__cause__.__cause__, connection_error)

    def test_native_wait_poll_connection_failure_is_distinct_from_a_missing_witness(self):
        import direct_stock_cases
        import lineage_lab
        import psycopg2

        fixture = object.__new__(lineage_lab.Fixture)
        for connection_error in (None, psycopg2.OperationalError("connection lost")):
            with self.subTest(connection_error=connection_error):
                node = MagicMock()
                node.connection.side_effect = connection_error
                with (patch.object(lineage_lab.time, "monotonic", side_effect=[0, 0, 16]),
                      patch.object(lineage_lab.time, "sleep"),
                      patch.object(direct_stock_cases, "value", return_value=False)):
                    with self.assertRaises(RuntimeError) as error:
                        direct_stock_cases.wait_for_query(fixture, node, 42, "WAIT FOR LSN%",
                                                          wait_event="WaitForWalReplay")
                self.assertEqual(diagnostics.missing_evidence(error.exception), connection_error is None)
                if connection_error is not None:
                    self.assertIs(error.exception.__cause__.__cause__, connection_error)

    def test_promotion_wait_reconciles_late_completion_and_worker_failure(self):
        import verify_candidate_runtime as runtime

        for mode, timeout, wanted in (("late", 1, "BLOCKED"), ("missing", 1, "BLOCKED"),
                                      ("worker-error", 1, "FAIL"), ("timely", 15000, "FAIL")):
            with self.subTest(mode=mode):
                evidence = self.root / mode
                evidence.mkdir()
                fixture = Mock()
                fixture.evidence.path = evidence
                fixture.standby.return_value = MagicMock()
                fixture.capture.return_value = "fixture token"
                trial = dict(seed=SEED, fault="promotion", phase="waiting",
                             isolation="read committed", timeout_ms=timeout)
                progress = diagnostics.RuntimeProgress(SEED)
                progress.source_hash = self.source_hash
                observing, release, completed = threading.Event(), threading.Event(), threading.Event()
                session = SimpleNamespace(_identity=(None, None, 42))

                def await_promotion(node, observer):
                    observing.set()
                    if mode == "late":
                        self.assertTrue(release.wait(timeout=5))
                    if mode == "missing":
                        raise RuntimeError("BLOCKED: promotion completion was not observed") from ValueError("role evidence missing")
                    if mode == "worker-error":
                        raise OSError("promotion monitor connection failed")
                    observer(False, None)
                    completed.set()

                fixture.await_promotion.side_effect = await_promotion

                def returned(fixture, node, case, token, want, *, handler, **options):
                    handler(session, "preliminary", {"verdict": "BEHIND"})
                    self.assertTrue(observing.wait(timeout=5))
                    if mode == "timely":
                        self.assertTrue(completed.wait(timeout=5))
                    handler(session, "wait_finished", {"status": "timeout"})
                    if mode == "late":
                        time.sleep(.005)
                        release.set()
                    (evidence / "reads.jsonl").write_text(json.dumps(
                        dict(case=case, request="requested", expected=want, outcome="TIMEOUT",
                             receipt=None, expected_receipt=None)) + "\n")
                    raise RuntimeError("planned promotion result was not observed")

                anchor = SimpleNamespace(request="requested", end=100)
                with (patch.object(runtime, "parse_exact_token", return_value=anchor),
                      patch.object(runtime, "observe", return_value=SimpleNamespace(completed=SimpleNamespace(end=0))),
                      patch.object(runtime, "sample", return_value={}),
                      patch.object(runtime, "writer_proof", return_value={}),
                      patch.object(runtime, "read_case", side_effect=returned),
                      patch.object(runtime, "wait_for_query") as witness):
                    with self.assertRaises(RuntimeError) as error:
                        runtime.fault_trial(fixture, object(), object(), object(), trial, progress)
                self.assertEqual(witness.call_args.kwargs["wait_event"], "WaitForWalReplay")
                fixture.detach_replayed_standby.assert_called_once()
                record = progress.failure(error.exception, evidence / "reads.jsonl")
                record["cleanup"] = "complete"
                report = diagnostics.public_failure_summary(record, SEED, self.source_hash)
                self.assertEqual(report["result"], wanted)
                self.assertFalse(report["receipt_released"])
                self.assertTrue(report["promotion_requested"])
                if mode == "late":
                    self.assertTrue(report["promotion_completion_observed"])
                    self.assertFalse(report["promotion_completion_before_deadline"])
                if mode == "missing":
                    cause = error.exception.__cause__
                    self.assertIsInstance(cause, ExceptionGroup)
                    self.assertIn("planned promotion result", str(cause.exceptions[0]))
                    self.assertIsInstance(cause.exceptions[1].__cause__, ValueError)
                if mode == "timely":
                    self.assertTrue(report["promotion_completion_before_deadline"])


if __name__ == "__main__":
    unittest.main()
