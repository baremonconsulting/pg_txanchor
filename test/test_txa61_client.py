"""TXA-61: what a request gets back from the client, for both of its callers.

The receipt workload and the application table call the same cycle.  Around it the client keeps the
deadline, the bounds, the envelope and the counters.  A workload's own check comes last and can
only refuse."""

import dataclasses
import functools
import os
import signal
import sys
import threading
import time
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
import scripted_backend as sb  # noqa: E402
from scripted_backend import Backend, Client, Clock, Deadline, Script, exact_token, opened, statements  # noqa: E402

DEPENDENCY = exact_token("dependency")
SHORT, SLACK = 0.2, 1.5


class Caller:
    """One of the two callers of the client, with the same three calls."""

    def __init__(self, name):
        self.name = name
        self.read_sql = sb.receipts.ReceiptRead.statement if name == "receipt" else sb.application._RowRead.statement
        self.write_sql = sb.receipts.WRITE_SQL if name == "receipt" else sb.application.WRITE_SQL["insert"]

    def facade(self, session):
        return sb.application._ApplicationSession(session, "issuer")

    def dependency(self, issued=sb.LINEAGE[2], token=DEPENDENCY):
        return sb.application._Dependency(token, "issuer", issued)

    def read(self, session, **options):
        if self.name == "receipt":
            options.setdefault("lineage", sb.LINEAGE[2])
            return session.protected_read("dependency", DEPENDENCY, **options)
        return self.facade(session).read(self.dependency(options.pop("lineage", sb.LINEAGE[2])), sb.KEY, **options)

    def write(self, session, **options):
        if self.name == "receipt":
            return session.capture("request", "op", **options)
        return self.facade(session).capture("request", "insert", sb.KEY, 7, **options)

    @staticmethod
    def rows(result):
        return result.receipt if isinstance(result, sb.client.ReadResult) else result.rows

    @staticmethod
    def token(result):
        if isinstance(result, sb.client.CaptureResult):
            return result.token
        return result.dependency.token if result.dependency else None


CALLERS = [Caller("receipt"), Caller("application")]


def both(test):
    """Run a test once for each caller."""
    @functools.wraps(test)
    def run(self):
        for caller in CALLERS:
            with self.subTest(caller=caller.name):
                test(self, caller)
    return run


class EnvelopeTests(unittest.TestCase):
    @both
    def test_a_satisfied_read_names_what_it_rests_on(self, caller):
        session, _ = opened(self, Backend())
        result = caller.read(session)
        envelope = result.envelope
        self.assertEqual(("SATISFIED", "SATISFIED", True, "issuing-lineage"),
                         (result.outcome, envelope.core, envelope.in_time, envelope.binding))
        self.assertIsNotNone(caller.rows(result))
        self.assertEqual(sb.Declarations().revision(), envelope.authority)
        self.assertEqual(("reader", session._backend.incarnation, sb.lineage.Point(sb.REPLAYED, 2),
                          sb.lineage.Point(sb.REPLAYED, 2)), dataclasses.astuple(envelope.validity)[:1] +
                         (envelope.validity.incarnation, envelope.validity.completed, envelope.validity.started))
        self.assertEqual(sb.outcomes.PROFILE, envelope.profile)

    @both
    def test_a_refused_read_has_no_rows_and_names_no_observation(self, caller):
        session, _ = opened(self, Backend(validations=[sb.BEHIND]))
        result = caller.read(session)
        self.assertEqual(("BEHIND", None, None, None), (result.outcome, caller.rows(result),
                                                        result.envelope.authority, result.envelope.validity))

    @both
    def test_a_committed_write_names_its_state(self, caller):
        session, _ = opened(self, Backend(writer=True))
        result = caller.write(session)
        self.assertEqual(("EXACT", "COMMITTED", "EXACT", "issuing-lineage"),
                         (result.outcome, result.state, result.envelope.core, result.envelope.binding))
        self.assertEqual(exact_token("request"), caller.token(result))

    @both
    def test_a_write_with_an_answer_of_the_workload_that_is_not_its_own(self, caller):
        for answer in (None, ("UNAVAILABLE:REQUEST_MISMATCH", 0, 0), (0, 0, 0), ("text with spaces: x", 1, 1)):
            backend = Backend(writer=True)
            backend.answers[caller.write_sql] = [answer] if answer else []
            session, _ = opened(self, backend)
            result = caller.write(session)
            self.assertEqual(("WRITE_FAILED", "NOT_COMMITTED", None),
                             (result.outcome, result.state, caller.token(result)))
            self.assertNotIn("COMMIT", backend.statements())

    def test_a_refusal_before_the_session_is_a_result_as_well(self):
        direct = Client(sb.psycopg2.OperationalError("refused"), sb.psycopg2.OperationalError("refused"))
        read = direct.read_once("reader", "dependency", DEPENDENCY, deadline=Deadline(5))
        self.assertEqual(("AUTHORITY_UNKNOWN", "CONNECTION", "dependency"),
                         (read.outcome, read.reason, read.envelope.request))
        write = direct.capture_once("request", "op", deadline=Deadline(5))
        self.assertEqual(("AUTHORITY_UNKNOWN", "NOT_STARTED", "request"),
                         (write.outcome, write.state, write.envelope.request))
        application = sb.application.ApplicationClient(direct, direct)
        expired = Deadline(1, clock=(clock := Clock()))
        clock.now += 1
        read = application.read_once("reader", None, sb.KEY, deadline=expired, request="mine")
        self.assertEqual(("TIMEOUT", "mine"), (read.outcome, read.envelope.request))
        write = application.capture_once("request", "insert", sb.KEY, 1, deadline=expired)
        self.assertEqual(("TIMEOUT", "NOT_STARTED"), (write.outcome, write.state))

    def test_one_call_requests_open_and_close_their_session(self):
        backends = [Backend(writer=True), Backend()]
        for backend in backends:
            self.addCleanup(backend.dispose)
        direct = Client(*backends)
        written = direct.capture_once("dependency", "op", deadline=Deadline(5))
        read = direct.read_once("reader", "dependency", written.token, deadline=Deadline(5), lineage=written.lineage)
        self.assertEqual(("EXACT", "SATISFIED"), (written.outcome, read.outcome))
        self.assertTrue(all(backend.closed for backend in backends))
        self.assertEqual((0, 0), tuple(direct.connections.open(target) for target in ("writer", "reader")))

    def test_a_request_without_a_deadline_is_refused_before_any_contact(self):
        for deadline in (None, 5, "5"):
            declarations = sb.Declarations()
            direct = sb.client.DirectClient(declarations, user="u", passfile="/p")
            with self.assertRaises(sb.Refusal) as refusal:
                with direct.open("reader", deadline=deadline):
                    pass
            self.assertEqual("UNSUPPORTED:DEADLINE_REQUIRED", refusal.exception.outcome)
            self.assertEqual(0, declarations.loads)


class WorkloadCheckTests(unittest.TestCase):
    """The workload looks at its rows after the cycle has decided, and can only refuse."""

    def test_the_core_outcome_is_recorded_before_the_check(self):
        backend = Backend()
        backend.answers[sb.receipts.ReceiptRead.statement] = lambda params: (
            backend.document(), "1:1:", sb.STARTED, 1, sb.json.dumps([["dependency", "op", str(sb.XID + 1)]]))
        session, _ = opened(self, backend)
        result = session.protected_read("dependency", DEPENDENCY)
        self.assertEqual(("HISTORY_UNKNOWN", "RECEIPT_MISMATCH", None, "SATISFIED"),
                         (result.outcome, result.reason, result.receipt, result.envelope.core))

    def test_a_missing_receipt_is_no_result(self):
        backend = Backend()
        backend.answers[sb.receipts.ReceiptRead.statement] = lambda params: (
            backend.document(), "1:1:", sb.STARTED, 0, "[]")
        session, _ = opened(self, backend)
        result = session.protected_read("dependency", DEPENDENCY)
        self.assertEqual(("HISTORY_UNKNOWN", "SATISFIED"), (result.outcome, result.envelope.core))

    @both
    def test_the_check_never_runs_after_a_refusal(self, caller):
        for name in ("ReceiptRead", "_RowRead"):
            module = sb.receipts if name == "ReceiptRead" else sb.application
            with mock.patch.object(getattr(module, name), "check") as check:
                session, _ = opened(self, Backend(validations=[sb.COVERED, ("HISTORY_UNKNOWN", sb.REPLAYED)]))
                self.assertEqual("HISTORY_UNKNOWN", caller.read(session).outcome)
                check.assert_not_called()

    @both
    def test_a_result_beyond_its_limits_is_refused_and_never_shortened(self, caller):
        row = ["dependency", "op", str(sb.XID)] if caller.name == "receipt" else [sb.KEY, 7]
        for count, payload in ((2, None), (2, [row, row]), (1, None), (1, [[*row[:-1], "7" * 300]])):
            with self.subTest(count=count, payload=payload):
                backend = Backend()
                backend.answers[caller.read_sql] = lambda params: (
                    backend.document(), "1:1:", sb.STARTED, count, payload and sb.json.dumps(payload))
                session, _ = opened(self, backend)
                result = caller.read(session)
                self.assertEqual(("UNSUPPORTED:RESULT_LIMIT", None), (result.outcome, caller.rows(result)))
                self.assertTrue(backend.closed)

    @both
    def test_the_server_gets_the_limits_with_the_statement(self, caller):
        backend = Backend()
        session, _ = opened(self, backend)
        caller.read(session)
        parameters, = [params for sql, params in backend.log if sql == caller.read_sql]
        self.assertEqual((2, 1), parameters[1:3])
        self.assertGreater(parameters[3], 0)
        self.assertIn("LIMIT %s", caller.read_sql)

    @both
    def test_an_answer_of_another_shape_is_refused(self, caller):
        for columns in ((None, sb.STARTED, 0, "[]"), ("", sb.STARTED, 0, "[]"), ("1:1:", sb.STARTED, None, "[]"),
                        ("1:1:", sb.STARTED, -1, "[]"), ("1:1:", sb.STARTED, True, "[[1,2]]"),
                        ("1:1:", sb.STARTED, 1, "[]"), ("1:1:", sb.STARTED, 1, "{"), ("1:1:", sb.STARTED, 1, "[7]"),
                        ("1:1:", sb.STARTED, 1, "[[]]"), ("1:1:", sb.STARTED, 0),
                        ("x" * 8193, sb.STARTED, 0, "[]")):
            with self.subTest(columns=columns[2:]):
                backend = Backend()
                backend.answers[caller.read_sql] = lambda params: (backend.document(), *columns)
                session, _ = opened(self, backend)
                result = caller.read(session)
                self.assertEqual(("HISTORY_UNKNOWN", None), (result.outcome, caller.rows(result)))

    def test_the_dependency_of_another_client_is_refused_before_the_lease(self):
        session, _ = opened(self, backend := Backend())
        backend.statements()
        facade = CALLERS[1].facade(session)
        for dependency in (DEPENDENCY, None, sb.application._Dependency(DEPENDENCY, object(), sb.LINEAGE[2]),
                           sb.application._Dependency(DEPENDENCY, "issuer", None)):
            self.assertEqual("INVALID_TOKEN", facade.read(dependency, sb.KEY).outcome)
        self.assertEqual([], backend.statements())


class LineageTests(unittest.TestCase):
    """The issuing lineage decides before any position of the token is used."""

    @both
    def test_a_sibling_lineage_is_refused_before_the_backend_is_asked(self, caller):
        backend = Backend()
        session, _ = opened(self, backend, declarations=sb.Declarations(issued={1: sb.LINEAGE[1], 2: sb.SIBLING}))
        backend.statements()
        result = caller.read(session)
        self.assertEqual(("AUTHORITY_UNKNOWN", "LINEAGE", "AUTHORITY_UNKNOWN"),
                         (result.outcome, result.reason, result.envelope.core))
        self.assertEqual([], backend.statements())

    def test_an_application_write_without_a_declared_lineage_does_not_start(self):
        backend = Backend(writer=True)
        session, _ = opened(self, backend, declarations=sb.Declarations(issued={1: sb.LINEAGE[1]}))
        backend.statements()
        result = CALLERS[1].write(session)
        self.assertEqual(("AUTHORITY_UNKNOWN", "NOT_STARTED"), (result.outcome, result.state))
        self.assertEqual([], backend.statements())
        # The receipt workload is written without one; its token is then not bound.
        self.assertEqual(("EXACT", None), (CALLERS[0].write(session).outcome, CALLERS[0].write(session).lineage))


    def test_a_token_that_nobody_bound_to_its_lineage_is_no_dependency(self):
        backend = Backend()
        session, _ = opened(self, backend, kind=sb.StrictClient, deadline=Deadline(5))
        backend.statements()
        result = session.protected_read("dependency", DEPENDENCY)
        self.assertEqual(("INVALID_TOKEN", "BINDING", "INVALID_TOKEN"),
                         (result.outcome, result.reason, result.envelope.core))
        self.assertEqual([], backend.statements())
        self.assertEqual("SATISFIED", session.protected_read("dependency", DEPENDENCY, lineage=sb.LINEAGE[2],
                                                             deadline=Deadline(5)).outcome)

    def test_only_the_laboratory_reads_such_a_token_and_the_result_says_so(self):
        """Its suites check the content of what they read."""
        session, direct = opened(self, Backend())
        self.assertTrue(direct.unbound_tokens)
        result = session.protected_read("dependency", DEPENDENCY)
        self.assertEqual(("SATISFIED", "none"), (result.outcome, result.envelope.binding))
        self.assertFalse(sb.client.DirectClient(sb.Declarations(), user="u", passfile="/p").unbound_tokens)


class DeadlineTests(unittest.TestCase):
    def test_the_deadline_of_the_session_serves_its_first_request_alone(self):
        for own in (None, Deadline(5)):
            with self.subTest(own=own):
                backend = Backend()
                session, _ = opened(self, backend, kind=sb.StrictClient, deadline=Deadline(5))
                options = dict(lineage=sb.LINEAGE[2])
                self.assertEqual("SATISFIED", session.protected_read(
                    "dependency", DEPENDENCY, deadline=own, **options).outcome)
                backend.statements()
                self.assertEqual("UNSUPPORTED:DEADLINE_REQUIRED",
                                 session.protected_read("dependency", DEPENDENCY, **options).outcome)
                self.assertEqual([], backend.statements())
                self.assertEqual("SATISFIED", session.protected_read("dependency", DEPENDENCY, deadline=Deadline(5),
                                                                     **options).outcome)
        backend = Backend(writer=True)
        session, _ = opened(self, backend, kind=sb.StrictClient, deadline=Deadline(5))
        self.assertEqual("EXACT", session.capture("request", "op").outcome)
        result = session.capture("request", "op")
        self.assertEqual(("UNSUPPORTED:DEADLINE_REQUIRED", "NOT_STARTED"), (result.outcome, result.state))

    def test_a_dial_that_cannot_end_in_time_does_not_start(self):
        """libpq before version 17 waits at least two seconds for a connection."""
        for minimum, left, outcome, dials in ((2, 0.9, "TIMEOUT", 0), (2, 1.0, "EXACT", 1), (1, 0.1, "EXACT", 1)):
            with self.subTest(minimum=minimum, left=left), mock.patch.object(sb.client, "CONNECT_MINIMUM_S", minimum):
                backend = Backend(writer=True)
                self.addCleanup(backend.dispose)
                direct = Client(backend)
                result = direct.capture_once("request", "op", deadline=Deadline(left, clock=Clock()))
                self.assertEqual((outcome, dials), (result.outcome, len(direct.connects)))

    @both
    def test_a_late_decision_is_a_timeout_without_rows(self, caller):
        clock = Clock()
        backend = Backend()

        def late(params):
            clock.now += 10

        session, _ = opened(self, backend, deadline=Deadline(5, clock=clock))
        backend.answers[statements.OBSERVE_SQL] = Script(None, late)
        result = caller.read(session)
        self.assertEqual(("TIMEOUT", None, False), (result.outcome, caller.rows(result), result.envelope.in_time))

    @both
    def test_the_deadline_never_changes_what_is_known_of_a_write(self, caller):
        cases = ((statements.ARM_SQL, None, "TIMEOUT", "NOT_COMMITTED"),
                 ("COMMIT", None, "EXACT", "COMMITTED"),
                 ("COMMIT", sb.sql_error(None), "COMMIT_UNKNOWN", "UNKNOWN"),
                 (statements.TAKE_SQL, sb.sql_error("57014"), "COMMITTED_NO_TOKEN", "COMMITTED"))
        for sql, answer, outcome, state in cases:
            with self.subTest(sql=sql, answer=answer):
                clock, backend = Clock(), Backend(writer=True)

                def late(params):
                    clock.now += 10
                    return answer

                session, _ = opened(self, backend, deadline=Deadline(5, clock=clock))
                backend.answers[sql] = late
                result = caller.write(session)
                self.assertEqual((outcome, state, True), (result.outcome, result.state, result.expired))

    @both
    def test_the_cancel_reaches_a_blocked_statement(self, caller):
        for writer in (False, True):
            with self.subTest(writer=writer):
                backend, cancelled = Backend(writer=writer), threading.Event()

                def blocked(params):
                    cancelled.wait(10)
                    return sb.sql_error("57014")

                backend.answers[caller.write_sql if writer else caller.read_sql] = blocked
                session, direct = opened(self, backend, deadline=Deadline(SHORT), cancel=cancelled.set)
                start = time.monotonic()
                result = caller.write(session) if writer else caller.read(session)
                self.assertLess(time.monotonic() - start, SHORT + SLACK)
                self.assertEqual("TIMEOUT", result.outcome)
                self.assertTrue(direct.cancels.join(5))
                self.assertEqual([(backend.writer and "writer" or "reader", f"{'writer' if writer else 'reader'}_role",
                                   sb.BACKEND, sb.STARTED)], direct.cancelled)
                self.assertTrue(backend.closed)

    @both
    def test_a_statement_that_ignores_the_cancel_loses_its_socket(self, caller):
        backend = Backend()
        backend.answers[caller.read_sql] = backend.cut
        session, direct = opened(self, backend, deadline=Deadline(SHORT))
        direct.watchdog._grace = SHORT
        start = time.monotonic()
        result = caller.read(session)
        elapsed = time.monotonic() - start
        self.assertEqual("TIMEOUT", result.outcome)
        self.assertGreaterEqual(elapsed, 2 * SHORT - 0.05)
        self.assertLess(elapsed, 2 * SHORT + SLACK)
        counts = direct.counters.snapshot()
        self.assertEqual((1, 1), (counts["deadline", "expired"], counts["deadline", "abandoned"]))

    @both
    def test_no_cancel_once_the_commit_is_acknowledged(self, caller):
        """The transaction is committed; a cancel could only cost its token."""
        backend = Backend(writer=True)

        def slow(params):
            time.sleep(2 * SHORT)

        backend.answers[statements.TAKE_SQL] = slow
        session, direct = opened(self, backend, deadline=Deadline(SHORT))
        result = caller.write(session)
        self.assertEqual(("EXACT", True), (result.outcome, result.expired))
        self.assertEqual([], direct.cancelled)

    @both
    def test_an_operation_that_begins_after_the_deadline_is_not_watched(self, caller):
        clock, backend = Clock(), Backend()
        session, direct = opened(self, backend, deadline=Deadline(5, clock=clock))
        backend.statements()
        clock.now += 10
        with mock.patch.object(direct.watchdog, "watch") as watch:
            self.assertEqual("TIMEOUT", caller.read(session).outcome)
        watch.assert_not_called()
        self.assertEqual(([], []), (backend.statements(), direct.cancelled))

    @both
    def test_a_deadline_of_its_own_for_each_request_of_a_session(self, caller):
        clock, backend = Clock(), Backend()
        session, _ = opened(self, backend, deadline=Deadline(5, clock=clock))
        clock.now += 10
        self.assertEqual("TIMEOUT", caller.read(session).outcome)
        self.assertEqual("SATISFIED", caller.read(session, deadline=Deadline(5, clock=clock)).outcome)

    @both
    def test_after_a_fired_deadline_the_session_serves_nothing_more(self, caller):
        """The cancel may still be on its way."""
        backend = Backend()

        def slow(params):
            time.sleep(2 * SHORT)

        backend.answers[caller.read_sql] = slow
        session, direct = opened(self, backend, deadline=Deadline(SHORT))
        self.assertEqual("TIMEOUT", caller.read(session).outcome)
        self.assertTrue(backend.closed)
        self.assertEqual(1, direct.counters.snapshot()["lease", "DEADLINE"])
        backend.statements()
        self.assertEqual("TOPOLOGY_CHANGED", caller.read(session, deadline=Deadline(5)).outcome)
        self.assertEqual([], backend.statements())

    @both
    def test_without_a_watchdog_no_operation_starts(self, caller):
        session, direct = opened(self, backend := Backend())
        backend.statements()
        self.assertTrue(direct.close())
        result = caller.read(session)
        self.assertEqual(("REJECTED", "NOT_WATCHED"), (result.outcome, result.reason))
        self.assertEqual([], backend.statements())


class BoundTests(unittest.TestCase):
    def test_the_connection_bound_holds_for_every_kind_of_session(self):
        backends = [Backend(), Backend(writer=True), Backend()]
        for backend in backends:
            self.addCleanup(backend.dispose)
        direct = Client(*backends, connection_limit=3)
        with direct.open("reader"):
            with self.assertRaises(sb.Refusal) as refusal:
                with direct.open("reader"):
                    pass
            self.assertEqual("REJECTED:CONNECTION_LIMIT", refusal.exception.outcome)
            with direct.open(writer=True):
                self.assertEqual((1, 1), (direct.connections.open("reader"), direct.connections.open("writer")))
        self.assertEqual((0, 0), (direct.connections.open("reader"), direct.connections.open("writer")))
        self.assertEqual(1, direct.counters.snapshot()["admission", "connection_limit"])
        with direct.open("reader"):
            pass

    def test_a_place_is_given_back_after_every_failure(self):
        failures = [sb.psycopg2.OperationalError("refused"), lambda: Backend(tls=False),
                    lambda: Backend(answers={statements.SESSION_SQL: sb.sql_error("XX000")})]
        direct = Client(*failures)
        for _ in failures:
            with self.assertRaises(sb.Refusal):
                with direct.open("reader"):
                    pass
        self.assertEqual((0, (0, 0)), (direct.connections.open("reader"), direct.admission.state()))

    def test_a_place_is_given_back_when_closing_fails(self):
        backend = Backend()
        self.addCleanup(backend.dispose)
        direct = Client(backend)
        with mock.patch.object(sb.client.DirectSession, "dispose", side_effect=ZeroDivisionError):
            with self.assertRaises(ZeroDivisionError):
                with direct.open("reader"):
                    pass
        self.assertEqual((0, (0, 0)), (direct.connections.open("reader"), direct.admission.state()))

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    def test_a_forked_process_is_refused_and_never_blocks(self):
        """Another thread may hold any lock of the client at the moment of the fork."""
        session, direct = opened(self, Backend())
        locks = [direct.watchdog._condition, direct.counters._lock, direct.connections._lock, direct.admission._lock]
        for lock in locks:
            lock.acquire()
        try:
            child = os.fork()
            if child == 0:
                status = 1
                try:
                    signal.alarm(5)
                    outcomes = [direct.read_once("reader", "dependency", DEPENDENCY, deadline=Deadline(5)),
                                session.protected_read("dependency", DEPENDENCY)]
                    status = 0 if [(done.outcome, done.reason) for done in outcomes] == \
                        [("REJECTED", "FORKED")] * 2 and direct.close() else 2
                finally:
                    os._exit(status)
        finally:
            for lock in locks:
                lock.release()
        self.assertEqual(0, os.waitstatus_to_exitcode(os.waitpid(child, 0)[1]))
        self.assertEqual("SATISFIED", session.protected_read("dependency", DEPENDENCY).outcome)

    def test_the_client_without_a_reader_login_uses_one_for_both(self):
        direct = sb.client.DirectClient(sb.Declarations(), user="one", passfile="/p")
        self.assertEqual(("one", "one"), (direct.user, direct.reader_user))

    def test_each_side_connects_with_its_own_login(self):
        backends = [Backend(writer=True), Backend()]
        direct = Client(*backends)
        for backend in backends:
            self.addCleanup(backend.dispose)
            with direct.open(None if backend.writer else "reader", writer=backend.writer):
                pass
        self.assertEqual(["writer_role", "reader_role"], [options["user"] for _, options in direct.connects])


class CounterTests(unittest.TestCase):
    @both
    def test_outcomes_states_and_admission_are_counted(self, caller):
        session, direct = opened(self, Backend(validations=[sb.COVERED, sb.COVERED, sb.BEHIND]))
        for _ in range(2):
            caller.read(session)
        counts = direct.counters.snapshot()
        self.assertEqual((1, 1, 1), (counts["admission", "admitted"], counts["outcome", "read", "SATISFIED", None],
                                     counts["outcome", "read", "BEHIND", None]))
        session, direct = opened(self, Backend(writer=True, answers={"COMMIT": "ROLLBACK"}))
        caller.write(session)
        counts = direct.counters.snapshot()
        self.assertEqual((1, 1), (counts["outcome", "write", "WRITE_FAILED", "ROLLED_BACK"],
                                  counts["state", "NOT_COMMITTED"]))

    @both
    def test_no_identifier_reaches_a_counter(self, caller):
        session, direct = opened(self, Backend())
        caller.read(session)
        labels = {label for labels in direct.counters.snapshot() for label in labels if label}
        for identifier in ("dependency", "reader", str(sb.KEY), "reader_role", str(sb.BACKEND)):
            self.assertNotIn(identifier, labels - {"read"})


class DiagnosticsTests(unittest.TestCase):
    """One timeout record for each caller, handed over once the outcome is fixed."""

    def recorder(self, error=None):
        recorder = types.SimpleNamespace(contexts=[])

        def submit(context):
            recorder.contexts.append(context)
            if error is not None:
                raise error

        recorder.submit = submit
        return recorder

    @both
    def test_a_timeout_of_the_wait_is_recorded_for_both_callers(self, caller):
        recorder = self.recorder()
        session, _ = opened(self, Backend(validations=[sb.BEHIND], answers={statements.WAIT_SQL: ("timeout",)}),
                            diagnostics=recorder)
        result = caller.read(session, wait_ms=1000)
        self.assertEqual(("TIMEOUT", "WAIT"), (result.outcome, result.reason))
        context, = recorder.contexts
        self.assertEqual(("dependency", "read", "wait", "TIMEOUT", "timeout"),
                         tuple(context[key] for key in ("request", "side", "phase", "outcome", "phase_result")))
        self.assertEqual(sb.END, context["target"]["lsn"])
        self.assertNotIn(DEPENDENCY, repr(context))

    @both
    def test_the_outcome_does_not_depend_on_the_diagnostics(self, caller):
        for recorder in (None, self.recorder(), self.recorder(RuntimeError("broken"))):
            session, _ = opened(self, Backend(validations=[sb.BEHIND], answers={statements.WAIT_SQL: ("timeout",)}),
                                diagnostics=recorder)
            self.assertEqual("TIMEOUT", caller.read(session, wait_ms=1000).outcome)

    @both
    def test_no_other_outcome_is_recorded(self, caller):
        for backend in (Backend(), Backend(validations=[sb.BEHIND],
                                           answers={statements.WAIT_SQL: ("not in recovery",)})):
            recorder = self.recorder()
            session, _ = opened(self, backend, diagnostics=recorder)
            caller.read(session, wait_ms=1000)
            self.assertEqual([], recorder.contexts)


if __name__ == "__main__":
    unittest.main()
