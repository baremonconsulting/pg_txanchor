"""TXA-57: one end-to-end deadline, and a bounded queue and concurrency limit for
protected reads, in the reference client.  These tests need no server.  Scripted
backends on real socket pairs answer the client's statements; the read and capture
cycles, the watchdog and the admission gate are the real ones."""

import ast
import pathlib
import re
import sys
import threading
import time
import types
import unittest
import weakref
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
import scripted_backend as sb  # noqa: E402
from scripted_backend import (  # noqa: E402
    BEHIND, COVERED, Backend, Client, Clock, Deadline, Due, Refusal, Script, client, exact_token, load, opened,
    psycopg2, sql_error, statements,
)

gates, = load("admission_gate")
REQUEST, TOKEN = "request", exact_token("request")
RECEIPTS, WRITE = sb.receipts.ReceiptRead.statement, sb.receipts.WRITE_SQL
# Short enough for a quick suite, long enough for a loaded CI host.
SHORT = 0.2
SLACK = 1.5


class AsynchronousConnection:
    """An asynchronous psycopg2 connection: each step of it takes some polls."""

    def __init__(self, test, *, steps=2, stuck=False, error=None):
        self.backend = Backend(answers={statements.CANCEL_SQL: (True,)})
        test.addCleanup(self.backend.dispose)
        self.steps, self.stuck, self.error, self.left = steps, stuck, error, steps
        self.executed, self.closed, self.polls, self.asked = [], False, 0, None

    def poll(self):
        self.polls += 1
        if self.error is not None:
            raise self.error
        if self.stuck or self.left:
            self.left -= 1
            # A stuck connection waits for data that never comes; the others are ready to write.
            return sb.transport.POLL_READ if self.stuck else 2
        if self.asked is not None and self.asked() is None:
            # psycopg2 refers only weakly to the cursor whose answer it reads.
            raise psycopg2.InterfaceError("the asynchronous cursor has disappeared")
        return sb.transport.POLL_OK

    def fileno(self):
        return self.backend.fileno()

    def cursor(self):
        return AsynchronousCursor(self)

    def close(self):
        self.closed = True


class AsynchronousCursor:
    def __init__(self, connection):
        self.connection = connection

    def execute(self, sql, params):
        connection = self.connection
        connection.executed.append((sql, params, connection.polls))
        connection.left, connection.asked = connection.steps, weakref.ref(self)


class CancelTests(unittest.TestCase):
    def cancel(self, connection):
        direct = client.DirectClient(object(), user="u", passfile="/p")
        with mock.patch.object(direct, "_connect", return_value=connection) as connect:
            direct._cancel_backend("endpoint", "declaration", "role", 4242, sb.STARTED)
        return connect

    def test_the_cancel_names_the_backend_by_pid_and_start(self):
        self.assertIn("pg_catalog.pg_cancel_backend(pid)", client.CANCEL_SQL)
        self.assertIn("pg_catalog.pg_stat_activity", client.CANCEL_SQL)
        self.assertIn("pid OPERATOR(pg_catalog.=) %s AND backend_start OPERATOR(pg_catalog.=) "
                      "%s::pg_catalog.timestamptz", " ".join(client.CANCEL_SQL.split()))

    def test_cancel_runs_on_its_own_short_connection(self):
        connection = AsynchronousConnection(self)
        connect = self.cancel(connection)
        # As the role of the session: a role may cancel its own backends.
        connect.assert_called_once_with("endpoint", "declaration", user="role", cancel=True)
        # The statement is sent once the connection is established, and its answer is awaited.
        # The start time is text: a driver would write an unqualified type name after a timestamp.
        self.assertEqual([(client.CANCEL_SQL, (4242, sb.STARTED.isoformat()), 3)], connection.executed)
        self.assertEqual(6, connection.polls)
        self.assertTrue(connection.closed)

    def test_the_whole_cancel_is_bounded(self):
        """Also against a server that accepts the connection and says nothing."""
        connection = AsynchronousConnection(self, stuck=True)
        start = time.monotonic()
        with mock.patch.object(client, "CANCEL_LIMIT_S", SHORT), self.assertRaises(TimeoutError):
            self.cancel(connection)
        self.assertLess(time.monotonic() - start, SHORT + SLACK)
        self.assertEqual([], connection.executed)
        self.assertTrue(connection.closed)

    def test_the_client_sleeps_until_the_connection_is_ready(self):
        """In the direction that the connection asks for; an idle loop would cost a processor."""
        connection = AsynchronousConnection(self, stuck=True)

        def answered():
            connection.stuck, connection.left = False, 0
            connection.backend.peer.send(b"answer")

        timer = threading.Timer(SHORT, answered)
        timer.start()
        self.addCleanup(timer.join)
        start = time.monotonic()
        sb.transport.finish(connection, start + 10)
        self.assertGreaterEqual(time.monotonic() - start, SHORT * 0.9)
        self.assertLessEqual(connection.polls, 3)

    def test_the_shortest_connect_timeout_that_libpq_keeps(self):
        self.assertEqual([2, 2, 1, 1],
                         [client.connect_minimum(version) for version in (160010, 169999, 170000, 190000)])

    def test_a_cancel_that_was_answered_did_not_fail(self):
        direct = client.DirectClient(object(), user="u", passfile="/p")
        with mock.patch.object(direct, "_connect", return_value=AsynchronousConnection(self)):
            self.assertTrue(direct.cancels.start("reader", lambda: direct._cancel_backend(
                "endpoint", "declaration", "role", 4242, sb.STARTED)))
            self.assertTrue(direct.cancels.join(5))
        self.assertEqual({}, direct.counters.snapshot())

    def test_a_failing_cancel_is_only_counted(self):
        direct = client.DirectClient(object(), user="u", passfile="/p")
        for error in (psycopg2.OperationalError("refused"), OSError("no route"), TimeoutError("late")):
            with mock.patch.object(direct, "_connect", side_effect=error):
                self.assertTrue(direct.cancels.start("reader", lambda: direct._cancel_backend(
                    "endpoint", "declaration", "role", 4242, sb.STARTED)))
                self.assertTrue(direct.cancels.join(5))
        self.assertEqual({("deadline", "cancel_failed"): 3}, direct.counters.snapshot())
        self.assertEqual(0, direct.connections.open("reader"))

    def test_connection_options(self):
        endpoint = types.SimpleNamespace(host="writer.invalid", address="127.0.0.1", port=5432,
                                         ca=pathlib.Path("/ca/writer"))
        declaration = types.SimpleNamespace(database="postgres")
        direct = client.DirectClient(object(), user="u", passfile="/p")
        calls = []
        with mock.patch.object(client.psycopg2, "connect", lambda **options: calls.append(options)):
            direct._connect(endpoint, declaration)
            direct._connect(endpoint, declaration, timeout=2, user="r")
            direct._connect(endpoint, declaration, user="r", cancel=True)
        self.assertEqual([5, 2, None], [options.get("connect_timeout") for options in calls])
        self.assertEqual([None, None, 1], [options.get("async_") for options in calls])
        self.assertEqual(["u", "r", "r"], [options["user"] for options in calls])
        self.assertEqual(["txa4-direct", "txa4-direct", "txa4-cancel"],
                         [options["application_name"] for options in calls])
        for options in calls:
            self.assertEqual(("verify-full", "require"), (options["sslmode"], options["channel_binding"]))
        # The statement timeout of the server is the one of the statements that each kind sends.
        self.assertEqual(["65s", "65s", "1s"], [re.search(r"statement_timeout=(\S+)", options["options"])[1]
                                                for options in calls])


class OpenTests(unittest.TestCase):
    """Admission, connect timeout and session validation of DirectClient.open."""

    def make(self, *backends, **options):
        def fresh(writer):
            backend = Backend(writer=writer)
            self.addCleanup(backend.dispose)
            return backend

        direct = Client(**options)
        if backends:
            direct.backends = list(backends)
        else:
            # A new backend for every connection, in the role of its endpoint.
            direct.backends = types.SimpleNamespace(pop=lambda index: fresh(direct.dials[-1] == "writer"))
        return direct

    def hold(self, direct, label="reader", **options):
        """Open a session in a thread and keep it until released."""
        opened, release, failures = threading.Event(), threading.Event(), []

        def run():
            try:
                with direct.open(label, **options):
                    opened.set()
                    release.wait(10)
            except BaseException as error:  # reported by the test
                failures.append(error)
                opened.set()

        thread = threading.Thread(target=run)
        thread.start()
        self.assertTrue(opened.wait(5))
        self.addCleanup(thread.join)
        self.addCleanup(release.set)
        return release, thread, failures

    def refusal(self, direct, label="reader", **options):
        with self.assertRaises(Refusal) as caught:
            with direct.open(label, **options):
                pass
        return caught.exception.outcome

    def test_every_client_has_finite_limits(self):
        direct = client.DirectClient(sb.Declarations(), user="u", passfile="/p")
        self.assertEqual((8, 16, 32), (direct.admission.limit, direct.admission.queue_limit, direct.connections.limit))

    def test_limits_are_validated(self):
        for options in (dict(read_limit=0), dict(read_limit=True), dict(read_limit=None, read_queue=0),
                        dict(read_limit=2, read_queue=-1), dict(read_reserve_s=-0.1), dict(read_reserve_s=60),
                        dict(read_reserve_s=float("nan")), dict(read_reserve_s=float("inf")),
                        dict(read_reserve_s="1"), dict(connection_limit=None), dict(connection_limit=0),
                        dict(connection_limit=2)):
            with self.subTest(options=options), self.assertRaises(ValueError):
                client.DirectClient(sb.Declarations(), user="u", passfile="/p", **options)

    def test_connect_timeout_follows_the_remaining_budget(self):
        clock = Clock()
        direct = self.make(read_reserve_s=0)
        for budget, expected in ((0.3, 1), (2.2, 3), (30, 5)):
            with direct.open("reader", deadline=Deadline(budget, clock=clock)):
                pass
            self.assertEqual(expected, direct.connects[-1][1]["timeout"])

    def test_an_expired_deadline_never_connects(self):
        clock = Clock()
        direct = self.make()
        deadline = Deadline(1, clock=clock)
        clock.now += 1
        self.assertEqual("TIMEOUT", self.refusal(direct, deadline=deadline))
        self.assertEqual([], direct.dials)

    def test_connect_failure_after_the_deadline_is_a_timeout(self):
        clock = Clock()

        def late():
            clock.now += 2
            return psycopg2.OperationalError("timeout expired")

        direct = self.make(late, psycopg2.OperationalError("refused"), read_reserve_s=0)
        self.assertEqual("TIMEOUT", self.refusal(direct, deadline=Deadline(1, clock=clock)))
        self.assertEqual(1, len(direct.dials))
        self.assertEqual("AUTHORITY_UNKNOWN", self.refusal(direct, deadline=Deadline(5)))

    def test_full_queue_is_rejected_at_once_without_a_connection(self):
        direct = self.make(read_limit=1, read_queue=0, admission_log=True)
        self.hold(direct)
        self.assertEqual("REJECTED", self.refusal(direct, deadline=Deadline(10)))
        self.assertEqual(["admit", "reject"], [event["event"] for event in direct.admission.events])
        self.assertEqual(1, len(direct.dials))

    def test_queue_time_counts_towards_the_deadline(self):
        direct = self.make(read_limit=1, read_queue=1, read_reserve_s=0)
        self.hold(direct)
        start = time.monotonic()
        self.assertEqual("TIMEOUT", self.refusal(direct, deadline=Deadline(SHORT)))
        self.assertGreaterEqual(time.monotonic() - start, SHORT * 0.9)
        self.assertEqual(1, len(direct.dials))
        self.assertEqual((1, 0), direct.admission.state())

    def test_a_queued_read_leaves_the_queue_when_only_its_reserve_is_left(self):
        # A read admitted later could not wait at all: the WAIT keeps the reserve.
        direct = self.make(read_limit=1, read_queue=1, read_reserve_s=SHORT)
        self.hold(direct)
        start, deadline = time.monotonic(), Deadline(3 * SHORT)
        with mock.patch.object(direct.admission, "admit", wraps=direct.admission.admit) as admit:
            self.assertEqual("TIMEOUT", self.refusal(direct, deadline=deadline))
        self.assertGreaterEqual(time.monotonic() - start, 1.8 * SHORT)
        self.assertAlmostEqual(deadline.at - SHORT, admit.call_args.args[0].deadline, places=3)
        self.assertEqual(1, len(direct.dials))

    def test_a_read_without_time_for_its_reserve_never_queues(self):
        direct = self.make(read_limit=1, read_queue=1, read_reserve_s=1.0, admission_log=True)
        self.hold(direct)
        self.assertEqual("TIMEOUT", self.refusal(direct, deadline=Deadline(0.5)))
        self.assertEqual(["admit", "late"], [event["event"] for event in direct.admission.events])
        self.assertEqual((1, 0), direct.admission.state())

    def test_a_queued_open_takes_the_released_slot(self):
        direct = self.make(read_limit=1, read_queue=1)
        release, thread, _ = self.hold(direct)
        threading.Timer(SHORT, release.set).start()
        with direct.open("reader", deadline=Deadline(10)):
            self.assertEqual((1, 0), direct.admission.state())
        thread.join(5)
        self.assertEqual((0, 0), direct.admission.state())
        self.assertEqual(2, len(direct.dials))

    def test_writers_do_not_take_a_slot_of_the_readers(self):
        direct = self.make(read_limit=1, read_queue=0)
        self.hold(direct)
        with direct.open(writer=True, deadline=Deadline(10)):
            pass
        self.assertEqual(["reader", "writer"], direct.dials)

    def test_the_slot_is_released_when_connect_fails(self):
        direct = self.make(psycopg2.OperationalError("refused"), read_limit=1, read_queue=0)
        self.assertEqual("AUTHORITY_UNKNOWN", self.refusal(direct, deadline=Deadline(5)))
        self.assertEqual((0, 0), direct.admission.state())

    def test_a_connection_made_after_the_deadline_is_closed_unused(self):
        # libpq counts connect_timeout in whole seconds, so a connect can end after the deadline.
        clock, backend = Clock(), Backend()
        self.addCleanup(backend.dispose)

        def late():
            clock.now += 1.4
            return backend

        direct = self.make(late, read_limit=1, read_reserve_s=0)
        self.assertEqual("TIMEOUT", self.refusal(direct, deadline=Deadline(1, clock=clock)))
        self.assertEqual(([], 1), (backend.statements(), backend.closed))
        self.assertEqual((0, 0), direct.admission.state())

    def test_validation_that_hangs_is_cut_at_the_deadline(self):
        for sql in (statements.SESSION_SQL, statements.NEGOTIATE_SQL, statements.IDENTITY_SQL):
            with self.subTest(sql=sql.split()[:2]):
                backend = Backend()
                self.addCleanup(backend.dispose)
                backend.answers[sql] = backend.cut
                direct = self.make(backend, read_reserve_s=0)
                direct.watchdog._grace = SHORT
                start = time.monotonic()
                self.assertEqual("TIMEOUT", self.refusal(direct, deadline=Deadline(SHORT)))
                self.assertLess(time.monotonic() - start, 2 * SHORT + SLACK)
                self.assertEqual(sql, backend.statements()[-1])

    def test_admission_events_are_kept_only_on_request(self):
        self.assertIsNone(self.make(read_limit=2).admission.events)
        direct = self.make(read_limit=2, admission_log=True)
        with direct.open("reader", deadline=Deadline(5)):
            pass
        self.assertEqual(["admit", "leave"], [event["event"] for event in direct.admission.events])


class GateRecordTests(unittest.TestCase):
    def test_a_gate_without_a_record_still_admits_in_order(self):
        gate = gates.AdmissionGate(limit=1, queue_limit=1, record=False)
        self.assertIsNone(gate.events)
        self.assertEqual("admitted", gate.enter(time.monotonic() + 5, "a").status)
        result = []
        waiter = threading.Thread(target=lambda: result.append(gate.enter(time.monotonic() + 5, "b")))
        waiter.start()
        self.assertTrue(gate.wait_until(lambda active, queued: queued == 1, 5))
        self.assertEqual("rejected", gate.enter(time.monotonic() + 5, "c").status)
        gate.leave("a")
        waiter.join(5)
        self.assertEqual("admitted", result[0].status)
        gate.leave("b")
        self.assertEqual((0, 0), gate.state())

    def test_the_default_gate_keeps_its_record(self):
        gate = gates.AdmissionGate(limit=1, queue_limit=0)
        gate.enter(time.monotonic() + 5, "a")
        self.assertEqual(["admit"], [event["event"] for event in gate.events])


class ReadTests(unittest.TestCase):
    def reader(self, *, wait="success", validations=(BEHIND, COVERED), deadline=None, cancel=None, reserve=1.0,
               diagnostics=None, answers=None):
        backend = Backend(validations=validations, answers=answers)
        backend.answers[statements.WAIT_SQL] = wait if callable(wait) else (wait,)
        session, direct = opened(self, backend, deadline=deadline, cancel=cancel, read_reserve_s=reserve,
                                 diagnostics=diagnostics)
        # Long enough for the cancel alone to end a statement.
        direct.watchdog._grace = 5
        backend.log.clear()
        return session, backend

    @staticmethod
    def read(session, wait_ms=60000):
        return session.protected_read(REQUEST, TOKEN, wait_ms=wait_ms)

    def wait_timeout(self, backend):
        (params,) = [params for sql, params in backend.log if sql == statements.WAIT_SQL]
        return int(params[1].removesuffix("ms"))

    def test_the_wait_ends_before_the_deadline_by_the_reserve(self):
        session, backend = self.reader(deadline=Deadline(10), reserve=1.0)
        self.assertEqual("SATISFIED", self.read(session).outcome)
        self.assertTrue(8800 <= self.wait_timeout(backend) <= 9000, self.wait_timeout(backend))

    def test_a_shorter_wait_is_kept(self):
        session, backend = self.reader(deadline=Deadline(10))
        self.read(session, 1500)
        self.assertEqual(1500, self.wait_timeout(backend))

    def test_no_time_left_to_wait_is_a_timeout_without_waiting(self):
        """The session was opened in time, and only the reserve is left when the WAIT would begin."""
        clock = Clock()
        session, backend = self.reader(deadline=Deadline(3, clock=clock), reserve=1.5)
        clock.now += 1.5
        result = self.read(session)
        self.assertEqual(("TIMEOUT", "RESERVE"), (result.outcome, result.reason))
        self.assertNotIn(statements.WAIT_SQL, backend.statements())

    def test_a_read_that_does_not_wait_stays_behind(self):
        session, _ = self.reader(validations=(BEHIND,), deadline=Deadline(10))
        self.assertEqual("BEHIND", session.protected_read(REQUEST, TOKEN).outcome)

    def test_an_expired_deadline_starts_no_statement(self):
        clock = Clock()
        session, backend = self.reader(deadline=Deadline(2, clock=clock))
        clock.now += 2
        self.assertEqual("TIMEOUT", self.read(session, 1000).outcome)
        self.assertEqual([], backend.statements())

    def test_the_watchdog_cancel_is_a_timeout_not_cancelled(self):
        due, cancelled = Due(), threading.Event()

        def wait(params):
            cancelled.wait(10)
            return sql_error("57014", "canceling statement due to user request")

        session, backend = self.reader(wait=due.during(wait), deadline=due, cancel=cancelled.set, reserve=0.0)
        self.assertEqual("TIMEOUT", self.read(session).outcome)
        self.assertTrue(backend.closed)

    def test_a_cancel_from_elsewhere_stays_cancelled(self):
        session, _ = self.reader(wait=lambda params: sql_error("57014"))
        self.assertEqual("CANCELLED", self.read(session, 1000).outcome)

    def test_a_cut_socket_is_a_timeout(self):
        due, hung = Due(), threading.Event()
        self.addCleanup(hung.set)
        session, backend = self.reader(deadline=due, cancel=hung.wait, reserve=0.0)
        session._client.watchdog._grace = SHORT
        backend.answers[statements.WAIT_SQL] = due.during(backend.cut)
        start = time.monotonic()
        self.assertEqual("TIMEOUT", self.read(session).outcome)
        self.assertLess(time.monotonic() - start, 2 * SHORT + SLACK)

    def test_a_deadline_passed_during_the_wait_starts_no_snapshot(self):
        due = Due()
        session, backend = self.reader(wait=due.during(("success",)), deadline=due, reserve=0.0)
        self.assertEqual("TIMEOUT", self.read(session).outcome)
        self.assertIn(statements.WAIT_SQL, backend.statements())
        self.assertNotIn(RECEIPTS, backend.statements())
        self.assertTrue(backend.closed)

    def test_a_result_decided_after_the_deadline_is_never_satisfied(self):
        due = Due()
        session, backend = self.reader(deadline=due, reserve=0.0)
        backend.answers[statements.OBSERVE_SQL] = Script(None, None, due.during())
        self.assertEqual("TIMEOUT", self.read(session).outcome)
        self.assertIn(RECEIPTS, backend.statements())

    def test_the_wait_timeout_still_reaches_the_diagnostics(self):
        recorder = types.SimpleNamespace(contexts=[])
        recorder.submit = recorder.contexts.append
        session, _ = self.reader(wait="timeout", validations=(BEHIND,), deadline=Deadline(10), diagnostics=recorder)
        self.assertEqual("TIMEOUT", self.read(session, 2000).outcome)
        self.assertEqual(1, len(recorder.contexts))
        self.assertEqual(("read", "wait", "TIMEOUT", "timeout"),
                         tuple(recorder.contexts[0][key] for key in ("side", "phase", "outcome", "phase_result")))

    def test_a_wait_that_succeeded_is_never_reported_as_a_timeout(self):
        recorder = types.SimpleNamespace(contexts=[])
        recorder.submit = recorder.contexts.append
        due = Due()
        session, _ = self.reader(wait=due.during(("success",)), deadline=due, reserve=0.0, diagnostics=recorder)
        self.assertEqual("TIMEOUT", self.read(session).outcome)
        self.assertEqual([], recorder.contexts)


class CaptureTests(unittest.TestCase):
    def writer(self, answers=None, *, deadline=None, cancel=None, grace=5):
        backend = Backend(writer=True, answers=answers)
        session, direct = opened(self, backend, deadline=deadline, cancel=cancel)
        direct.watchdog._grace = grace
        return session, backend

    def expect(self, session, outcome, token=None, *, expired, state):
        result = session.capture(REQUEST, "op")
        self.assertEqual((outcome, token, expired, state),
                         (result.outcome, result.token, result.expired, result.state))

    def test_within_the_deadline_the_token_is_exact(self):
        session, backend = self.writer(deadline=Deadline(10))
        self.expect(session, "EXACT", TOKEN, expired=False, state="COMMITTED")
        self.assertIn("COMMIT", backend.statements())

    def test_expiry_before_commit_never_sends_commit(self):
        due = Due()
        session, backend = self.writer({WRITE: due.during()}, deadline=due)
        self.expect(session, "TIMEOUT", expired=True, state="NOT_COMMITTED")
        self.assertNotIn("COMMIT", backend.statements())
        self.assertTrue(backend.closed)

    def test_a_cancelled_blocked_write_is_a_timeout(self):
        due, cancelled = Due(), threading.Event()

        def write(params):
            cancelled.wait(10)
            return sql_error("57014", "canceling statement due to user request")

        session, backend = self.writer({WRITE: due.during(write)}, deadline=due, cancel=cancelled.set)
        self.expect(session, "TIMEOUT", expired=True, state="NOT_COMMITTED")
        self.assertNotIn("COMMIT", backend.statements())

    def test_a_cancelled_commit_wait_keeps_the_exact_token(self):
        due, cancelled = Due(), threading.Event()

        def commit(params):
            # PostgreSQL ends the synchronous-replication wait with a WARNING; COMMIT succeeds.
            self.assertTrue(cancelled.wait(10))
            return "COMMIT"

        session, backend = self.writer({"COMMIT": due.during(commit)}, deadline=due, cancel=cancelled.set)
        self.expect(session, "EXACT", TOKEN, expired=True, state="COMMITTED")
        sent = backend.statements()
        self.assertLess(sent.index("COMMIT"), sent.index(statements.TAKE_SQL))
        self.assertTrue(backend.closed)

    def test_a_commit_that_never_answers_is_unknown(self):
        due, hung = Due(), threading.Event()
        self.addCleanup(hung.set)
        session, backend = self.writer(deadline=due, cancel=hung.wait, grace=SHORT)
        backend.answers["COMMIT"] = due.during(backend.cut)
        self.expect(session, "COMMIT_UNKNOWN", expired=True, state="UNKNOWN")
        self.assertGreaterEqual(time.monotonic() - due.at, SHORT)
        self.assertLess(time.monotonic() - due.at, SHORT + SLACK)

    def test_a_cut_take_after_commit_has_no_token(self):
        due, cancelled = Due(), threading.Event()

        def commit(params):
            cancelled.wait(10)
            return "COMMIT"

        session, _ = self.writer({"COMMIT": due.during(commit), statements.TAKE_SQL: sql_error("57014")},
                                 deadline=due, cancel=cancelled.set)
        self.expect(session, "COMMITTED_NO_TOKEN", expired=True, state="COMMITTED")

    def test_a_rolled_back_commit_is_still_a_failed_write(self):
        session, _ = self.writer({"COMMIT": "ROLLBACK"}, deadline=Deadline(10))
        self.expect(session, "WRITE_FAILED", expired=False, state="NOT_COMMITTED")


class SourceTests(unittest.TestCase):
    def test_the_client_never_calls_psycopg2_cancel(self):
        # connection.cancel() runs PQcancel with the interpreter lock held (psycopg2 2.9.10).
        for name in ("direct_client", "direct_transport", "backend_lease", "request_bounds"):
            tree = ast.parse((ROOT / "lab" / f"{name}.py").read_text())
            calls = [node.lineno for node in ast.walk(tree)
                     if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                     and node.func.attr == "cancel"]
            self.assertEqual([], calls, name)


if __name__ == "__main__":
    unittest.main()
