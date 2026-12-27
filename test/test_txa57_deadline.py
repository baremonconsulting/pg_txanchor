"""TXA-57: one end-to-end deadline, and a bounded queue and concurrency limit for
protected reads, in the reference client.  These tests need no server.  Stand-in
connections on real socket pairs answer the client's statements; the read and
capture cycles, the watchdog and the admission gate are the real ones."""

import ast
import importlib
import importlib.util
import json
import pathlib
import socket
import sys
import threading
import time
import types
import unittest
from datetime import datetime, timezone
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[1]
IDLE, INTRANS = 0, 2


def stand_in_psycopg2():
    """Modules that satisfy the lab imports on a host without psycopg2.  Nothing here talks to a server."""
    class Error(Exception):
        pgcode = None

    def module(name, **attributes):
        stub = types.ModuleType(name)
        stub.__path__ = []
        stub.__dict__.update(attributes)
        stub.__getattr__ = lambda attr: type(attr, (Error,), {}) if attr[:1].isupper() and not attr.isupper() else 0
        return stub

    extensions = module("psycopg2.extensions", cursor=type("cursor", (), {}),
                        connection=type("connection", (), {}), libpq_version=lambda: 0,
                        TRANSACTION_STATUS_IDLE=IDLE)
    errors, extras, sql = module("psycopg2.errors"), module("psycopg2.extras"), module("psycopg2.sql")
    root = module("psycopg2", Error=Error, extensions=extensions, errors=errors, extras=extras, sql=sql,
                  connect=lambda *args, **kwargs: None, __version__="stand-in")
    return {"psycopg2": root, "psycopg2.extensions": extensions, "psycopg2.errors": errors,
            "psycopg2.extras": extras, "psycopg2.sql": sql}


def load(*names):
    """Import lab modules; without psycopg2 behind the stand-in, which is removed again afterwards."""
    lab = str(ROOT / "lab")
    before, added = set(sys.modules), lab not in sys.path
    if added:
        sys.path.insert(0, lab)
    stand_in = importlib.util.find_spec("psycopg2") is None
    try:
        if stand_in:
            sys.modules.update(stand_in_psycopg2())
        return [importlib.import_module(name) for name in names]
    finally:
        for module in set(sys.modules) - before:
            del sys.modules[module]
        if added:
            sys.path.remove(lab)


client, gates, lineage = load("direct_client", "admission_gate", "lineage")
psycopg2 = client.psycopg2
Refusal = client.Refusal

sys.path.insert(0, str(ROOT / "test"))
from test_txa28_timeout_diagnostics import kept_negotiation  # noqa: E402  (what an open session holds)

SYSTEM = 7400000000000000001
T0 = datetime(2026, 12, 25, 12, 0, 0, tzinfo=timezone.utc)
VECTORS = json.loads((ROOT / "test/data/token_vectors_v2.json").read_text())
TOKEN = next(vector["token"] for vector in VECTORS["tokens"] if vector["parsed"] is not None)
ANCHOR = lineage.parse_exact_token(TOKEN)
POLICY = types.SimpleNamespace(
    authority=types.SimpleNamespace(system=ANCHOR.system, database=ANCHOR.database,
                                    history=types.SimpleNamespace(tli=ANCHOR.timeline, forks=())),
    revision=(1, 2, "ab" * 32))
# Short enough for a quick suite, long enough for a loaded CI host.
SHORT = 0.2
SLACK = 1.5


def sql_error(code, message="stand-in"):
    # psycopg2.Error.pgcode is read-only; a subclass supplies the code.
    return type("StandInError", (psycopg2.Error,), {"pgcode": code})(message)


class ScriptCursor:
    def __init__(self, connection):
        self.connection = connection
        self.description = None
        self.row = None
        self.statusmessage = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        conn = self.connection
        conn.log.append((sql, params))
        answer = conn.answers[sql]
        result = answer(params) if callable(answer) else answer
        if isinstance(result, Exception):
            raise result
        if sql.startswith("BEGIN"):
            conn.info.transaction_status = INTRANS
        elif sql == "COMMIT":
            conn.info.transaction_status = IDLE
        if isinstance(result, str):
            self.statusmessage = result
        elif result is not None:
            self.description, self.row = [("column",)], result

    def fetchone(self):
        return self.row


class ScriptConnection:
    """A stand-in psycopg2 connection whose descriptor is one end of a real socket pair."""

    def __init__(self, answers, *, pid=4242):
        self.answers = dict(answers)
        self.local, self.peer = socket.socketpair()
        self.log = []
        self.closed = 0
        self.autocommit = True
        self.info = types.SimpleNamespace(ssl_in_use=True, transaction_status=IDLE)
        self.pid = pid

    def fileno(self):
        return self.local.fileno()

    def get_backend_pid(self):
        return self.pid

    def cursor(self):
        return ScriptCursor(self)

    def close(self):
        if not self.closed:
            self.closed = 1
            self.local.close()

    def dispose(self):
        self.close()
        self.peer.close()

    def statements(self):
        return [sql for sql, _ in self.log]

    def cut(self):
        """Block like a statement whose answer never comes, until the socket is shut down."""
        self.local.settimeout(30)
        data = self.local.recv(1)
        return psycopg2.OperationalError("server closed the connection unexpectedly" if not data else "data")


def capture_answers(**overrides):
    answers = {
        client.IDENTITY_SQL: (str(SYSTEM), 5, 4242, T0, False),
        "BEGIN": None,
        "SELECT txanchor.arm(%s)": ("ARMED",),
        "SELECT txanchor.capture_write(%s, %s, %s)": ("CAPTURED",),
        "SELECT pg_catalog.pg_current_xact_id_if_assigned()": (str(ANCHOR.xid),),
        "COMMIT": "COMMIT",
        "SELECT txanchor.take_commit_token(%s)": (TOKEN,),
    }
    answers.update(overrides)
    return answers


def build_session(test, connection, *, writer, deadline=None, cancel=None, reserve=1.0, diagnostics=None):
    session = client.DirectSession.__new__(client.DirectSession)
    session._lease = threading.Lock()
    session._writer = writer
    session._report = None
    session._diagnostics = diagnostics
    session._waited = None
    session._connection = session._original = connection
    session._socket = client._socket_identity(connection)
    session._identity = (SYSTEM, 5, connection.pid, T0, not writer)
    session._negotiation = kept_negotiation(SYSTEM, 5, connection.pid, T0)
    session._endpoint = types.SimpleNamespace(label="writer" if writer else "reader")
    session._database = "postgres"
    session._policy = lambda: POLICY
    session._same_policy = lambda initial: None
    session._deadline = deadline
    session._cancel = cancel
    session._reserve = reserve
    test.addCleanup(connection.dispose)
    return session


class Clock:
    def __init__(self, now=100.0):
        self.now = now

    def __call__(self):
        return self.now


class DeadlineTests(unittest.TestCase):
    def test_remaining_and_expiry_follow_the_clock(self):
        clock = Clock()
        deadline = client.Deadline(5, clock=clock)
        self.assertEqual(105.0, deadline.at)
        self.assertEqual(5.0, deadline.remaining())
        self.assertFalse(deadline.expired())
        clock.now = 104.5
        self.assertAlmostEqual(0.5, deadline.remaining())
        clock.now = 105.0
        self.assertTrue(deadline.expired())
        self.assertEqual(0.0, deadline.remaining())

    def test_a_budget_is_a_positive_finite_number_of_seconds(self):
        for budget in (0.25, 1, 3600):
            client.Deadline(budget)
        for budget in (0, -1, 3600.5, float("inf"), float("nan"), True, "5", None):
            with self.subTest(budget=budget), self.assertRaises(ValueError):
                client.Deadline(budget)

    def test_the_default_clock_is_monotonic(self):
        before = time.monotonic()
        deadline = client.Deadline(2)
        self.assertLessEqual(before + 2, deadline.at)
        self.assertLessEqual(deadline.at, time.monotonic() + 2)


class WatchdogTests(unittest.TestCase):
    def pair(self):
        connection = ScriptConnection({})
        self.addCleanup(connection.dispose)
        return connection

    def test_stopped_before_the_deadline_does_nothing(self):
        connection, calls = self.pair(), []
        watchdog = client._Watchdog(client.Deadline(SHORT), connection, lambda: calls.append(1))
        watchdog.stop()
        time.sleep(SHORT * 1.5)
        self.assertEqual((False, False, []), (watchdog.fired, watchdog.shut, calls))
        connection.peer.setblocking(False)
        with self.assertRaises(BlockingIOError):
            connection.peer.recv(1)

    def test_cancels_once_at_the_deadline_from_another_thread(self):
        connection, calls = self.pair(), []
        cancelled = threading.Event()

        def cancel():
            calls.append(threading.current_thread())
            cancelled.set()

        start = time.monotonic()
        with mock.patch.object(client, "HARD_GRACE_S", 5):
            watchdog = client._Watchdog(client.Deadline(SHORT), connection, cancel)
            self.assertTrue(cancelled.wait(SHORT + SLACK))
            elapsed = time.monotonic() - start
            watchdog.stop()
        self.assertGreaterEqual(elapsed, SHORT)
        self.assertEqual(1, len(calls))
        self.assertIsNot(threading.current_thread(), calls[0])
        self.assertEqual((True, False), (watchdog.fired, watchdog.shut))

    def test_shuts_the_socket_down_when_the_statement_does_not_return(self):
        connection = self.pair()
        hung = threading.Event()
        self.addCleanup(hung.set)
        start = time.monotonic()
        with mock.patch.object(client, "HARD_GRACE_S", SHORT):
            watchdog = client._Watchdog(client.Deadline(SHORT), connection, hung.wait)
            error = connection.cut()
            elapsed = time.monotonic() - start
            watchdog.stop()
        self.assertIsInstance(error, psycopg2.Error)
        self.assertTrue(watchdog.fired and watchdog.shut)
        self.assertGreaterEqual(elapsed, 2 * SHORT)
        self.assertLess(elapsed, 2 * SHORT + SLACK)
        # The descriptor of the connection itself stays open: only its socket was shut down.
        self.assertGreaterEqual(connection.local.fileno(), 0)

    def test_without_a_cancel_it_only_shuts_down(self):
        connection = self.pair()
        with mock.patch.object(client, "HARD_GRACE_S", SHORT):
            watchdog = client._Watchdog(client.Deadline(SHORT), connection, None)
            connection.cut()
            watchdog.stop()
        self.assertTrue(watchdog.fired and watchdog.shut)

    def test_the_socket_shutdown_comes_at_the_deadline_plus_the_grace(self):
        # A watchdog that starts after the deadline shuts the socket down at the same time as
        # one started before it, not a whole grace after its own start.
        connection = self.pair()
        hung = threading.Event()
        self.addCleanup(hung.set)
        deadline = client.Deadline(SHORT)
        time.sleep(3 * SHORT)
        start = time.monotonic()
        with mock.patch.object(client, "HARD_GRACE_S", 4 * SHORT):
            watchdog = client._Watchdog(deadline, connection, hung.wait)
            connection.cut()
            elapsed = time.monotonic() - start
            watchdog.stop()
        self.assertTrue(watchdog.fired and watchdog.shut)
        self.assertLess(elapsed, 3 * SHORT)

    def test_a_closed_connection_is_never_touched(self):
        connection = self.pair()
        connection.close()
        with mock.patch.object(client, "HARD_GRACE_S", 0.01):
            watchdog = client._Watchdog(client.Deadline(0.01), connection, None)
            time.sleep(0.2)
            watchdog.stop()
        self.assertFalse(watchdog.shut)


class CancelTests(unittest.TestCase):
    def test_the_cancel_names_the_backend_by_pid_and_start(self):
        self.assertIn("pg_catalog.pg_cancel_backend(pid)", client.CANCEL_SQL)
        self.assertIn("pg_catalog.pg_stat_activity", client.CANCEL_SQL)
        self.assertIn("pid = %s AND backend_start = %s", " ".join(client.CANCEL_SQL.split()))

    def test_cancel_runs_on_its_own_short_connection(self):
        connection = ScriptConnection({client.CANCEL_SQL: (True,)})
        self.addCleanup(connection.dispose)
        direct = client.DirectClient(object(), user="u", passfile="/p")
        with mock.patch.object(direct, "_connect", return_value=connection) as connect:
            direct._cancel_backend("endpoint", "declaration", 4242, T0)
        connect.assert_called_once_with("endpoint", "declaration", timeout=client.CANCEL_TIMEOUT_S, cancel=True)
        self.assertEqual([(client.CANCEL_SQL, (4242, T0))], connection.log)
        self.assertTrue(connection.autocommit)
        self.assertTrue(connection.closed)

    def test_a_failing_cancel_is_quiet(self):
        direct = client.DirectClient(object(), user="u", passfile="/p")
        with mock.patch.object(direct, "_connect", side_effect=psycopg2.OperationalError("refused")):
            direct._cancel_backend("endpoint", "declaration", 4242, T0)

    def test_connection_options(self):
        endpoint = types.SimpleNamespace(host="writer.invalid", address="127.0.0.1", port=5432,
                                         ca=pathlib.Path("/ca/writer"))
        declaration = types.SimpleNamespace(database="postgres")
        direct = client.DirectClient(object(), user="u", passfile="/p")
        calls = []
        with mock.patch.object(client.psycopg2, "connect", lambda **options: calls.append(options)):
            direct._connect(endpoint, declaration)
            direct._connect(endpoint, declaration, timeout=2)
            direct._connect(endpoint, declaration, timeout=1, cancel=True)
        self.assertEqual([5, 2, 1], [options["connect_timeout"] for options in calls])
        self.assertEqual(["txa4-direct", "txa4-direct", "txa4-cancel"],
                         [options["application_name"] for options in calls])
        self.assertIn("statement_timeout=60s", calls[0]["options"])
        self.assertIn("statement_timeout=1s", calls[2]["options"])
        for options in calls:
            self.assertEqual(("verify-full", "require"), (options["sslmode"], options["channel_binding"]))


class Declaration:
    writer = "writer"
    database = "postgres"
    revision = (1, 2, "0123456789abcdef" + "0" * 48)

    def __init__(self):
        self.endpoints = {name: types.SimpleNamespace(label=name, route="direct", host=f"{name}.txa4.invalid",
                                                      address="127.0.0.1", port=port, ca=pathlib.Path(f"/ca/{name}"))
                          for name, port in (("writer", 55001), ("reader", 55002))}

    def endpoint(self, label, *, writer=False):
        if label not in self.endpoints or writer != (label == "writer"):
            raise Refusal("AUTHORITY_UNKNOWN")
        return self.endpoints[label]


class AuthorityFile:
    def load(self):
        return Declaration()


class OpenTests(unittest.TestCase):
    """Admission, connect timeout and session validation of DirectClient.open."""

    def make(self, **options):
        direct = client.DirectClient(AuthorityFile(), user="u", passfile="/p", **options)
        direct.dials = []

        def connect(endpoint, declaration, *, timeout=client.CONNECT_TIMEOUT_S, cancel=False):
            direct.dials.append((endpoint.label, timeout, cancel))
            connection = ScriptConnection({})
            self.addCleanup(connection.dispose)
            return connection

        def new_session(connection, endpoint, declaration, writer):
            return types.SimpleNamespace(_identity=(SYSTEM, 5, connection.pid, T0, not writer),
                                         connection=connection)

        direct._connect = connect
        direct._new_session = new_session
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

    def test_unlimited_clients_have_no_gate(self):
        direct = self.make()
        self.assertIsNone(direct.admission)
        with direct.open("reader") as session:
            self.assertIsNone(session._deadline)
        self.assertEqual([("reader", 5, False)], direct.dials)

    def test_limits_are_validated(self):
        for options in (dict(read_limit=0), dict(read_limit=True), dict(read_limit=2, read_queue=-1),
                        dict(read_queue=3), dict(read_reserve_s=-0.1), dict(read_reserve_s=60),
                        dict(read_reserve_s="1")):
            with self.subTest(options=options), self.assertRaises(ValueError):
                client.DirectClient(AuthorityFile(), user="u", passfile="/p", **options)

    def test_session_inherits_the_deadline_reserve_and_cancel(self):
        direct = self.make(read_reserve_s=0.25)
        deadline = client.Deadline(30)
        with direct.open("reader", deadline=deadline) as session:
            self.assertIs(deadline, session._deadline)
            self.assertEqual(0.25, session._reserve)
            with mock.patch.object(direct, "_cancel_backend") as cancel:
                session._cancel()
            endpoint = Declaration().endpoint("reader")
            self.assertEqual(endpoint.label, cancel.call_args.args[0].label)
            self.assertEqual((session._identity[2], T0), cancel.call_args.args[2:])

    def test_a_deadline_must_be_a_deadline(self):
        direct = self.make()
        self.assertEqual("UNSUPPORTED", self.refusal(direct, deadline=5))
        self.assertEqual([], direct.dials)

    def test_connect_timeout_follows_the_remaining_budget(self):
        clock = Clock()
        direct = self.make()
        for budget, expected in ((0.3, 1), (2.2, 3), (30, 5)):
            with direct.open("reader", deadline=client.Deadline(budget, clock=clock)):
                pass
            self.assertEqual(expected, direct.dials[-1][1])

    def test_an_expired_deadline_never_connects(self):
        clock = Clock()
        direct = self.make()
        deadline = client.Deadline(1, clock=clock)
        clock.now += 1
        self.assertEqual("TIMEOUT", self.refusal(direct, deadline=deadline))
        self.assertEqual([], direct.dials)

    def test_connect_failure_after_the_deadline_is_a_timeout(self):
        clock = Clock()
        direct = self.make()
        deadline = client.Deadline(1, clock=clock)

        def connect(endpoint, declaration, **options):
            clock.now += 2
            raise psycopg2.OperationalError("timeout expired")

        direct._connect = connect
        self.assertEqual("TIMEOUT", self.refusal(direct, deadline=deadline))
        direct._connect = lambda *args, **kwargs: (_ for _ in ()).throw(psycopg2.OperationalError("refused"))
        self.assertEqual("AUTHORITY_UNKNOWN", self.refusal(direct, deadline=client.Deadline(5)))

    def test_full_queue_is_rejected_at_once_without_a_connection(self):
        direct = self.make(read_limit=1, read_queue=0)
        self.hold(direct)
        start = time.monotonic()
        self.assertEqual("REJECTED", self.refusal(direct, deadline=client.Deadline(10)))
        self.assertLess(time.monotonic() - start, 0.5)
        self.assertEqual(1, len(direct.dials))

    def test_without_a_deadline_an_open_never_queues(self):
        direct = self.make(read_limit=1, read_queue=4)
        self.hold(direct)
        self.assertEqual("REJECTED", self.refusal(direct))
        self.assertEqual((1, 0), direct.admission.state())

    def test_queue_time_counts_towards_the_deadline(self):
        direct = self.make(read_limit=1, read_queue=1, read_reserve_s=0)
        self.hold(direct)
        start = time.monotonic()
        self.assertEqual("TIMEOUT", self.refusal(direct, deadline=client.Deadline(SHORT)))
        self.assertGreaterEqual(time.monotonic() - start, SHORT * 0.9)
        self.assertEqual(1, len(direct.dials))
        self.assertEqual((1, 0), direct.admission.state())

    def test_a_queued_read_leaves_the_queue_when_only_its_reserve_is_left(self):
        # A read admitted later could not wait at all: the WAIT keeps the reserve.
        direct = self.make(read_limit=1, read_queue=1, read_reserve_s=SHORT)
        self.hold(direct)
        start = time.monotonic()
        self.assertEqual("TIMEOUT", self.refusal(direct, deadline=client.Deadline(3 * SHORT)))
        self.assertGreaterEqual(time.monotonic() - start, 1.8 * SHORT)
        self.assertLess(time.monotonic() - start, 2.8 * SHORT)
        self.assertEqual(1, len(direct.dials))

    def test_a_read_without_time_for_its_reserve_never_queues(self):
        direct = self.make(read_limit=1, read_queue=1, read_reserve_s=1.0)
        self.hold(direct)
        start = time.monotonic()
        self.assertEqual("TIMEOUT", self.refusal(direct, deadline=client.Deadline(0.5)))
        self.assertLess(time.monotonic() - start, SHORT)
        self.assertEqual((1, 0), direct.admission.state())

    def test_a_queued_open_takes_the_released_slot(self):
        direct = self.make(read_limit=1, read_queue=1)
        release, thread, _ = self.hold(direct)
        threading.Timer(SHORT, release.set).start()
        with direct.open("reader", deadline=client.Deadline(10)):
            self.assertEqual((1, 0), direct.admission.state())
        thread.join(5)
        self.assertEqual((0, 0), direct.admission.state())
        self.assertEqual(2, len(direct.dials))

    def test_writers_are_not_limited(self):
        direct = self.make(read_limit=1, read_queue=0)
        self.hold(direct)
        with direct.open(writer=True, deadline=client.Deadline(10)):
            pass
        self.assertEqual(["reader", "writer"], [label for label, _, _ in direct.dials])

    def test_the_slot_is_released_when_connect_fails(self):
        direct = self.make(read_limit=1, read_queue=0)
        direct._connect = lambda *args, **kwargs: (_ for _ in ()).throw(psycopg2.OperationalError("refused"))
        self.assertEqual("AUTHORITY_UNKNOWN", self.refusal(direct, deadline=client.Deadline(5)))
        self.assertEqual((0, 0), direct.admission.state())

    def test_a_connection_made_after_the_deadline_is_closed_unused(self):
        # libpq counts connect_timeout in whole seconds, so a connect can end after the deadline.
        clock = Clock()
        direct = self.make(read_limit=1)
        connections, sessions = [], []

        def connect(endpoint, declaration, **options):
            clock.now += 1.4
            connection = ScriptConnection({})
            self.addCleanup(connection.dispose)
            connections.append(connection)
            return connection

        def new_session(connection, endpoint, declaration, writer):
            sessions.append(connection)
            return types.SimpleNamespace(_identity=(SYSTEM, 5, connection.pid, T0, not writer))

        direct._connect, direct._new_session = connect, new_session
        self.assertEqual("TIMEOUT", self.refusal(direct, deadline=client.Deadline(1, clock=clock)))
        self.assertEqual(([], 1), (sessions, connections[0].closed))
        self.assertEqual((0, 0), direct.admission.state())

    def test_validation_that_hangs_is_cut_at_the_deadline(self):
        direct = self.make()

        def new_session(connection, endpoint, declaration, writer):
            raise connection.cut()

        direct._new_session = new_session
        start = time.monotonic()
        with mock.patch.object(client, "HARD_GRACE_S", SHORT):
            self.assertEqual("TIMEOUT", self.refusal(direct, deadline=client.Deadline(SHORT)))
        self.assertLess(time.monotonic() - start, 2 * SHORT + SLACK)

    def test_admission_events_are_kept_only_on_request(self):
        self.assertIsNone(self.make(read_limit=2).admission.events)
        direct = self.make(read_limit=2, admission_log=True)
        with direct.open("reader", deadline=client.Deadline(5)):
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


class Observed:
    """Read-cycle collaborators that are not under test: policy files and the lineage verdicts."""

    def __init__(self, test, session, *, verdicts, release_verdict="SATISFIED", release_delay=0.0):
        self.verdicts = dict(verdicts)
        observation = lineage.Observation("reader", ANCHOR.system, ANCHOR.database, None,
                                          lineage.Point(ANCHOR.end - 8, ANCHOR.timeline),
                                          lineage.Point(ANCHOR.end - 4, ANCHOR.timeline), None, True, 4242)

        def observe(stage, token):
            return types.SimpleNamespace(stage=stage, completed=observation.completed,
                                         started=observation.started), self.verdicts[stage][1]

        def coverage(authority, observed, anchor):
            return self.verdicts[observed.stage][0]

        def release(authority, before, after, anchor, *, pre_snapshot):
            time.sleep(release_delay)
            return release_verdict

        session._observe = observe
        for name, value in (("coverage", coverage), ("eligibility", lambda *args: client.COVERED),
                            ("release", release)):
            patcher = mock.patch.object(client, name, value)
            patcher.start()
            test.addCleanup(patcher.stop)


def read_answers(wait="success", snapshot_delay=0.0, **overrides):
    def snapshot(params):
        time.sleep(snapshot_delay)
        return ("1:2:", T0, [[ANCHOR.request, "op", str(ANCHOR.xid)]])

    answers = {
        client.WAIT_SQL: (lambda params: (wait,)) if isinstance(wait, str) else wait,
        client.READ_SNAPSHOT["read committed"]: None,
        client.RECEIPTS_SQL: snapshot,
        "COMMIT": "COMMIT",
    }
    answers.update(overrides)
    return answers


BEHIND_THEN_COVERED = dict(initial=("BEHIND", "BEHIND"), after_wait=(client.COVERED, client.COVERED),
                           release=(client.COVERED, client.COVERED))
STAYS_BEHIND = dict(initial=("BEHIND", "BEHIND"), after_wait=("BEHIND", "BEHIND"))


class ReadTests(unittest.TestCase):
    def reader(self, answers, verdicts=BEHIND_THEN_COVERED, *, deadline=None, cancel=None, reserve=1.0,
               diagnostics=None, **observed):
        connection = ScriptConnection(answers)
        session = build_session(self, connection, writer=False, deadline=deadline, cancel=cancel,
                                reserve=reserve, diagnostics=diagnostics)
        Observed(self, session, verdicts=verdicts, **observed)
        return session, connection

    def wait_timeout(self, connection):
        (params,) = [params for sql, params in connection.log if sql == client.WAIT_SQL]
        return int(params[1].removesuffix("ms"))

    def test_without_a_deadline_nothing_changes(self):
        session, connection = self.reader(read_answers())
        result = session.protected_read(ANCHOR.request, TOKEN, wait_ms=60000)
        self.assertEqual("SATISFIED", result.outcome)
        self.assertEqual(60000, self.wait_timeout(connection))
        self.assertFalse(connection.closed)

    def test_the_wait_ends_before_the_deadline_by_the_reserve(self):
        session, connection = self.reader(read_answers(), deadline=client.Deadline(10), reserve=1.0)
        self.assertEqual("SATISFIED", session.protected_read(ANCHOR.request, TOKEN, wait_ms=60000).outcome)
        self.assertTrue(8800 <= self.wait_timeout(connection) <= 9000, self.wait_timeout(connection))

    def test_a_shorter_wait_is_kept(self):
        session, connection = self.reader(read_answers(), deadline=client.Deadline(10))
        session.protected_read(ANCHOR.request, TOKEN, wait_ms=1500)
        self.assertEqual(1500, self.wait_timeout(connection))

    def test_no_time_left_to_wait_is_a_timeout_without_waiting(self):
        session, connection = self.reader(read_answers(), deadline=client.Deadline(0.5), reserve=1.0)
        self.assertEqual("TIMEOUT", session.protected_read(ANCHOR.request, TOKEN, wait_ms=60000).outcome)
        self.assertNotIn(client.WAIT_SQL, connection.statements())

    def test_a_read_that_does_not_wait_stays_behind(self):
        session, _ = self.reader(read_answers(), STAYS_BEHIND, deadline=client.Deadline(10))
        self.assertEqual("BEHIND", session.protected_read(ANCHOR.request, TOKEN).outcome)

    def test_an_expired_deadline_starts_no_statement(self):
        clock = Clock()
        deadline = client.Deadline(1, clock=clock)
        clock.now += 1
        session, connection = self.reader(read_answers(), deadline=deadline)
        self.assertEqual("TIMEOUT", session.protected_read(ANCHOR.request, TOKEN, wait_ms=1000).outcome)
        self.assertEqual([], connection.log)

    def test_the_watchdog_cancel_is_a_timeout_not_cancelled(self):
        cancelled = threading.Event()

        def wait(params):
            cancelled.wait(10)
            return sql_error("57014", "canceling statement due to user request")

        session, connection = self.reader(read_answers(wait=wait), deadline=client.Deadline(SHORT),
                                          cancel=cancelled.set, reserve=0.0)
        with mock.patch.object(client, "HARD_GRACE_S", 5):
            result = session.protected_read(ANCHOR.request, TOKEN, wait_ms=60000)
        self.assertEqual("TIMEOUT", result.outcome)
        self.assertTrue(connection.closed)

    def test_a_cancel_without_a_deadline_stays_cancelled(self):
        session, _ = self.reader(read_answers(wait=lambda params: sql_error("57014")))
        self.assertEqual("CANCELLED", session.protected_read(ANCHOR.request, TOKEN, wait_ms=1000).outcome)

    def test_a_cut_socket_is_a_timeout(self):
        hung = threading.Event()
        self.addCleanup(hung.set)
        holder = {}
        session, connection = self.reader(read_answers(wait=lambda params: holder["connection"].cut()),
                                          deadline=client.Deadline(SHORT), cancel=hung.wait, reserve=0.0)
        holder["connection"] = connection
        start = time.monotonic()
        with mock.patch.object(client, "HARD_GRACE_S", SHORT):
            result = session.protected_read(ANCHOR.request, TOKEN, wait_ms=60000)
        self.assertEqual("TIMEOUT", result.outcome)
        self.assertLess(time.monotonic() - start, 2 * SHORT + SLACK)

    def test_a_deadline_passed_during_the_wait_starts_no_snapshot(self):
        def wait(params):
            time.sleep(SHORT * 1.5)
            return ("success",)

        session, connection = self.reader(read_answers(wait=wait), deadline=client.Deadline(SHORT),
                                          cancel=lambda: None, reserve=0.0)
        with mock.patch.object(client, "HARD_GRACE_S", 5):
            self.assertEqual("TIMEOUT", session.protected_read(ANCHOR.request, TOKEN, wait_ms=60000).outcome)
        self.assertNotIn(client.RECEIPTS_SQL, connection.statements())
        self.assertTrue(connection.closed)

    def test_a_result_decided_after_the_deadline_is_never_satisfied(self):
        session, connection = self.reader(read_answers(), deadline=client.Deadline(SHORT), reserve=0.0,
                                          cancel=lambda: None, release_delay=SHORT * 1.5)
        with mock.patch.object(client, "HARD_GRACE_S", 5):
            self.assertEqual("TIMEOUT", session.protected_read(ANCHOR.request, TOKEN, wait_ms=60000).outcome)
        self.assertIn(client.RECEIPTS_SQL, connection.statements())

    def test_the_wait_timeout_still_reaches_the_diagnostics(self):
        recorder = types.SimpleNamespace(contexts=[])
        recorder.submit = recorder.contexts.append
        session, _ = self.reader(read_answers(wait="timeout"), STAYS_BEHIND, deadline=client.Deadline(10),
                                 diagnostics=recorder)
        session._waited = None
        self.assertEqual("TIMEOUT", session.protected_read(ANCHOR.request, TOKEN, wait_ms=2000).outcome)
        self.assertEqual(1, len(recorder.contexts))
        self.assertEqual(("read", "wait", "TIMEOUT", "timeout"),
                         tuple(recorder.contexts[0][key] for key in ("side", "phase", "outcome", "phase_result")))


    def test_a_wait_that_succeeded_is_never_reported_as_a_timeout(self):
        recorder = types.SimpleNamespace(contexts=[])
        recorder.submit = recorder.contexts.append

        def wait(params):
            time.sleep(SHORT * 1.5)
            return ("success",)

        session, _ = self.reader(read_answers(wait=wait), deadline=client.Deadline(SHORT), cancel=lambda: None,
                                 reserve=0.0, diagnostics=recorder)
        with mock.patch.object(client, "HARD_GRACE_S", 5):
            self.assertEqual("TIMEOUT", session.protected_read(ANCHOR.request, TOKEN, wait_ms=60000).outcome)
        self.assertEqual([], recorder.contexts)


class CaptureTests(unittest.TestCase):
    def writer(self, answers, *, deadline=None, cancel=None):
        connection = ScriptConnection(answers)
        session = build_session(self, connection, writer=True, deadline=deadline, cancel=cancel)
        anchor = types.SimpleNamespace(request=ANCHOR.request, xid=ANCHOR.xid, system=ANCHOR.system,
                                       database=ANCHOR.database, timeline=ANCHOR.timeline, ancestry="anc",
                                       token=TOKEN)
        for name, value in (("parse_exact_token", lambda token: anchor), ("ancestry_digest", lambda forks: "anc")):
            patcher = mock.patch.object(client, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        return session, connection

    def capture(self, session, grace=5):
        with mock.patch.object(client, "HARD_GRACE_S", grace):
            return session.capture(ANCHOR.request, "op")

    def test_without_a_deadline_nothing_changes(self):
        session, connection = self.writer(capture_answers())
        self.assertEqual(client.CaptureResult("EXACT", TOKEN, expired=False), self.capture(session))
        self.assertIn("COMMIT", connection.statements())

    def test_within_the_deadline_the_token_is_exact(self):
        session, _ = self.writer(capture_answers(), deadline=client.Deadline(10), cancel=lambda: None)
        self.assertEqual(client.CaptureResult("EXACT", TOKEN, expired=False), self.capture(session))

    def test_expiry_before_commit_never_sends_commit(self):
        def write(params):
            time.sleep(SHORT * 1.5)
            return ("CAPTURED",)

        session, connection = self.writer(capture_answers(**{"SELECT txanchor.capture_write(%s, %s, %s)": write}),
                                          deadline=client.Deadline(SHORT), cancel=lambda: None)
        result = self.capture(session)
        self.assertEqual(client.CaptureResult("TIMEOUT", None, expired=True), result)
        self.assertNotIn("COMMIT", connection.statements())
        self.assertTrue(connection.closed)

    def test_a_cancelled_blocked_write_is_a_timeout(self):
        cancelled = threading.Event()

        def write(params):
            cancelled.wait(10)
            return sql_error("57014", "canceling statement due to user request")

        session, connection = self.writer(capture_answers(**{"SELECT txanchor.capture_write(%s, %s, %s)": write}),
                                          deadline=client.Deadline(SHORT), cancel=cancelled.set)
        self.assertEqual("TIMEOUT", self.capture(session).outcome)
        self.assertNotIn("COMMIT", connection.statements())

    def test_a_cancelled_commit_wait_keeps_the_exact_token(self):
        cancelled = threading.Event()

        def commit(params):
            # PostgreSQL ends the synchronous-replication wait with a WARNING; COMMIT succeeds.
            cancelled.wait(10)
            return "COMMIT"

        session, connection = self.writer(capture_answers(COMMIT=commit), deadline=client.Deadline(SHORT),
                                          cancel=cancelled.set)
        start = time.monotonic()
        result = self.capture(session)
        self.assertEqual(client.CaptureResult("EXACT", TOKEN, expired=True), result)
        self.assertLess(time.monotonic() - start, SHORT + SLACK)
        statements = connection.statements()
        self.assertLess(statements.index("COMMIT"), statements.index("SELECT txanchor.take_commit_token(%s)"))
        self.assertTrue(connection.closed)

    def test_a_commit_that_never_answers_is_unknown(self):
        hung = threading.Event()
        self.addCleanup(hung.set)
        holder = {}
        session, connection = self.writer(capture_answers(COMMIT=lambda params: holder["connection"].cut()),
                                          deadline=client.Deadline(SHORT), cancel=hung.wait)
        holder["connection"] = connection
        start = time.monotonic()
        result = self.capture(session, grace=SHORT)
        self.assertEqual(client.CaptureResult("COMMIT_UNKNOWN", None, expired=True), result)
        elapsed = time.monotonic() - start
        self.assertGreaterEqual(elapsed, 2 * SHORT)
        self.assertLess(elapsed, 2 * SHORT + SLACK)

    def test_a_cut_take_after_commit_has_no_token(self):
        cancelled = threading.Event()

        def commit(params):
            cancelled.wait(10)
            return "COMMIT"

        session, _ = self.writer(capture_answers(**{"COMMIT": commit,
                                                    "SELECT txanchor.take_commit_token(%s)":
                                                        lambda params: sql_error("57014")}),
                                 deadline=client.Deadline(SHORT), cancel=cancelled.set)
        self.assertEqual(client.CaptureResult("COMMITTED_NO_TOKEN", None, expired=True), self.capture(session))

    def test_a_rolled_back_commit_is_still_a_failed_write(self):
        session, _ = self.writer(capture_answers(COMMIT="ROLLBACK"), deadline=client.Deadline(10),
                                 cancel=lambda: None)
        self.assertEqual(client.CaptureResult("WRITE_FAILED", None, expired=False), self.capture(session))


class SourceTests(unittest.TestCase):
    def test_the_client_never_calls_psycopg2_cancel(self):
        # connection.cancel() runs PQcancel with the interpreter lock held (psycopg2 2.9.10).
        tree = ast.parse((ROOT / "lab/direct_client.py").read_text())
        calls = [node.lineno for node in ast.walk(tree)
                 if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "cancel"]
        self.assertEqual([], calls)


if __name__ == "__main__":
    unittest.main()
