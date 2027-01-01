"""The cases of the shared-core suite (TXA-61), without a server.

The relay finds a statement by its beginning, and the audit reads the server's log by the texts of
the statements.  Both have to know what the client really sends: these tests take it from cycles of
either caller on a scripted backend."""

import itertools
import json
import sys
import tempfile
import threading
import time
import unittest
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
import scripted_backend as sb  # noqa: E402
from test_txa61_client import CALLERS as CLIENTS  # noqa: E402

cases, driver, audit, plan = sb.load("shared_core_cases", "verify_shared_core", "audit_shared_core", "shared_core_plan")
backend_lease, admission_gate = sb.load("backend_lease", "admission_gate")
CALLERS = {caller.name: caller for caller in cases.CALLERS.values()}


def literal(value):
    if isinstance(value, list):
        return f"ARRAY[{', '.join(map(literal, value))}]"
    return str(value) if isinstance(value, int) else f"'{value}'"


def text_of(sql, params):
    return sql % tuple(map(literal, params)) if params else sql


def sent(backend):
    """The statements as a server logs them: with their values, in single spaces."""
    return [" ".join(text_of(sql, params).split()) for sql, params in backend.log]


def kind(sql):
    found = [(name, match[1]) for name, pattern in audit.STATEMENTS if (match := pattern.fullmatch(sql))]
    assert len(found) == 1, (sql, found)
    return found[0]


class StatementTests(unittest.TestCase):
    OPENING = ["settings", "negotiation", "identity"]

    def write(self, caller):
        backend = sb.Backend(writer=True)
        session, _ = sb.opened(self, backend)
        self.assertEqual("EXACT", caller.write(session).outcome)
        return sent(backend)

    def read(self, caller):
        backend = sb.Backend(validations=(sb.BEHIND, sb.COVERED, sb.COVERED))
        session, _ = sb.opened(self, backend)
        self.assertEqual("SATISFIED", caller.read(session, wait_ms=100).outcome)
        return sent(backend)

    def test_the_audit_knows_every_statement_of_a_cycle(self):
        for caller in CLIENTS:
            with self.subTest(caller=caller.name):
                role = ["role"] * (caller.name == "application")
                kinds = [kind(sql) for sql in self.write(caller)]
                self.assertEqual([*self.OPENING, *role, *audit.WRITE_CHAIN], [name for name, _ in kinds])
                key = "request" if caller.name == "receipt" else str(sb.KEY)
                self.assertEqual({"arm": "request", "write": key, "take": "request"},
                                 {name: names for name, names in kinds if names})
                kinds = [kind(sql) for sql in self.read(caller)]
                self.assertEqual([*self.OPENING, "role", "observation", "wait", "observation", "read-begin", "read",
                                  "commit", "observation"], [name for name, _ in kinds])
                key = "dependency" if caller.name == "receipt" else str(sb.KEY)
                self.assertEqual({"observation": sb.exact_token("dependency"), "read": key},
                                 {name: names for name, names in kinds if names})

    def test_the_relay_finds_each_statement_by_its_beginning(self):
        for caller in CLIENTS:
            for statements, find in ((self.write(caller), cases.write_statements),
                                     (self.read(caller), cases.read_statements)):
                for name, beginning in find(CALLERS[caller.name]).items():
                    with self.subTest(caller=caller.name, statement=name):
                        found = {kind(sql)[0] for sql in statements if sql.startswith(beginning)}
                        expected = audit.MOVED.get(name, name)
                        if find is cases.read_statements and name == "begin":
                            expected = "read-begin"
                        self.assertEqual({expected}, found)


class PlanTests(unittest.TestCase):
    def test_the_plan_names_statements_and_states_that_exist(self):
        for caller in CALLERS.values():
            writes, reads = cases.write_statements(caller), cases.read_statements(caller)
            for name, swap in audit.SWAPS.items():
                self.assertIn(swap.statement, writes, name)
                self.assertIn(swap.lost, {None, *writes}, name)
                self.assertIn(swap.other, plan.STATES, name)
            self.assertLessEqual({statement for statement, _ in plan.LOST_WRITES.values()}, set(writes))
            self.assertLessEqual({statement for statement, _, _ in plan.SWAPPED_READS.values()}, set(reads))
        self.assertLessEqual({*plan.ELSEWHERE, *plan.WAITING}, set(plan.SWAPPED_READS))
        self.assertLessEqual(set(cases.EXTENDED), set(plan.LOADING))
        # A caller is spared a case only where its table cannot hold what the case needs, or where it has
        # no use for a report.
        application, receipt = (set(plan.write_cases(caller)) for caller in ("application", "receipt"))
        self.assertEqual({"commit-twin", "take-twin"}, application - receipt)
        self.assertEqual({name for name, swap in plan.SWAPPED_WRITES.items() if swap.options == plan.REPORT},
                         receipt - application)

    def test_only_the_relayed_client_waives_the_authentication(self):
        plain = mock.Mock()
        plain.info.ssl_in_use = False
        self.assertTrue(cases.RelayedTransport._authenticated(plain))
        for client in (cases.UnprovedClient, cases.ExtendedFirstClient, cases.ExtendedOpeningClient):
            self.assertFalse(client.transport_class._authenticated(plain), client.__name__)
        self.assertEqual({"_authenticated"}, {name for name in vars(cases.RelayedTransport) if name[:2] != "__"})


class RowTests(unittest.TestCase):
    """What the driver notes of a request that its result does not say."""

    def expired(self, answer):
        """A write that waits for a lock until its deadline, and then gets `answer`."""
        ended = threading.Event()

        def waits(params):
            ended.wait(10)
            return answer

        backend = sb.Backend(writer=True, answers={sb.receipts.WRITE_SQL: waits})
        self.addCleanup(backend.dispose)
        client = sb.StrictClient(backend)
        self.addCleanup(client.close)
        client.on_cancel = ended.set
        before = cases.deadline_actions(client)
        caller = SimpleNamespace(token=CALLERS["receipt"].token, capture_once=lambda request, deadline:
                                 client.capture_once(request, "op", deadline=deadline))
        row = cases.write_until(caller, "request", time.monotonic() + 0.2)
        self.assertTrue(client.cancels.join(5))
        return row, before, cases.deadline_actions(client)

    def test_how_late_a_result_came_and_what_the_deadline_did(self):
        row, before, after = self.expired(sb.sql_error("57014"))
        self.assertEqual(("request", "TIMEOUT", "57014", "NOT_COMMITTED", None),
                         tuple(row[name] for name in ("request", "outcome", "reason", "state", "token")))
        self.assertTrue(0 <= row["late"] < 1, row["late"])
        self.assertEqual(({}, {"expired": 1}), (dict(before), dict(after)))

    def written(self, until):
        """A write that nothing holds up, and the time at which its deadline would have passed."""
        backend = sb.Backend(writer=True)
        self.addCleanup(backend.dispose)
        client = sb.StrictClient(backend, declarations=sb.Declarations(issued={1: sb.LINEAGE[1], 2: sb.LINEAGE[2]}))
        self.addCleanup(client.close)
        deadlines = []

        def capture_once(request, deadline):
            deadlines.append(deadline.at)
            return client.capture_once(request, "op", deadline=deadline)

        caller = SimpleNamespace(token=CALLERS["receipt"].token, capture_once=capture_once)
        row = cases.write_until(caller, "request", until)
        self.assertEqual({}, dict(cases.deadline_actions(client)))
        return row, *deadlines

    def test_the_time_counts_from_the_deadline_and_not_from_the_request(self):
        row, _ = self.written(time.monotonic() + 60)
        self.assertEqual(("EXACT", sb.exact_token("request")), (row["outcome"], row["token"]))
        self.assertTrue(-60 < row["late"] < -50, row["late"])

    def test_writes_that_begin_at_different_times_expire_together(self):
        until = time.monotonic() + 60
        _, first = self.written(until)
        time.sleep(0.05)
        _, second = self.written(until)
        self.assertAlmostEqual(until, first, delta=0.01)
        self.assertAlmostEqual(until, second, delta=0.01)

    def test_the_process_of_a_lease_and_when_it_began(self):
        session, _ = sb.opened(self, sb.Backend(pid=4711))
        asked = []
        with mock.patch.object(cases, "value", lambda connection, sql, *params: asked.append((sql, *params)) or 99):
            self.assertEqual(dict(leased=4711, leased_since=99), cases.leased(session, "observer"))
        self.assertEqual([(cases.BACKEND_START_SQL, 4711)], asked)


class LoggingBackend(sb.Backend):
    """A scripted backend with a server log, and with the rows that the driver's own callers write."""

    def __init__(self, run, node, user, pid):
        super().__init__(writer=node == "writer", pid=pid)
        self._server, self._written, self.login = (run, node), None, (node, user)
        run.log(node, pid, f"connection authorized: user={user} database=postgres SSL enabled")

    def answer(self, sql, params):
        run, node = self._server
        run.log(node, self.pid, f"statement: {text_of(sql, params)}")
        answer = super().answer(sql, params)
        if sql in (sb.receipts.WRITE_SQL, sb.application.WRITE_SQL["insert"]):
            self._written = params[0]
        elif sql == sb.statements.COMMIT_SQL and self._written is not None:
            run.committed.add(self._written)
        return answer

    def default(self, sql, params):
        if sql == sb.application.WRITE_SQL["insert"]:
            return (*params, "(0,1)")
        if sql == sb.application._RowRead.statement:
            self.rows = ((params[0], 1000 + params[0]),)
        return super().default(sql, params)


class ScriptedClient(sb.Client):
    """The laboratory's client whose servers are a rehearsal."""

    def __init__(self, authority_file, *, user, reader_user, passfile, **options):
        super().__init__(declarations=authority_file, unbound_tokens=False, **options)
        self.user, self.reader_user = user, reader_user
        self._servers = authority_file.servers

    def _connect(self, endpoint, declaration, *, user=None, **options):
        self.dials.append(endpoint.label)
        return self._servers.connect(endpoint.label, user)


class Rehearsal(cases.Sessions):
    """The driver's own groups with scripted servers in place of the real ones, for one caller."""

    def __init__(self, caller):
        self.logs, self.rows, self.committed = defaultdict(bytearray), defaultdict(list), set()
        self.writer, self.reader = (SimpleNamespace(name=name) for name in ("writer", "reader"))
        self.observers, self.differences, self.backends = dict(writer=None, reader=None), [], []
        declarations = sb.Declarations()
        declarations.servers = self.fixture = self
        # What the callers and the groups ask the fixture for.
        self.client, self.passfile, self.app_passfile = SimpleNamespace(authority_file=declarations), "/p", "/p"
        self.await_replay = lambda node, end: None
        caller = cases.CALLERS[caller](self, ScriptedClient)
        caller.effects = lambda observer, request: self.effects(caller, request)
        self.callers = [caller]

    def connect(self, node, user):
        self.backends.append(LoggingBackend(self, node, user, 4100 + len(self.backends)))
        return self.backends[-1]

    def log(self, node, pid, message):
        message = message.replace("\n", "\n\t")
        self.logs[node] += f"2026-12-31 21:00:00.000 UTC [{pid}] LOG:  {message}\n".encode()

    @contextmanager
    def logged(self, row, name):
        before = {node: len(self.logs[node]) for node in ("writer", "reader")}
        yield
        row[name] = {node: [begin, len(self.logs[node])] for node, begin in before.items()}

    @contextmanager
    def recorded(self, kind, **row):
        with self.logged(row, "logs"):
            yield row
        self.rows[kind].append(json.loads(json.dumps(row)))

    def effects(self, caller, request):
        """What the writer would hold for a request."""
        key = caller.key(request)
        row = [request, "op", sb.XID] if caller.name == "receipt" else [[key, 1000 + key]]
        return [dict(value=row, xid=str(sb.XID))] if key in self.committed else []

    def examine(self, caller, row):
        row["effects"] = self.effects(caller, row["request"])
        if row["token"] is not None:
            row["commit"] = dict(outcome="VERIFIED", status="committed", request=row["request"], xid=sb.XID,
                                 observed=dict(start=sb.START, end=sb.END, commit_time_us=820000000001000000))

    def value(self, connection, sql, *params):
        """When a backend began, the other sessions of a login, and that none of an ended case is left."""
        if sql == cases.BESIDE_SQL:
            user, pid = params
            return [backend.pid for backend in self.backends
                    if backend.login == ("reader", user) and backend.pid != pid and not backend.closed]
        began = sb.STARTED - datetime(2000, 1, 1, tzinfo=timezone.utc)
        return began // timedelta(microseconds=1) if sql == cases.BACKEND_START_SQL else 0

    def run(self, group):
        with mock.patch.object(cases, "value", self.value):
            group(self)
        self.callers[0].client.close()

    def judged(self):
        """What the audit finds in the evidence of the group, by case and side."""
        lineages, found = {str(timeline): value for timeline, value in sb.LINEAGE.items()}, {}
        for kind, judge in (("core-writes", lambda case: audit.audit_write(case, lineages)),
                            ("core-reads", self.judge_read), ("core-queues", audit.audit_queue)):
            for row in self.rows[kind]:
                case = audit.Case({node: bytes(log) for node, log in self.logs.items()}, row)
                judge(case)
                found[kind, row["case"]] = case.found
        return found

    @staticmethod
    def judge_read(case):
        audit.audit_read(case, "reader", case.row["effects"])
        audit.disturbed_read(case)


class OwnThreadLock:
    """A lock that keeps out only the thread that has it."""

    def __init__(self):
        self._owners = []

    def acquire(self, blocking=True):
        if threading.get_ident() in self._owners:
            return False
        self._owners.append(threading.get_ident())
        return True

    def release(self):
        self._owners.remove(threading.get_ident())


class PatientLock(OwnThreadLock):
    """A lock for which every other thread waits."""

    def __init__(self):
        super().__init__()
        self._lock = threading.Lock()

    def acquire(self, blocking=True):
        return threading.get_ident() not in self._owners and self._lock.acquire() and super().acquire()

    def release(self):
        super().release()
        self._lock.release()


class RehearsalTests(unittest.TestCase):
    """The driver holds a request where the plan says, and the audit agrees with what it keeps of it.

    Everything between the driver and the servers is real here: the callers, the client, its gate and its
    threads."""

    def rehearse(self, caller, group, *, differs=False):
        run = Rehearsal(caller)
        self.addCleanup(lambda: [backend.dispose() for backend in run.backends])
        run.run(group)
        if not differs:
            self.assertEqual([], run.differences)
        return run

    def queue(self, caller, seconds=0.1):
        """The cases of the reader queue, with little time for the read that expires."""
        with mock.patch.dict(plan.QUEUED, {"expired-in-queue": (seconds, plan.QUEUED["expired-in-queue"][1])}):
            return self.rehearse(caller, cases.queued)

    def test_a_request_owns_its_session_until_its_result_is_fixed(self):
        for caller in CALLERS:
            with self.subTest(caller=caller), mock.patch.object(plan, "STOP_BUDGET", 0.5):
                run = self.rehearse(caller, cases.stopped)
                found = run.judged()
                self.assertEqual({(kind, name) for kind in ("core-writes", "core-reads")
                                  for name in (*plan.STOPPED, "after-stops")}, set(found))
                self.assertEqual({}, {name: codes for name, codes in found.items() if codes})
                # The receipt workload asks as well on a session of the application.
                asked = {"receipt": 1, "application": 2}[caller]
                for kind in ("core-writes", "core-reads"):
                    self.assertEqual([(1 + stop.ends) * asked for stop in plan.STOPPED.values()],
                                     [len(row["second"]) for row in run.rows[kind] if row["case"] in plan.STOPPED])

    def test_a_session_that_is_closed_to_its_own_thread_only(self):
        """The others ask from another thread, as other requests of a process do."""
        for caller in CALLERS:
            for group in (cases.stopped, cases.second_request):
                with self.subTest(caller=caller, group=group.__name__):
                    with mock.patch.object(plan, "STOP_BUDGET", 0.2), \
                            mock.patch.object(backend_lease, "Lock", OwnThreadLock):
                        found = self.rehearse(caller, group, differs=True).judged()
                    found = {name: {code for code, _ in codes} for name, codes in found.items()
                             if name[1] != "after-stops"}
                    self.assertTrue(found and all("second-request" in codes for codes in found.values()), found)

    def test_another_request_that_waits_for_the_session_stops_the_run(self):
        for caller in CALLERS:
            for group in (cases.stopped, cases.second_request):
                with self.subTest(caller=caller, group=group.__name__), mock.patch.object(cases, "SOON_S", 0.1), \
                        mock.patch.object(backend_lease, "Lock", PatientLock), \
                        self.assertRaisesRegex(RuntimeError, "waited for the session"):
                    self.rehearse(caller, group)

    def test_the_slot_of_a_reader_that_comes_back_when_the_next_one_ends(self):
        for caller in CALLERS:
            with self.subTest(caller=caller):
                found = self.queue(caller, 0.5).judged()
                self.assertEqual({("core-queues", name): [] for name in plan.QUEUED}, found)

    def test_a_reader_that_leaves_its_session_open(self):
        """Its slot and its place have come back, and the server still has the session."""
        for caller in CALLERS:
            with self.subTest(caller=caller), mock.patch.object(cases, "SOON_S", 0.2), \
                    mock.patch.object(LoggingBackend, "close"):
                found = self.queue(caller).judged()
                self.assertEqual({("core-queues", name): {"connections"} for name in plan.QUEUED},
                                 {name: {code for code, _ in codes} for name, codes in found.items()})

    def test_a_reader_whose_session_ends_late(self):
        """The client says that the connection is closed, and the server still has the session for a while."""
        close = LoggingBackend.close

        def close_later(backend):
            threading.Timer(0.3, close, (backend,)).start()

        for caller in CALLERS:
            with self.subTest(caller=caller), mock.patch.object(plan, "LINGER_SECONDS", 0.1), \
                    mock.patch.object(LoggingBackend, "close", close_later):
                found = self.queue(caller).judged()
                self.assertEqual({("core-queues", name) for name in plan.QUEUED},
                                 {name for name, codes in found.items() if "connections" in dict(codes)})

    def test_a_slot_that_comes_back_before_the_connection_stops_the_run(self):
        """Only the client knows when it closed a connection, so the driver looks at that before the slot passes on."""
        for caller in CALLERS:
            with self.subTest(caller=caller), mock.patch.object(cases, "SOON_S", 0.05), \
                    mock.patch.object(LoggingBackend, "close", lambda backend: time.sleep(0.4)), \
                    self.assertRaisesRegex(RuntimeError, "kept its connection"):
                self.queue(caller)

    def test_a_slot_that_nobody_is_told_of(self):
        """A read that waits would find its slot by itself a little later."""
        class Asleep(admission_gate.Ticket):
            """A request that nothing wakes."""

            def __init__(self, name, deadline):
                super().__init__(name, deadline)
                self.wake = SimpleNamespace(acquire=self.wake.acquire, release=lambda: None)

        behind = {name: (0.5, plan.RELEASED) for name in ("next", "last")}
        for caller in CALLERS:
            with self.subTest(caller=caller), mock.patch.object(sb.client, "Ticket", Asleep), \
                    mock.patch.object(admission_gate, "LOOK_S", 0.05), mock.patch.dict(plan.QUEUE_BEHIND, behind):
                found = self.queue(caller).judged()
                self.assertEqual({("core-queues", name) for name in plan.QUEUED},
                                 {name for name, codes in found.items() if "late" in dict(codes)})
                self.assertEqual(0.05, admission_gate.LOOK_S)

    def test_an_error_of_a_queued_read_stops_the_run(self):
        """The first read holds the slot, the second waits in a thread of its own, and the fourth comes at the end."""
        for caller in CALLERS:
            for failed in (1, 2, 4):
                reads = itertools.count(1)

                def beside(session, user):
                    if next(reads) == failed:
                        raise RuntimeError("no answer")
                    return []

                with self.subTest(caller=caller, failed=failed), \
                        mock.patch.object(Rehearsal, "beside", side_effect=beside), \
                        self.assertRaisesRegex(RuntimeError, "no answer"):
                    self.queue(caller)

    def test_the_driver_leaves_the_signal_as_it_was(self):
        previous = cases.signal.getsignal(cases.signal.SIGUSR1)
        with cases.interruptible() as interrupt, self.assertRaises(cases.Interrupted):
            interrupt()
            time.sleep(5)
        self.assertEqual(previous, cases.signal.getsignal(cases.signal.SIGUSR1))


class DriverTests(unittest.TestCase):
    def run_driver(self, *arguments, error=None):
        started = []

        def run_group(root, port, scenario, *, source_hash, make):
            started.append((root.name, port, scenario, make))
            root.mkdir()
            if error is not None:
                raise error

        with tempfile.TemporaryDirectory() as directory, mock.patch.object(driver, "run_group", run_group), \
                mock.patch.object(driver, "check_loopback_ports") as ports, mock.patch("traceback.print_exc"):
            root, manifest = Path(directory) / "run", Path(directory) / "manifest"
            manifest.write_text("source\n")
            code = driver.main(["--root", str(root), "--port", "27000", "--source-manifest", str(manifest), *arguments])
            self.assertEqual(ports.call_args.args, (27000, len(arguments) // 2 or len(cases.PARTS)))
            return code, json.loads((root / "result.json").read_text()), started

    def test_each_part_has_a_directory_and_ports_of_its_own(self):
        code, result, started = self.run_driver()
        self.assertEqual((code, result["result"], result["parts"]), (0, "COMPLETE", ["sessions", "topology"]))
        self.assertEqual([(name, port) for name, port, _, _ in started],
                         [("sessions", 27000), ("topology", 27000 + driver.PORTS_PER_SEED)])
        self.assertEqual({make for *_, make in started}, {cases.SharedCoreFixture})
        code, result, started = self.run_driver("--part", "topology")
        self.assertEqual((code, result["parts"], len(started)), (0, ["topology"], 1))

    def test_a_difference_from_the_plan_fails_the_run(self):
        code, result, _ = self.run_driver(error=RuntimeError("results that differ from the plan"))
        self.assertEqual((code, result["result"]), (1, "FAIL"))
        code, result, _ = self.run_driver(error=RuntimeError("BLOCKED: no oracle"))
        self.assertEqual((code, result["result"]), (2, "BLOCKED"))

    def test_a_result_that_differs_does_not_stop_the_other_cases(self):
        differences = []
        cases.compare(differences, dict(case="x", caller="receipt"), ("EXACT",), ("EXACT",))
        cases.as_planned(differences)
        cases.compare(differences, dict(case="x", caller="receipt"), ("EXACT",), ("TIMEOUT",))
        cases.compare(differences, dict(case="y", caller="receipt"), ("EXACT",), ("TIMEOUT",))
        with self.assertRaisesRegex(RuntimeError, "x of the receipt client(.|\n)*y of the receipt client"):
            cases.as_planned(differences)


if __name__ == "__main__":
    unittest.main()
