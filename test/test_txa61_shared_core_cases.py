"""The cases of the shared-core suite (TXA-61), without a server.

The relay finds a statement by its beginning, and the audit reads the server's log by the texts of
the statements.  Both have to know what the client really sends: these tests take it from cycles of
either caller on a scripted backend."""

import json
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
import scripted_backend as sb  # noqa: E402
from test_txa61_client import CALLERS as CLIENTS  # noqa: E402

cases, driver, audit, plan = sb.load("shared_core_cases", "verify_shared_core", "audit_shared_core",
                                     "shared_core_plan")
CALLERS = {caller.name: caller for caller in cases.CALLERS.values()}


def literal(value):
    if isinstance(value, list):
        return f"ARRAY[{', '.join(map(literal, value))}]"
    return str(value) if isinstance(value, int) else f"'{value}'"


def sent(backend):
    """The statements as a server logs them: with their values, in single spaces."""
    return [" ".join((sql % tuple(map(literal, params)) if params else sql).split())
            for sql, params in backend.log]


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
