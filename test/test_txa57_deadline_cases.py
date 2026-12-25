"""TXA-57: the parts of the O1-D/O3-D driver that need no server: every planned case has a
procedure, a hook runs before its phase is traced (so the relay is held before COMMIT is
sent and its time is earlier than the phase's), and the sampler of the capture's backend
keeps each change of its wait once and acts once on the awaited wait."""

import importlib
import importlib.util
import pathlib
import sys
import threading
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
from test_txa27_overload import load_driver  # noqa: E402  (the psycopg2 stand-in loader)

driver = load_driver("direct_deadline_cases")
audit_spec = importlib.util.spec_from_file_location("audit_deadline", ROOT / "lab" / "audit_deadline.py")
audit_module = importlib.util.module_from_spec(audit_spec)
audit_spec.loader.exec_module(audit_module)


class PlanTests(unittest.TestCase):
    def test_every_planned_case_has_a_procedure(self):
        self.assertEqual(sorted(driver.PROCEDURES), sorted(audit_module.PLAN))

    def test_the_driver_runs_the_audits_plan(self):
        self.assertEqual(driver.PLAN, audit_module.PLAN)
        self.assertEqual(driver.HARD_GRACE_S, audit_module.HARD_GRACE_S)

    def test_the_synchronous_standby_needs_no_quotes_in_synchronous_standby_names(self):
        # The server parses synchronous_standby_names as a list of identifiers: an
        # unquoted name with a hyphen is an invalid value, and no standby is synchronous.
        self.assertRegex(driver.SYNC_NAME, r"\A[a-z_][a-z0-9_]*\Z")

    def test_the_audits_grace_is_the_clients(self):
        self.assertEqual(driver.CLIENT_GRACE_S, audit_module.HARD_GRACE_S)


class HookTests(unittest.TestCase):
    def session(self):
        session = object.__new__(driver.CaseSession)
        session.trace, session.handler, session.witnesses = [], None, []
        session.t0 = time.monotonic()
        return session

    def test_a_hook_runs_before_its_phase_is_traced(self):
        session = self.session()
        seen = []
        session.hooks = {"before_commit": lambda: seen.append(round(time.monotonic() - session.t0, 6))}
        session._phase("before_commit", request="r", xid=1)
        self.assertEqual(len(seen), 1)
        entry, = session.trace
        self.assertEqual(entry["phase"], "before_commit")
        self.assertGreaterEqual(entry["t"], seen[0])
        self.assertEqual(entry["xid"], 1)

    def test_a_hook_runs_once(self):
        session = self.session()
        calls = []
        session.hooks = {"before_commit": lambda: calls.append(1)}
        session._phase("before_commit")
        session._phase("before_commit")
        self.assertEqual(calls, [1])

    def test_other_phases_leave_the_hook(self):
        session = self.session()
        calls = []
        session.hooks = {"before_commit": lambda: calls.append(1)}
        session._phase("before_write")
        self.assertEqual(calls, [])
        self.assertEqual([entry["phase"] for entry in session.trace], ["before_write"])


class SamplerTests(unittest.TestCase):
    def test_each_change_is_kept_once_and_the_action_runs_once(self):
        states = iter([("Client", "ClientRead"), ("IPC", "SyncRep"), ("IPC", "SyncRep"), None,
                       ("IPC", "SyncRep")])
        done = threading.Event()
        actions = []

        def sample():
            try:
                return next(states)
            except StopIteration:
                done.set()
                return ("IPC", "SyncRep")  # unchanged from the last state

        waits = []
        sampler = driver.WaitSampler(sample, pid=42, waits=waits, now=lambda: 1.5, interval=0.001,
                                     on_wait=(("IPC", "SyncRep"), lambda: actions.append(1)))
        sampler.start()
        self.assertTrue(done.wait(5))
        sampler.stop()
        self.assertIsNone(sampler.failure)
        self.assertEqual(actions, [1])
        self.assertEqual([(w["wait_event_type"], w["wait_event"]) for w in waits],
                         [("Client", "ClientRead"), ("IPC", "SyncRep"), (None, None), ("IPC", "SyncRep")])
        self.assertTrue(all(w["pid"] == 42 and w["t"] == 1.5 for w in waits))

    def test_a_failing_sample_is_kept_as_the_samplers_failure(self):
        def sample():
            raise RuntimeError("gone")

        sampler = driver.WaitSampler(sample, pid=1, waits=[], now=lambda: 0.0, interval=0.001)
        sampler.start()
        sampler.join(5)
        sampler.stop()
        self.assertEqual(sampler.failure, "RuntimeError: gone")


if __name__ == "__main__":
    unittest.main()
