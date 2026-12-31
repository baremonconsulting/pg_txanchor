"""TXA-68: a request owns its session until its result is fixed.

After the cycle a read has two more steps: the workload's own check of the row, and the last look at
the deadline, which decides whether the row goes out.  Until then the session belongs to the request,
and what the last look finds is the result, however late the caller gets it.  These tests stop a
request between the two steps, let its time end there and send a second request."""

import sys
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
import scripted_backend as sb  # noqa: E402
from scripted_backend import Backend, Clock, Deadline, opened, statements  # noqa: E402
from test_txa61_client import CALLERS, both  # noqa: E402

BUSY = ("UNSUPPORTED", "LEASE_BUSY")
OPERATIONS = dict(receipt=sb.receipts.ReceiptRead, application=sb.application._RowRead)


class LookedAt(Clock):
    """A clock with which a test acts at the next look at it."""

    def __init__(self):
        super().__init__()
        self.act = None

    def __call__(self):
        act, self.act = self.act, None
        if act is not None:
            act()
        return self.now


def checking(caller, act):
    """Run `act` in the workload's own check, before the check itself.  By then the cycle has decided."""
    operation = OPERATIONS[caller.name]
    own = operation.check

    def check(self, held):
        act()
        return own(self, held)

    return mock.patch.object(operation, "check", check)


def answer(result):
    return result.outcome, result.reason


class OwnershipTests(unittest.TestCase):
    @both
    def test_no_other_request_gets_the_session_while_the_row_is_checked(self, caller):
        """A read of another thread, and one that the check itself sends."""
        session, _ = opened(self, backend := Backend())
        stopped, release, results = threading.Event(), threading.Event(), {}

        def stop():
            if not stopped.is_set():
                stopped.set()
                self.assertTrue(release.wait(10))

        with checking(caller, stop):
            first = threading.Thread(target=lambda: results.update(first=caller.read(session, deadline=Deadline(60))))
            first.start()
            self.assertTrue(stopped.wait(5))
            backend.statements()
            began = time.monotonic()
            second = caller.read(session, deadline=Deadline(60))
            self.assertLess(time.monotonic() - began, 1)
            self.assertEqual((BUSY, None, []), (answer(second), caller.rows(second), backend.statements()))
            release.set()
            first.join(10)
        self.assertEqual("SATISFIED", results["first"].outcome)
        self.assertIsNotNone(caller.rows(results["first"]))
        self.assertFalse(backend.closed)
        self.assertEqual("SATISFIED", caller.read(session, deadline=Deadline(60)).outcome)

        def again():
            if "inner" not in results:
                results["inner"] = None
                results["inner"] = caller.read(session, deadline=Deadline(60))

        with checking(caller, again):
            self.assertEqual("SATISFIED", caller.read(session, deadline=Deadline(60)).outcome)
        self.assertEqual(BUSY, answer(results["inner"]))

    @both
    def test_no_other_request_gets_the_session_at_the_last_look_at_the_clock(self, caller):
        """That look fixes the result, of a read as of a write."""
        for writer in (False, True):
            with self.subTest(writer=writer):
                clock, seconds = LookedAt(), []
                session, _ = opened(self, Backend(writer=writer))
                call = caller.write if writer else caller.read

                def second():
                    seconds.append(call(session, deadline=Deadline(60)))

                def armed(*ignored):
                    if not seconds:
                        clock.act = second

                if writer:
                    session.handler = lambda session, name, details: name == "captured" and armed()
                    result = call(session, deadline=Deadline(60, clock=clock))
                else:
                    with checking(caller, armed):
                        result = call(session, deadline=Deadline(60, clock=clock))
                self.assertEqual("EXACT" if writer else "SATISFIED", result.outcome)
                self.assertEqual([BUSY], [answer(second) for second in seconds])
                session.handler = None
                self.assertEqual(result.outcome, call(session, deadline=Deadline(60)).outcome)

    @both
    def test_the_steps_of_a_result_and_the_end_of_the_lease(self, caller):
        order = []
        clock = LookedAt()
        session, direct = opened(self, Backend())
        lease = threading.Lock()

        class Lease:
            def acquire(self, blocking=True):
                return lease.acquire(blocking=blocking)

            def release(self):
                order.append("lease ends")
                lease.release()

        session._backend._lock = Lease()

        def noted(name, own):
            return lambda *args, **options: (order.append(name), own(*args, **options))[1]

        def check():
            order.append("check")
            clock.act = lambda: order.append("last look")

        with checking(caller, check), \
                mock.patch.object(session, "_report_timeout", noted("diagnostics", session._report_timeout)), \
                mock.patch.object(direct, "read_result", noted("result", direct.read_result)):
            self.assertEqual("SATISFIED", caller.read(session, deadline=Deadline(60, clock=clock)).outcome)
        self.assertEqual(["check", "last look", "diagnostics", "result", "lease ends"], order)

    @both
    def test_a_check_that_is_interrupted_frees_the_session(self, caller):
        """There is no result then, and the next request finds the session as it was."""
        session, direct = opened(self, backend := Backend())
        before = direct.counters.snapshot()

        def interrupt():
            raise KeyboardInterrupt

        with checking(caller, interrupt), self.assertRaises(KeyboardInterrupt):
            caller.read(session, deadline=Deadline(60))
        self.assertEqual(before, direct.counters.snapshot())
        self.assertFalse(backend.closed)
        self.assertEqual("SATISFIED", caller.read(session, deadline=Deadline(60)).outcome)

    @both
    def test_the_diagnostics_get_a_timeout_that_is_fixed(self, caller):
        """By then the outcome does not depend on the clock any more, and the session is still taken."""
        clock, seconds = Clock(), []
        recorder = mock.Mock()
        session, _ = opened(self, Backend(validations=[sb.BEHIND], answers={statements.WAIT_SQL: ("timeout",)}),
                            diagnostics=recorder)

        def submit(context):
            clock.now += 120
            seconds.append(caller.read(session, deadline=Deadline(60)))

        recorder.submit = submit
        result = caller.read(session, wait_ms=1000, deadline=Deadline(60, clock=clock))
        self.assertEqual(("TIMEOUT", "WAIT", True), (*answer(result), result.envelope.in_time))
        self.assertEqual([BUSY], [answer(second) for second in seconds])


class DecisionTests(unittest.TestCase):
    @both
    def test_a_deadline_that_passes_during_the_check_keeps_the_row_back(self, caller):
        clock = Clock()
        session, direct = opened(self, backend := Backend())

        def late():
            clock.now += 10

        with checking(caller, late):
            result = caller.read(session, deadline=Deadline(5, clock=clock))
        envelope = result.envelope
        self.assertEqual(("TIMEOUT", "DEADLINE", None), (*answer(result), caller.rows(result)))
        self.assertEqual(("SATISFIED", False, None, None),
                         (envelope.core, envelope.in_time, envelope.authority, envelope.validity))
        counts = direct.counters.snapshot()
        self.assertEqual(1, counts["outcome", "read", "TIMEOUT", "DEADLINE"])
        self.assertNotIn(("outcome", "read", "SATISFIED", None), counts)
        # No statement ran when the time ended, so nothing was cancelled and the session is as good as before.
        self.assertNotIn(("deadline", "expired"), counts)
        self.assertFalse(backend.closed)
        self.assertEqual("SATISFIED", caller.read(session, deadline=Deadline(5, clock=clock)).outcome)

    @both
    def test_the_last_look_decides_to_the_tick(self, caller):
        for left, outcome in ((0.001, "SATISFIED"), (0, "TIMEOUT"), (-0.001, "TIMEOUT")):
            with self.subTest(left=left):
                clock = Clock()
                session, _ = opened(self, Backend())
                deadline = Deadline(5, clock=clock)
                with checking(caller, lambda: setattr(clock, "now", deadline.at - left)):
                    result = caller.read(session, deadline=deadline)
                self.assertEqual((outcome, left > 0, left > 0),
                                 (result.outcome, result.envelope.in_time, caller.rows(result) is not None))

    @both
    def test_a_result_that_was_fixed_in_time_stays(self, caller):
        """How late the caller gets it is another question.  The client makes no promise about it."""
        for writer in (False, True):
            with self.subTest(writer=writer):
                clock = Clock()
                session, direct = opened(self, Backend(writer=writer))
                name = "write_result" if writer else "read_result"
                own, deadline = getattr(direct, name), Deadline(5, clock=clock)

                def late(*args, **options):
                    clock.now += 10
                    return own(*args, **options)

                with mock.patch.object(direct, name, late):
                    result = (caller.write if writer else caller.read)(session, deadline=deadline)
                self.assertTrue(deadline.expired())
                self.assertEqual(("EXACT" if writer else "SATISFIED", True), (result.outcome, result.envelope.in_time))
                self.assertIsNotNone(caller.token(result) if writer else caller.rows(result))

    @both
    def test_a_check_that_refuses_too_late_is_a_timeout(self, caller):
        """The refusal is the reason, as the one of a late cycle is."""
        clock = Clock()
        session, _ = opened(self, Backend())

        def refuse():
            clock.now += 10
            raise sb.Refusal("HISTORY_UNKNOWN", "OWN_CHECK")

        with checking(caller, refuse):
            result = caller.read(session, deadline=Deadline(5, clock=clock))
        self.assertEqual(("TIMEOUT", "OWN_CHECK", None, "SATISFIED"),
                         (*answer(result), caller.rows(result), result.envelope.core))

    @both
    def test_a_row_that_came_too_late_is_not_checked(self, caller):
        clock, checks = LookedAt(), []
        session, _ = opened(self, Backend())
        deadline = Deadline(5, clock=clock)

        def pass_at_the_next_look(session, name, details):
            if name == "replay" and details["stage"] == "release":
                # The cycle checks the connection once more, and with it the time.  The look after that is
                # the first one behind the cycle.
                clock.act = lambda: setattr(clock, "act", lambda: setattr(clock, "now", deadline.at))

        session.handler = pass_at_the_next_look
        with checking(caller, lambda: checks.append(None)):
            result = caller.read(session, deadline=deadline)
        self.assertEqual(("TIMEOUT", "DEADLINE", "SATISFIED"), (*answer(result), result.envelope.core))
        self.assertEqual([], checks)

    @both
    def test_the_last_look_never_rolls_a_write_back(self, caller):
        """It names a write TIMEOUT that is known not to have committed, and changes no state."""
        cases = ((None, None, "EXACT", "COMMITTED"),
                 (statements.ARM_SQL, sb.sql_error("XX000"), "TIMEOUT", "NOT_COMMITTED"),
                 ("COMMIT", sb.sql_error(None), "COMMIT_UNKNOWN", "UNKNOWN"),
                 (statements.TAKE_SQL, sb.sql_error("XX000"), "COMMITTED_NO_TOKEN", "COMMITTED"))
        for sql, error, outcome, state in cases:
            with self.subTest(outcome=outcome):
                clock, backend = Clock(), Backend(writer=True)
                session, direct = opened(self, backend)
                if sql is not None:
                    backend.answers[sql] = error
                deadline = Deadline(5, clock=clock)
                watch = direct.watchdog.watch

                class Watch:
                    """Lets the time end when the cycle has ended."""

                    def __init__(self, *args, **options):
                        self.inner = watch(*args, **options)

                    def __enter__(self):
                        return self.inner.__enter__()

                    def __exit__(self, *exc):
                        try:
                            return self.inner.__exit__(*exc)
                        finally:
                            clock.now = deadline.at

                with mock.patch.object(direct.watchdog, "watch", Watch):
                    result = caller.write(session, deadline=deadline)
                self.assertEqual((outcome, state, False), (result.outcome, result.state, result.envelope.in_time))


if __name__ == "__main__":
    unittest.main()
