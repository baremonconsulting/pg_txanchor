"""TXA-69: an expired request gets no slot of the reader queue, whenever its time ends.

The gate decides whether a request still has time when it arrives and when a slot passes on to it,
each time under its lock.  Most tests drive the gate with a clock of their own.  A waiting thread
sleeps on the real clock, so by the clock of such a test it finds out late: exactly the race between
the end of a request's time and the return of a slot."""

import contextlib
import random
import signal
import sys
import threading
import time
import unittest
import warnings
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
import scripted_backend as sb  # noqa: E402
from scripted_backend import Backend, Client, Clock, Deadline, Interrupted, interrupted  # noqa: E402
from test_txa61_client import CALLERS, DEPENDENCY, both  # noqa: E402

gates, = sb.load("admission_gate")
AdmissionGate = gates.AdmissionGate
FAR = 1000.0


class Requests:
    """Requests that wait at a gate, each in its own thread, in the order in which they came."""

    def __init__(self, test, gate):
        self.test, self.gate = test, gate
        self.threads, self.admissions = {}, {}

    def start(self, name, deadline):
        self.threads[name] = threading.Thread(target=self._enter, args=(name, deadline), daemon=True)
        self.threads[name].start()

    def wait(self, name, deadline):
        """Let a request join the queue, and return when it is there."""
        _, queued = self.gate.state()
        self.start(name, deadline)
        self.test.assertTrue(self.gate.wait_until(lambda active, now: now == queued + 1, 5), name)

    def _enter(self, name, deadline):
        try:
            self.admissions[name] = self.gate.enter(deadline, name)
        except Interrupted as error:
            self.admissions[name] = error

    def status(self, name):
        """How the wait of this request ended."""
        self.threads[name].join(5)
        self.test.assertFalse(self.threads[name].is_alive(), f"{name} still waits")
        return self.admissions[name].status


class GateTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()

    def gate(self, limit=1, queue_limit=4):
        gate = AdmissionGate(limit=limit, queue_limit=queue_limit, clock=self.clock)
        return gate, Requests(self, gate)

    def names(self, gate):
        return [(event["event"], event["request"]) for event in gate.events]

    def test_an_expired_request_gets_no_free_slot(self):
        for deadline in (self.clock.now - 1, self.clock.now):
            for limit in (1, None):
                with self.subTest(deadline=deadline, limit=limit):
                    gate, _ = self.gate(limit, 4 if limit else 0)
                    admissions = [gate.enter(deadline, name) for name in ("r1", "r2")]
                    self.assertEqual([("late", 0.0)] * 2, [(each.status, each.queued_s) for each in admissions])
                    self.assertEqual((0, 0), gate.state())
                    self.assertEqual([("late", "r1"), ("late", "r2")], self.names(gate))
                    self.assertEqual("admitted", gate.enter(self.clock.now + 0.001, "r3").status)

    def test_an_expired_request_is_late_whatever_the_load(self):
        """Its own time is over; a full queue is not what stands in its way."""
        gate, requests = self.gate(queue_limit=1)
        gate.enter(FAR, "holder")
        self.assertEqual("late", gate.enter(self.clock.now, "r1").status)
        requests.wait("r2", FAR)
        self.assertEqual("late", gate.enter(self.clock.now, "r3").status)
        self.assertEqual("rejected", gate.enter(self.clock.now + 1, "r4").status)
        gate.leave("holder")
        self.assertEqual("admitted", requests.status("r2"))

    def test_the_time_of_a_request_is_looked_at_under_the_lock(self):
        """It can run out while the request waits for the lock."""
        gate, requests = self.gate()
        deadline = self.clock.now + 1
        with gate._lock:
            thread = threading.Thread(target=lambda: requests._enter("r1", deadline), daemon=True)
            requests.threads["r1"] = thread
            read = threading.Event()
            gate._clock = lambda: (read.set(), self.clock.now)[1]
            thread.start()
            read.wait(0.2)
            self.clock.now = deadline
        self.assertEqual("late", requests.status("r1"))
        self.assertEqual((0, 0), gate.state())

    def test_a_slot_never_passes_on_to_an_expired_request(self):
        for passed in (0, 0.001, 5):
            with self.subTest(passed=passed):
                gate, requests = self.gate()
                gate.enter(FAR, "holder")
                deadline = self.clock.now + 30
                requests.wait("r1", deadline)
                self.clock.now = deadline + passed
                gate.leave("holder")
                self.assertEqual("expired", requests.status("r1"))
                self.assertEqual((0, 0), gate.state())
                self.assertEqual([("admit", "holder"), ("enqueue", "r1"), ("expire", "r1"), ("leave", "holder")],
                                 self.names(gate))
                self.assertEqual("admitted", gate.enter(self.clock.now + 1, "r2").status)

    def test_a_slot_passes_on_until_the_deadline(self):
        gate, requests = self.gate()
        gate.enter(FAR, "holder")
        requests.wait("r1", self.clock.now + 30)
        self.clock.now += 29.999
        gate.leave("holder")
        self.assertEqual("admitted", requests.status("r1"))
        self.assertAlmostEqual(29.999, requests.admissions["r1"].queued_s, places=6)
        self.assertEqual((1, 0), gate.state())

    def test_only_the_clock_of_the_gate_ends_the_time_of_a_request(self):
        """A thread that wakes up too early has not lost its place."""
        gate, requests = self.gate()
        gate.enter(FAR, "holder")
        looks, settle = threading.Semaphore(0), gate.settle
        gate.settle = lambda: (settle(), looks.release())
        with mock.patch.object(gates, "LOOK_S", 0.001):
            requests.wait("r1", self.clock.now + 30)
            for _ in range(3):
                self.assertTrue(looks.acquire(timeout=5))
            self.assertEqual((1, 1), gate.state())
            gate.leave("holder")
            self.assertEqual("admitted", requests.status("r1"))
        self.assertEqual([("admit", "holder"), ("enqueue", "r1"), ("handoff", "r1")], self.names(gate))

    def test_a_waiting_request_ends_by_itself_at_its_deadline(self):
        """Nobody has to come to the gate for that, and the moment of the deadline is too late already."""
        gate, requests = self.gate()
        gate.enter(FAR, "holder")
        deadline = self.clock.now + 0.01
        requests.wait("r1", deadline)
        self.clock.now = deadline
        self.assertEqual("expired", requests.status("r1"))
        self.assertEqual(dict(event="expire", request="r1", active=1, queued=0, t=deadline), gate.events[-1])

    def test_who_takes_an_expired_request_out_wakes_it(self):
        gate, requests = self.gate()
        gate.enter(FAR, "holder")
        with mock.patch.object(gates, "LOOK_S", 60):
            requests.wait("r1", self.clock.now + 30)
            self.clock.now += 30
            gate.settle()
            self.assertEqual("expired", requests.status("r1"))

    def test_the_slot_skips_expired_requests_and_goes_to_the_oldest_that_has_time(self):
        gate, requests = self.gate(queue_limit=6)
        gate.enter(FAR, "holder")
        soon = self.clock.now + 30
        for name, deadline in (("x1", soon), ("x2", soon), ("v1", FAR), ("x3", soon), ("v2", FAR), ("x4", soon)):
            requests.wait(name, deadline)
        self.clock.now = soon
        gate.leave("holder")
        self.assertEqual("admitted", requests.status("v1"))
        # v2 is next, although x3 came before it.
        self.assertEqual((1, 1), gate.state())
        self.assertEqual(["expired"] * 4, [requests.status(name) for name in ("x1", "x2", "x3", "x4")])
        gate.leave("v1")
        self.assertEqual("admitted", requests.status("v2"))
        gate.leave("v2")
        self.assertEqual((0, 0), gate.state())
        self.assertEqual(["holder", "v1", "v2"],
                         [name for event, name in self.names(gate) if event in ("admit", "handoff")])
        self.assertEqual(4, sum(event == "expire" for event, _ in self.names(gate)))

    def test_one_slot_of_several_passes_on_to_one_request(self):
        gate, requests = self.gate(limit=2)
        gate.enter(FAR, "h1")
        gate.enter(FAR, "h2")
        soon = self.clock.now + 30
        for name, deadline in (("x1", soon), ("v1", FAR), ("v2", FAR)):
            requests.wait(name, deadline)
        self.clock.now = soon
        gate.leave("h1")
        self.assertEqual("admitted", requests.status("v1"))
        self.assertEqual((2, 1), gate.state())
        gate.leave("h2")
        self.assertEqual("admitted", requests.status("v2"))
        self.assertEqual((2, 0), gate.state())

    def test_expired_requests_do_not_fill_the_queue(self):
        """Their threads may not have run yet, but nobody waits any more."""
        gate, requests = self.gate(queue_limit=2)
        gate.enter(FAR, "holder")
        soon = self.clock.now + 30
        requests.wait("x1", soon)
        requests.wait("v1", FAR)
        self.assertEqual("rejected", gate.enter(FAR, "r1").status)
        self.clock.now = soon
        thread = threading.Thread(target=lambda: requests._enter("v2", FAR), daemon=True)
        requests.threads["v2"] = thread
        thread.start()
        self.assertEqual("expired", requests.status("x1"))
        self.assertTrue(gate.wait_until(lambda active, queued: queued == 2, 5))
        self.assertEqual("rejected", gate.enter(FAR, "r2").status)
        for name in ("v1", "v2"):
            gate.leave("holder" if name == "v1" else "v1")
            self.assertEqual("admitted", requests.status(name))
        gate.leave("v2")
        self.assertEqual((0, 0), gate.state())

    def test_the_log_has_the_time_of_the_decision(self):
        """An audit compares it with the deadline of the request.  By this clock every look takes a second,
        and each decision here falls on the last one before a deadline."""
        gate, requests = self.gate()

        def ticking():
            self.clock.now += 1
            return self.clock.now

        gate._clock = ticking
        deadlines = dict(holder=self.clock.now + 2.5, waiting=self.clock.now + 40)
        self.assertEqual("admitted", gate.enter(deadlines["holder"], "holder").status)
        requests.wait("waiting", deadlines["waiting"])
        self.clock.now = deadlines["waiting"] - 1.5
        gate.leave("holder")
        self.assertEqual("admitted", requests.status("waiting"))
        for event in gate.events:
            if event["event"] in ("admit", "handoff"):
                self.assertLess(event["t"], deadlines[event["request"]])

    def test_only_who_holds_a_slot_can_give_it_back(self):
        """A second return would free the slot of another request."""
        gate, requests = self.gate()
        gate.enter(FAR, "r1")
        requests.wait("r2", FAR)
        for name in ("r2", "nobody"):
            with self.subTest(name=name), self.assertRaises(RuntimeError):
                gate.leave(name)
        self.assertEqual((1, 1), gate.state())
        gate.leave("r1")
        self.assertEqual("admitted", requests.status("r2"))
        with self.assertRaises(RuntimeError):
            gate.leave("r1")
        self.assertEqual((1, 0), gate.state())

    def interrupted(self, gate, name, deadline=FAR, *, meanwhile=lambda: None, by_name=False):
        """A request whose wait is interrupted, after something else has happened at the gate."""
        def wait(timeout):
            meanwhile()
            raise Interrupted

        ticket = gates.Ticket(name, deadline)
        ticket.wake = mock.Mock(acquire=wait)
        with self.assertRaises(Interrupted):
            if by_name:
                with mock.patch.object(gates, "Ticket", lambda *_: ticket):
                    gate.enter(deadline, name)
            else:
                try:
                    gate.admit(ticket)
                finally:
                    ticket.gone = True
                    gate.settle()

    def test_an_interrupted_request_leaves_the_queue(self):
        for by_name in (False, True):
            with self.subTest(by_name=by_name):
                gate, requests = self.gate()
                gate.enter(FAR, "holder")
                requests.wait("v1", FAR)
                self.interrupted(gate, "r1", by_name=by_name)
                self.assertEqual((1, 1), gate.state())
                self.assertEqual(dict(event="withdraw", request="r1", active=1, queued=1, t=self.clock.now),
                                 gate.events[-1])
                gate.leave("holder")
                self.assertEqual("admitted", requests.status("v1"))
                gate.leave("v1")
                self.assertEqual((0, 0), gate.state())

    def test_a_request_interrupted_when_it_got_its_slot_passes_it_on_once(self):
        """The slot is its own from the handoff on, and it will not come back to return it."""
        Ticket = gates.Ticket
        for waiting in (True, False):
            for by_name in (False, True):
                with self.subTest(waiting=waiting, by_name=by_name):
                    gate, requests = self.gate()
                    gate.enter(FAR, "holder")

                    def meanwhile():
                        if waiting:
                            with mock.patch.object(gates, "Ticket", Ticket):
                                requests.wait("v1", FAR)
                        gate.leave("holder")

                    self.interrupted(gate, "r1", meanwhile=meanwhile, by_name=by_name)
                    if waiting:
                        self.assertEqual("admitted", requests.status("v1"))
                        self.assertEqual((1, 0), gate.state())
                        gate.leave("v1")
                    self.assertEqual((0, 0), gate.state())
                    self.assertEqual(1, sum(event.get("released") == "r1" or (event["event"], event["request"]) ==
                                            ("leave", "r1") for event in gate.events))

    def test_a_request_interrupted_after_its_time_has_nothing_to_give_back(self):
        gate, _ = self.gate()
        gate.enter(FAR, "holder")
        deadline = self.clock.now + 30

        def meanwhile():
            self.clock.now = deadline
            gate.leave("holder")

        self.interrupted(gate, "r1", deadline, meanwhile=meanwhile)
        self.assertEqual((0, 0), gate.state())
        self.assertEqual([("admit", "holder"), ("enqueue", "r1"), ("expire", "r1"), ("leave", "holder")],
                         self.names(gate))

    def held(self, gate, name):
        """A slot whose request marks its ticket itself."""
        ticket = gates.Ticket(name, FAR)
        self.assertEqual("admitted", gate.admit(ticket).status)
        return ticket

    def test_a_ticket_that_is_gone_twice_frees_one_slot(self):
        gate, requests = self.gate(limit=2)
        first, second = self.held(gate, "first"), self.held(gate, "second")
        for name in ("r1", "r2"):
            requests.wait(name, FAR)
        for _ in range(3):
            first.gone = True
            gate.settle()
        self.assertEqual("admitted", requests.status("r1"))
        self.assertEqual((2, 1), gate.state())
        self.assertTrue(requests.threads["r2"].is_alive())
        second.gone = True
        gate.settle()
        self.assertEqual("admitted", requests.status("r2"))

    def test_the_mark_alone_frees_a_slot(self):
        """Its request was stopped before it could come to the gate.  The next one who comes hands the slot over,
        and a request that waits comes by itself."""
        for newcomer in (True, False):
            with self.subTest(newcomer=newcomer), mock.patch.object(gates, "LOOK_S", 60 if newcomer else 0.01):
                gate, requests = self.gate()
                holder = self.held(gate, "holder")
                requests.wait("r1", FAR)
                holder.gone = True
                if newcomer:
                    requests.start("r2", FAR)
                self.assertEqual("admitted", requests.status("r1"))
                self.assertEqual([("handoff", "holder")], [(event["event"], event["released"])
                                                           for event in gate.events if "released" in event])
                gate.leave("r1")
                if newcomer:
                    self.assertEqual("admitted", requests.status("r2"))
                    gate.leave("r2")
                self.assertEqual((0, 0), gate.state())

    def test_a_request_that_ends_in_the_middle_of_a_look(self):
        """Its thread marks the ticket without the lock.  A request that waits has no slot to give back."""
        class Ending(gates.Ticket):
            asked = 0
            gone = property(lambda ticket: ticket._asked() > 1, lambda ticket, value: None)

            def _asked(self):
                self.asked += 1
                return self.asked

        gate, _ = self.gate()
        self.held(gate, "holder")
        with gate._lock:
            self.assertTrue(gate._arrive(Ending("r1", FAR)))
        gate.settle()
        self.assertEqual((1, 1), gate.state())
        gate.settle()
        self.assertEqual([("admit", "holder"), ("enqueue", "r1"), ("withdraw", "r1")], self.names(gate))

    def test_the_next_look_completes_an_interrupted_one(self):
        """One of two slots is free again, and four requests wait: one has no time left, one is gone, two are valid."""
        step, stopped = 0, True
        while stopped:
            step, self.clock = step + 1, Clock()
            gate, _ = self.gate(limit=2)
            first, second = self.held(gate, "first"), self.held(gate, "second")
            soon = self.clock.now + 30
            # In the queue, without a thread that waits there and looks as well.
            waiting = [gates.Ticket(name, deadline) for name, deadline in
                       (("expired", soon), ("gone", FAR), ("next", FAR), ("last", FAR))]
            with gate._lock:
                self.assertEqual([True] * 4, [gate._arrive(ticket) for ticket in waiting])
            self.clock.now = soon
            first.gone = waiting[1].gone = True
            stopped = sb.interrupted(gate.settle, step, gates)
            with self.subTest(step=step):
                # Who has the slot runs on at once.  Nobody else would wake it.
                self.assertFalse(waiting[2].status is not None and waiting[2].wake.locked())
                gate.settle()
                self.assertEqual((2, 1), gate.state())
                self.assertEqual(["expired", None, "admitted", None], [ticket.status for ticket in waiting])
                second.gone = True
                gate.settle()
                self.assertEqual("admitted", waiting[3].status)
                waiting[2].gone = waiting[3].gone = True
                gate.settle()
                self.assertEqual((0, 0), gate.state())
        self.assertGreater(step, 40)

    @unittest.skipUnless(hasattr(signal, "pthread_kill"), "needs a signal for one thread")
    def test_a_signal_ends_a_real_wait(self):
        """The same with the interpreter's own way to interrupt a thread that waits for a lock."""
        def interrupt(signum, frame):
            raise Interrupted

        previous = signal.signal(signal.SIGUSR1, interrupt)
        self.addCleanup(signal.signal, signal.SIGUSR1, previous)
        gate, requests = self.gate()
        gate.enter(FAR, "holder")
        main = threading.get_ident()

        def later():
            gate.wait_until(lambda active, queued: queued == 1, 5)
            signal.pthread_kill(main, signal.SIGUSR1)

        thread = threading.Thread(target=later)
        thread.start()
        with self.assertRaises(Interrupted):
            gate.enter(FAR, "r1")
        thread.join(5)
        self.assertEqual((1, 0), gate.state())
        gate.leave("holder")
        self.assertEqual((0, 0), gate.state())


class RaceTests(unittest.TestCase):
    def test_many_requests_that_expire_while_slots_return(self):
        """On the real clock.  Nobody is admitted after his time, no slot is lost or given back twice, and
        whoever had time until the end is served in the order of arrival."""
        gate = AdmissionGate(limit=2, queue_limit=40)
        chance, deadlines, statuses = random.Random(69), {}, {}
        lock = threading.Lock()

        def request(name, deadline, hold):
            admission = gate.enter(deadline, name)
            with lock:
                statuses[name] = admission.status
            if admission.status == "admitted":
                time.sleep(hold)
                gate.leave(name)

        threads = []
        for index in range(120):
            name = f"r{index}"
            deadlines[name] = time.monotonic() + (30 if index % 3 == 0 else chance.uniform(-0.002, 0.03))
            threads.append(threading.Thread(target=request, args=(name, deadlines[name], chance.uniform(0, 0.002))))
            threads[-1].start()
            time.sleep(0.0005)
        for thread in threads:
            thread.join(30)
        self.assertEqual((0, 0), gate.state())
        admitted = [event for event in gate.events if event["event"] in ("admit", "handoff")]
        self.assertEqual([], [event for event in admitted if event["t"] >= deadlines[event["request"]]])
        self.assertEqual({name for name, status in statuses.items() if status == "admitted"},
                         {event["request"] for event in admitted})
        self.assertEqual(len(admitted), len({event["request"] for event in admitted}))
        waited = [event["request"] for event in gate.events if event["event"] == "enqueue"]
        served = [event["request"] for event in gate.events if event["event"] == "handoff"]
        self.assertEqual([name for name in waited if name in set(served)], served)
        for name, status in statuses.items():
            if int(name[1:]) % 3 == 0:
                self.assertIn(status, ("admitted", "rejected"), name)
        self.assertLessEqual(max(event["active"] for event in gate.events), 2)


class OpenTests(unittest.TestCase):
    """The same through DirectClient.open, for the readers of both callers."""

    def client(self, *backends, **options):
        for backend in backends:
            self.addCleanup(backend.dispose)
        return Client(*backends, **options)

    def read(self, direct, caller, deadline):
        """One read of a caller, from its arrival to its result."""
        if caller.name == "receipt":
            return direct.read_once("reader", "dependency", DEPENDENCY, deadline=deadline, lineage=sb.LINEAGE[2])
        profile = sb.application.ApplicationClient(direct, direct)
        dependency = sb.application._Dependency(DEPENDENCY, profile._issuer, sb.LINEAGE[2])
        return profile.read_once("reader", dependency, sb.KEY, deadline=deadline)

    def unused(self, direct):
        """Nothing of the client is taken any more."""
        self.assertEqual(((0, 0), 0), (direct.admission.state(), direct.connections.open("reader")))

    @both
    def test_no_session_for_a_read_that_has_only_its_reserve_left(self, caller):
        """At a free slot as in the queue: its WAIT could not begin."""
        clock = Clock()
        for left, reason in ((0.9, "RESERVE"), (0, "DEADLINE")):
            with self.subTest(left=left):
                direct = self.client(Backend(), read_reserve_s=1.0, admission_log=True)
                deadline = Deadline(5, clock=clock)
                clock.now = deadline.at - left
                result = self.read(direct, caller, deadline)
                self.assertEqual(("TIMEOUT", reason, None, left > 0),
                                 (result.outcome, result.reason, result.envelope.core, result.envelope.in_time))
                self.assertIsNone(caller.rows(result))
                self.assertEqual(([], ["late"]), (direct.dials, [event["event"] for event in direct.admission.events]))
                self.assertEqual(1, direct.counters.snapshot()["admission", "late"])
                self.unused(direct)

    @both
    def test_a_read_with_more_than_its_reserve_is_served(self, caller):
        direct = self.client(Backend(), read_reserve_s=1.0)
        self.assertEqual("SATISFIED", self.read(direct, caller, Deadline(30)).outcome)
        self.unused(direct)

    @both
    def test_an_expired_read_leaves_its_neighbours_their_turn(self, caller):
        """One reader holds the only slot.  The time of the first in the queue ends there, two others wait for
        their turn, and each slot and each connection comes back once."""
        entered, release, results, passed = threading.Event(), threading.Event(), {}, [0]
        direct = self.client(*(Backend() for _ in range(3)), read_limit=1, read_queue=3, read_reserve_s=0,
                             admission_log=True)
        direct.admission._clock = lambda: time.monotonic() + passed[0]

        def hold():
            with direct.open("reader", deadline=Deadline(60)):
                entered.set()
                release.wait(10)

        def request(name, budget):
            results[name] = self.read(direct, caller, Deadline(budget))

        threads = [threading.Thread(target=hold)]
        threads[0].start()
        self.assertTrue(entered.wait(5))
        with mock.patch.object(gates, "LOOK_S", 0.01):
            for place, (name, budget) in enumerate((("short", 20), ("first", 60), ("second", 60)), 1):
                threads.append(threading.Thread(target=request, args=(name, budget)))
                threads[-1].start()
                self.assertTrue(direct.admission.wait_until(lambda active, queued: queued == place, 5))
            passed[0] = 30
            threads[1].join(5)
            self.assertEqual(("TIMEOUT", "READ_QUEUE"), (results["short"].outcome, results["short"].reason))
            self.assertEqual((1, 2), direct.admission.state())
            release.set()
            for thread in threads:
                thread.join(10)
        self.assertEqual(["SATISFIED"] * 2, [results[name].outcome for name in ("first", "second")])
        # The client counts its reads: the holder is 1, then come the short one, the first and the second.
        self.assertEqual([("admit", 1), ("enqueue", 2), ("enqueue", 3), ("enqueue", 4), ("expire", 2),
                          ("handoff", 3), ("handoff", 4), ("leave", 4)],
                         [(event["event"], event["request"]) for event in direct.admission.events])
        self.unused(direct)
        counts = direct.counters.snapshot()
        self.assertEqual((3, 1), (counts["admission", "admitted"], counts["admission", "expired"]))

    @both
    def test_a_full_queue_is_told_from_a_late_read(self, caller):
        direct = self.client(Backend(), read_limit=1, read_queue=0, read_reserve_s=0.5)
        with direct.open("reader"):
            answers = [self.read(direct, caller, Deadline(budget)) for budget in (30, 0.4)]
        self.assertEqual([("REJECTED", "READ_QUEUE"), ("TIMEOUT", "RESERVE")],
                         [(answer.outcome, answer.reason) for answer in answers])
        counts = direct.counters.snapshot()
        self.assertEqual((1, 1, 1), tuple(counts["admission", word] for word in ("admitted", "rejected", "late")))
        self.unused(direct)

    def test_the_slot_comes_back_whatever_ends_the_request(self):
        """From the admission on, nothing lies between the slot and its return."""
        for broken in ("counters.add", "connections.take"):
            with self.subTest(broken=broken):
                direct = self.client()
                part, name = broken.split(".")
                with mock.patch.object(getattr(direct, part), name, side_effect=Interrupted):
                    with self.assertRaises(Interrupted):
                        with direct.open("reader", deadline=Deadline(30)):
                            pass
                self.unused(direct)

    @both
    def test_a_read_interrupted_at_any_step_keeps_nothing(self, caller):
        """Neither its slot nor its connection, and nobody watches it any more."""
        step, stopped, kept = 0, True, {}
        while stopped:
            step += 1
            with self.interruptible(1) as direct:
                stopped = interrupted(lambda: self.read(direct, caller, Deadline(30)), step,
                                      sb.client, gates, sb.bounds, contextlib)
                # As the next read would.
                direct.admission.settle()
                left = (direct.admission.state(), direct.connections.open("reader"), direct.watchdog.watched(),
                        direct.close(5))
            if left != ((0, 0), 0, 0, True):
                kept[step] = left
        self.assertEqual({}, kept)
        self.assertGreater(step, 300)

    @both
    def test_a_read_interrupted_at_any_step_at_the_gate_leaves_its_neighbours_their_turn(self, caller):
        """It is the first in the queue when the slot comes back, and another read waits behind it."""
        step, stopped = 0, True
        while stopped:
            step += 1
            holding, ended, results = threading.Event(), threading.Event(), []
            with self.interruptible(3, read_limit=1, read_queue=2, read_reserve_s=0) as direct:
                def until(waiting):
                    limit = time.monotonic() + 5
                    while not ended.is_set() and direct.admission.state()[1] < waiting and time.monotonic() < limit:
                        time.sleep(0.0002)

                def hold():
                    with direct.open("reader", deadline=Deadline(30)):
                        holding.set()
                        until(2)

                def follow():
                    until(1)
                    results.append(self.read(direct, caller, Deadline(2)).outcome)

                neighbours = [threading.Thread(target=action, daemon=True) for action in (hold, follow)]
                neighbours[0].start()
                self.assertTrue(holding.wait(5))
                neighbours[1].start()
                stopped = interrupted(lambda: self.read(direct, caller, Deadline(2)), step, gates)
                ended.set()
                for thread in neighbours:
                    thread.join(10)
                with self.subTest(step=step):
                    self.assertEqual(["SATISFIED"], results)
                    self.unused(direct)
        self.assertGreater(step, 30)

    @both
    def test_a_session_whose_end_is_interrupted_passes_its_slot_on(self, caller):
        """At any step of that end.  The read that waits may not have the time to look by itself."""
        step, stopped, asleep = 0, True, []
        while stopped:
            step += 1
            with self.interruptible(2, read_limit=1, read_queue=1, read_reserve_s=0) as direct, \
                    mock.patch.object(gates, "LOOK_S", 60):
                session, results = direct.open("reader", deadline=Deadline(30)), []
                session.__enter__()
                neighbour = threading.Thread(target=lambda: results.append(self.read(direct, caller, Deadline(30))))
                neighbour.start()
                self.assertTrue(direct.admission.wait_until(lambda active, queued: queued == 1, 5))
                stopped = interrupted(lambda: session.__exit__(None, None, None), step, sb.client, gates, sb.bounds)
                if direct.admission.state()[1]:
                    asleep.append(step)
                    direct.admission.settle()
                neighbour.join(10)
                self.assertEqual(["SATISFIED"], [result.outcome for result in results])
                self.unused(direct)
        self.assertEqual([], asleep)
        self.assertGreater(step, 50)

    @contextlib.contextmanager
    def interruptible(self, reads, **options):
        """A client whose waiting threads look around often, and which leaves nothing open for the next step."""
        backends = [Backend() for _ in range(reads)]
        direct = Client(*backends, **options)
        direct.watchdog._linger = 0.01
        with mock.patch.object(gates, "LOOK_S", 0.01), warnings.catch_warnings():
            # The interpreter closes the socket of a session whose constructor was stopped.
            warnings.simplefilter("ignore", ResourceWarning)
            yield direct
        for backend in backends:
            backend.dispose()

    def test_a_request_that_got_no_slot_gives_none_back(self):
        direct = self.client(Backend(), read_limit=1, read_queue=0)
        with direct.open("reader"):
            for budget in (30, 0.1):
                with self.assertRaises(sb.Refusal):
                    with direct.open("reader", deadline=Deadline(budget)):
                        pass
                self.assertEqual((1, 0), direct.admission.state())
        self.unused(direct)


if __name__ == "__main__":
    unittest.main()
