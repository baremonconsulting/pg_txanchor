"""TXA-27, scenario O2: protected reads under open-loop arrivals while replay is paused
or slowed.  These tests need no server: they check the admission gate, the arrival
schedule, the request runner against stand-in sessions and every check of the audit
against recorded evidence that is changed so that the check must fail."""

import pathlib
import sys
import threading
import time
import types
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


sys.path.insert(0, str(ROOT / "test"))
import scripted_backend as sb  # noqa: E402  (the loader of the lab modules)
import whole_results as whole  # noqa: E402


def load_driver(name="direct_overload_cases"):
    """A lab module, without psycopg2 behind its stand-in."""
    module, = sb.load(name)
    return module


gates = load_driver("admission_gate")
AdmissionGate = gates.AdmissionGate


class AdmissionGateTests(unittest.TestCase):
    def test_slots_then_queue_then_rejection(self):
        gate = AdmissionGate(limit=2, queue_limit=1)
        far = time.monotonic() + 5
        self.assertEqual("admitted", gate.enter(far, "r1").status)
        self.assertEqual("admitted", gate.enter(far, "r2").status)
        waiter = threading.Thread(target=gate.enter, args=(far, "r3"))
        waiter.start()
        self.assertTrue(gate.wait_until(lambda active, queued: queued == 1, 2))
        rejected = gate.enter(far, "r4")
        self.assertEqual("rejected", rejected.status)
        self.assertEqual(0.0, rejected.queued_s)
        gate.leave("r1")
        waiter.join(2)
        self.assertFalse(waiter.is_alive())
        self.assertEqual((2, 0), gate.state())

    def test_a_freed_slot_goes_to_the_oldest_waiter_not_to_a_newcomer(self):
        gate = AdmissionGate(limit=1, queue_limit=2)
        far = time.monotonic() + 5
        gate.enter(far, "r1")
        results = {}

        def wait(name):
            results[name] = gate.enter(far, name)

        first = threading.Thread(target=wait, args=("r2",))
        first.start()
        self.assertTrue(gate.wait_until(lambda active, queued: queued == 1, 2))
        second = threading.Thread(target=wait, args=("r3",))
        second.start()
        self.assertTrue(gate.wait_until(lambda active, queued: queued == 2, 2))
        gate.leave("r1")
        first.join(2)
        self.assertEqual("admitted", results["r2"].status)
        # The slot passed straight to r2, and r3 still waits.
        self.assertEqual((1, 1), gate.state())
        gate.leave("r2")
        second.join(2)
        self.assertEqual("admitted", results["r3"].status)
        gate.leave("r3")
        self.assertEqual((0, 0), gate.state())

    def test_a_newcomer_never_overtakes_a_waiter(self):
        gate = AdmissionGate(limit=1, queue_limit=1)
        far = time.monotonic() + 5
        gate.enter(far, "r1")
        waiter = threading.Thread(target=gate.enter, args=(far, "r2"))
        waiter.start()
        self.assertTrue(gate.wait_until(lambda active, queued: queued == 1, 2))
        gate.leave("r1")
        # r2 owns the slot even if its thread has not run yet: r3 has to queue and runs out of time.
        self.assertEqual("expired", gate.enter(time.monotonic() + 0.1, "r3").status)
        waiter.join(2)
        self.assertEqual(["admit", "enqueue", "handoff", "enqueue", "expire"],
                         [event["event"] for event in gate.events])
        gate.leave("r2")
        self.assertEqual((0, 0), gate.state())

    def test_a_waiter_leaves_the_queue_at_its_deadline(self):
        gate = AdmissionGate(limit=1, queue_limit=1)
        gate.enter(time.monotonic() + 5, "r1")
        start = time.monotonic()
        result = gate.enter(start + 0.2, "r2")
        elapsed = time.monotonic() - start
        self.assertEqual("expired", result.status)
        self.assertGreaterEqual(elapsed, 0.19)
        self.assertLess(elapsed, 1.0)
        self.assertGreaterEqual(result.queued_s, 0.19)
        self.assertEqual((1, 0), gate.state())

    def test_a_deadline_in_the_past_never_waits(self):
        gate = AdmissionGate(limit=1, queue_limit=4)
        gate.enter(time.monotonic() + 5, "r1")
        self.assertEqual("late", gate.enter(time.monotonic() - 1, "r2").status)
        self.assertEqual((1, 0), gate.state())

    def test_no_queue_rejects_when_full(self):
        gate = AdmissionGate(limit=1, queue_limit=0)
        far = time.monotonic() + 5
        gate.enter(far, "r1")
        self.assertEqual("rejected", gate.enter(far, "r2").status)

    def test_without_a_limit_every_request_is_admitted_and_counted(self):
        gate = AdmissionGate(limit=None, queue_limit=0)
        far = time.monotonic() + 5
        for index in range(50):
            self.assertEqual("admitted", gate.enter(far, f"r{index}").status)
        self.assertEqual((50, 0), gate.state())
        self.assertEqual(50, max(event["active"] for event in gate.events))

    def test_leave_without_a_slot_is_an_error(self):
        gate = AdmissionGate(limit=1, queue_limit=0)
        with self.assertRaises(RuntimeError):
            gate.leave("r1")

    def test_invalid_limits_are_refused(self):
        for limit, queue_limit in ((0, 0), (-1, 0), (1, -1), (None, 1), (1.5, 0), (True, 0), (1, 1.5), (1, True)):
            with self.subTest(limit=limit, queue_limit=queue_limit), self.assertRaises(ValueError):
                AdmissionGate(limit=limit, queue_limit=queue_limit)

    def test_the_event_log_replays_to_the_same_counts(self):
        gate = AdmissionGate(limit=3, queue_limit=4)
        far = time.monotonic() + 5
        threads = []
        lock = threading.Lock()
        outcomes = []

        def request(name, hold):
            result = gate.enter(far, name)
            with lock:
                outcomes.append(result.status)
            if result.status == "admitted":
                time.sleep(hold)
                gate.leave(name)

        for index in range(12):
            thread = threading.Thread(target=request, args=(f"r{index}", 0.05))
            threads.append(thread)
            thread.start()
        for thread in threads:
            thread.join(5)
        self.assertEqual((0, 0), gate.state())
        active = queued = 0
        for event in gate.events:
            kind = event["event"]
            if kind == "admit":
                active += 1
            elif kind == "enqueue":
                queued += 1
            elif kind == "handoff":
                queued -= 1
            elif kind == "expire":
                queued -= 1
            elif kind == "leave":
                active -= 1
            self.assertEqual((active, queued), (event["active"], event["queued"]), event)
            self.assertLessEqual(active, 3)
            self.assertLessEqual(queued, 4)
        self.assertEqual(12, len(outcomes))
        self.assertEqual(outcomes.count("admitted"), sum(e["event"] in ("admit", "handoff") for e in gate.events))
        times = [event["t"] for event in gate.events]
        self.assertEqual(sorted(times), times)



driver = load_driver()


class ScheduleTests(unittest.TestCase):
    def test_the_schedule_is_seeded_and_inside_the_window(self):
        first = driver.poisson_schedule(10, 60, 7)
        self.assertEqual(first, driver.poisson_schedule(10, 60, 7))
        self.assertNotEqual(first, driver.poisson_schedule(10, 60, 8))
        self.assertTrue(all(0 < t < 60 for t in first))
        self.assertEqual(sorted(first), first)
        self.assertLess(abs(len(first) - 600), 100)

    def test_the_schedule_hash_covers_every_arrival(self):
        schedule = driver.poisson_schedule(4, 10, 1)
        changed = list(schedule)
        changed[-1] += 0.000001
        self.assertNotEqual(driver.schedule_sha(schedule), driver.schedule_sha(changed))


class PlanTests(unittest.TestCase):
    def test_every_arm_names_its_stall_rate_gate_and_budget(self):
        arms = driver.plan()
        self.assertEqual(["paused", "slow-under", "slow-over", "no-gate", "writer-held", "unbounded"],
                         [arm["name"] for arm in arms])
        for arm in arms:
            with self.subTest(arm=arm["name"]):
                self.assertIn(arm["stall"], ("pause", "delay"))
                self.assertGreater(arm["rate"], 0)
                self.assertGreater(arm["budget_s"], arm["reserve_s"])
        # Only the comparison arm repeats a seed: the paused arm's, for the same arrivals.
        self.assertEqual(len({a["seed"] for a in arms}), len(arms) - 1)

    def test_the_comparison_differs_from_the_paused_arm_only_in_its_limits(self):
        arms = {arm["name"]: arm for arm in driver.plan()}
        paused, unbounded = arms["paused"], arms["unbounded"]
        self.assertEqual((None, 0), (unbounded["limit"], unbounded["queue_limit"]))
        self.assertEqual("control", unbounded["role"])
        same = {key: value for key, value in paused.items() if key not in ("name", "role", "limit", "queue_limit")}
        self.assertEqual(same, {key: unbounded[key] for key in same})

    def test_the_controls_differ_from_the_paused_arm_in_one_respect(self):
        arms = {arm["name"]: arm for arm in driver.plan()}
        paused, no_gate, held = arms["paused"], arms["no-gate"], arms["writer-held"]
        self.assertIsNone(no_gate["limit"])
        self.assertEqual(0, no_gate["queue_limit"])
        self.assertTrue(held["hold_writer"])
        self.assertFalse(paused["hold_writer"])
        same = ("stall", "rate", "duration_s", "stall_from_s", "stall_to_s")
        self.assertEqual([paused[key] for key in same], [held[key] for key in same])
        self.assertEqual([paused[key] for key in same], [no_gate[key] for key in same])
        self.assertEqual((paused["limit"], paused["queue_limit"], paused["budget_s"]),
                         (held["limit"], held["queue_limit"], held["budget_s"]))

    def test_the_slowed_arms_sit_on_both_sides_of_the_capacity(self):
        # The standby applies each COMMIT about D after it, whatever happens in the gate, so a
        # request stays about D in the gate: queue time overlaps the delay.  The gate then holds
        # rate * D requests, and rejects only when that exceeds limit + queue_limit.
        arms = {arm["name"]: arm for arm in driver.plan()}
        under, over = arms["slow-under"], arms["slow-over"]
        self.assertEqual(under["delay_ms"], over["delay_ms"])
        self.assertAlmostEqual(0.5 * under["limit"], under["rate"] * under["delay_ms"] / 1000)
        self.assertAlmostEqual(2.0 * (over["limit"] + over["queue_limit"]), over["rate"] * over["delay_ms"] / 1000)
        for arm in (under, over):
            # An admitted read can always wait out the delay within its budget.
            self.assertLessEqual(arm["delay_ms"] / 1000, arm["budget_s"] - arm["reserve_s"])


home = whole.home


def envelope(core, pid, state=None):
    """What the client says about a finished request besides its outcome."""
    return types.SimpleNamespace(**whole.envelope(core, pid, state=state))


class FakeSession:
    def __init__(self, client, label, writer):
        self.client, self.label, self.writer = client, label, writer
        self.pid = client.next_pid()
        self._identity = (1, 2, self.pid, "start", not writer)
        self.trace = []

    def capture(self, request, operation):
        self.client.log.append(("capture", request, self.client.now()))
        self.trace.append(dict(phase="before_commit", request=request, xid=700))
        outcome = self.client.capture_outcome
        return types.SimpleNamespace(outcome=outcome, token=f"TXA2:token-{request}" if outcome == "EXACT" else None,
                                     lineage="b2", expired=False, envelope=envelope(outcome, self.pid, "COMMITTED"))

    def protected_read(self, request, token, *, lineage, wait_ms=None):
        self.client.log.append(("read", request, wait_ms, self.client.now()))
        self.client.reads_started.set()
        self.client.hold.wait(5)
        self.trace.append(dict(phase="snapshot", receipts={request: [request, "op", 700]}))
        return types.SimpleNamespace(outcome=self.client.read_outcome, receipt=(request, "op", 700),
                                     envelope=envelope(self.client.read_outcome, self.pid))


class FakeClient:
    def __init__(self, *, refuse_reader=None, capture_outcome="EXACT", read_outcome="SATISFIED"):
        self.log = []
        self.refuse_reader = refuse_reader
        self.capture_outcome = capture_outcome
        self.read_outcome = read_outcome
        self.hold = threading.Event()
        self.hold.set()
        self.reads_started = threading.Event()
        self._pid = 100
        self._lock = threading.Lock()
        self.start = time.monotonic()

    def now(self):
        return time.monotonic() - self.start

    def next_pid(self):
        with self._lock:
            self._pid += 1
            return self._pid

    def open(self, label=None, *, writer=False):
        client = self

        class Context:
            def __enter__(self):
                if not writer and client.refuse_reader:
                    error = driver.Refusal("AUTHORITY_UNKNOWN")
                    error.__cause__ = RuntimeError(client.refuse_reader)
                    raise error
                self.session = FakeSession(client, label, writer)
                client.log.append(("open", "writer" if writer else label, client.now()))
                return self.session

            def __exit__(self, *exc):
                client.log.append(("close", "writer" if writer else label, client.now()))
                return False

        return Context()


def receipt_caller(client):
    """The receipt workload in front of a stand-in client."""
    caller = object.__new__(driver.CALLERS["receipt"])
    caller.client = client
    return caller


def runner(client, gate, **options):
    settings = dict(reader="reader", budget_s=2.0, reserve_s=0.5, hold_writer=False, t0=time.monotonic())
    settings.update(options)
    return driver.Runner(receipt_caller(client), gate, **settings)


import datetime as _dt
STAMP = _dt.datetime(2026, 12, 24, tzinfo=_dt.timezone.utc)


class SamplerTests(unittest.TestCase):
    def test_the_sampler_takes_a_last_sample_after_it_is_stopped(self):
        from unittest import mock
        lab = types.SimpleNamespace(monitor_reader=object(), monitor_writer=object(),
                                    caller=types.SimpleNamespace(user="writer", reader_user="reader"))
        sampler = driver.Sampler(lab, time.monotonic())
        sampler.stop.set()
        rows = {id(lab.monitor_reader): [(STAMP, "0/1", "0/1", "not paused", [], [], 1)],
                id(lab.monitor_writer): [(STAMP, "0/1", [], 1)]}
        with mock.patch.object(driver, "query", lambda conn, *args: rows[id(conn)]):
            sampler.run()
        self.assertIsNone(sampler.failure)
        self.assertEqual(["reader", "writer"], [s["node"] for s in sampler.samples])


class RunnerTests(unittest.TestCase):
    def test_the_writer_connection_closes_before_the_read_enters_the_gate(self):
        client = FakeClient()
        record = runner(client, AdmissionGate(limit=1, queue_limit=0)).run(1, "o2-1", 0.0)
        self.assertEqual("SATISFIED", record["outcome"])
        events = [entry[:2] for entry in client.log]
        self.assertEqual([("open", "writer"), ("capture", "o2-1"), ("close", "writer"), ("open", "reader"),
                          ("read", "o2-1"), ("close", "reader")], events)
        self.assertLessEqual(record["writer_closed"], record["submitted"])
        self.assertLessEqual(record["released"], record["closed"])
        self.assertLessEqual(record["closed"], record["left"])
        self.assertEqual(700, record["xid"])

    def test_the_held_writer_control_keeps_the_writer_until_the_read_ends(self):
        client = FakeClient()
        record = runner(client, AdmissionGate(limit=1, queue_limit=0), hold_writer=True).run(1, "o2-1", 0.0)
        events = [entry[:2] for entry in client.log]
        self.assertEqual([("open", "writer"), ("capture", "o2-1"), ("open", "reader"), ("read", "o2-1"),
                          ("close", "reader"), ("close", "writer")], events)
        self.assertGreater(record["writer_closed"], record["submitted"])

    def test_queue_time_comes_off_the_wait(self):
        client = FakeClient()
        gate = AdmissionGate(limit=1, queue_limit=1)
        holder = runner(client, gate)
        client.hold.clear()
        first = threading.Thread(target=holder.run, args=(1, "o2-1", 0.0))
        first.start()
        self.assertTrue(client.reads_started.wait(2))
        second = {}
        thread = threading.Thread(target=lambda: second.update(holder.run(2, "o2-2", 0.0)))
        thread.start()
        self.assertTrue(gate.wait_until(lambda active, queued: queued == 1, 2))
        time.sleep(0.3)
        client.hold.set()
        first.join(5)
        thread.join(5)
        self.assertEqual("SATISFIED", second["outcome"])
        self.assertGreaterEqual(second["queued_s"], 0.29)
        budget_left = second["submitted"] + 2.0 - 0.5 - second["decided"]
        self.assertAlmostEqual(budget_left * 1000, second["wait_ms"], delta=2)
        self.assertLess(second["wait_ms"], 1500 - 280)

    def test_a_full_gate_rejects_without_touching_the_reader(self):
        client = FakeClient()
        gate = AdmissionGate(limit=1, queue_limit=0)
        gate.enter(time.monotonic() + 5, "other")
        record = runner(client, gate).run(1, "o2-1", 0.0)
        self.assertEqual("REJECTED", record["outcome"])
        self.assertNotIn(("open", "reader"), [entry[:2] for entry in client.log])
        self.assertEqual((1, 0), gate.state())

    def test_a_queued_request_times_out_with_its_budget(self):
        client = FakeClient()
        gate = AdmissionGate(limit=1, queue_limit=1)
        gate.enter(time.monotonic() + 5, "other")
        record = runner(client, gate, budget_s=0.8, reserve_s=0.3).run(1, "o2-1", 0.0)
        self.assertEqual("QUEUE_TIMEOUT", record["outcome"])
        self.assertAlmostEqual(0.5, record["finished"] - record["submitted"], delta=0.1)
        self.assertEqual((1, 0), gate.state())

    def test_a_refused_connection_keeps_its_outcome_and_cause_and_frees_the_slot(self):
        client = FakeClient(refuse_reader="FATAL:  remaining connection slots are reserved")
        gate = AdmissionGate(limit=None, queue_limit=0)
        record = runner(client, gate).run(1, "o2-1", 0.0)
        self.assertEqual("AUTHORITY_UNKNOWN", record["outcome"])
        self.assertIn("remaining connection slots", record["cause"])
        self.assertEqual((0, 0), gate.state())

    def test_a_failed_capture_never_reads(self):
        client = FakeClient(capture_outcome="COMMIT_UNKNOWN")
        gate = AdmissionGate(limit=1, queue_limit=0)
        record = runner(client, gate).run(1, "o2-1", 0.0)
        self.assertEqual("NO_TOKEN", record["outcome"])
        self.assertEqual("COMMIT_UNKNOWN", record["capture"])
        self.assertEqual([], [entry for entry in client.log if entry[0] == "read"])
        self.assertEqual((0, 0), gate.state())



audit = load_driver("audit_overload")
TINY = dict(name="paused", role="bounded", stall="pause", rate=6.0, duration_s=8.0, stall_from_s=3.0,
            stall_to_s=5.0, delay_ms=0, limit=2, queue_limit=2, budget_s=1.0, reserve_s=0.2,
            hold_writer=False, seed=5)
SLOW_UNDER = dict(TINY, name="slow-under", stall="delay", rate=2.0, duration_s=8.0, stall_from_s=0.0,
                  stall_to_s=8.0, delay_ms=500, seed=6)
SLOW_OVER = dict(SLOW_UNDER, name="slow-over", rate=16.0, seed=7)
READER_SETTINGS = [["hot_standby_feedback", "off", None], ["max_connections", "100", None],
                   ["max_standby_archive_delay", "30000", "ms"], ["max_standby_streaming_delay", "120000", "ms"],
                   ["recovery_min_apply_delay", "0", "ms"], ["reserved_connections", "0", None],
                   ["superuser_reserved_connections", "3", None], ["wal_receiver_status_interval", "1", "s"]]
WRITER_SETTINGS = [["max_connections", "100", None], ["synchronous_standby_names", "", None]]


text_lsn = whole.lsn


def commit_record(index):
    """Where the COMMIT record of the request with this number starts and ends."""
    return 0x100000 + index * 0x100 - 0x20, 0x100000 + index * 0x100


def own_row(caller, request, index, xid):
    """What the writer holds for the request, and the phase with which a read's snapshot holds it."""
    if caller == "application":
        return [[index, 1000 + index]], dict(phase="application_snapshot", rows=[[index, 1000 + index]])
    receipt = [request, "op", xid]
    return receipt, dict(phase="snapshot", receipts={request: receipt})


def simulate(arm, repetition=1, caller="receipt"):
    """Evidence of one arm as a correct laboratory would record it, from a small event simulation."""
    import heapq
    from collections import deque
    schedule = audit.poisson_schedule(arm["rate"], arm["duration_s"], arm["seed"] + 1000 * repetition)
    delay = arm["delay_ms"] / 1000 if arm["stall"] == "delay" else None
    if delay is None:
        paused, resumed = arm["stall_from_s"] + 0.01, arm["stall_to_s"] + 0.01
    else:
        paused = resumed = float("inf")
    tag = f"r{repetition}-{arm['name']}"
    records, heap, events = [], [], []
    for index, offset in enumerate(schedule, 1):
        name = f"o2-r{repetition}-{arm['name']}-{index}"
        record = dict(index=index, request=name, scheduled=offset, started=offset + 0.001, outcome=None,
                      writer_opened=offset + 0.001, writer_pid=10000 + index, captured=offset + 0.011,
                      capture="EXACT", token=whole.token(name, 1000 + index, commit_record(index)), xid=1000 + index,
                      writer_closed=offset + 0.012, submitted=offset + 0.013, core=None, end=commit_record(index)[1],
                      write=whole.envelope("EXACT", 10000 + index, state="COMMITTED"))
        row, record["snapshot"] = own_row(caller, name, index, record["xid"])
        record["effects"] = [dict(value=row, xid=str(record["xid"]))]
        record["write_trace"] = whole.timed(
            whole.write_steps(name, record["xid"], 6, commit_record(index)),
            *(offset + after for after in (0.004, 0.005, 0.010, 0.0105, 0.0105, 0.011)))
        visible = record["captured"] + 0.002
        if delay is not None:
            # The standby applies the COMMIT the delay after the commit, just before the token.
            record["covered"] = record["captured"] - 0.001 + delay
        else:
            record["covered"] = resumed + 0.001 if paused <= visible < resumed else visible
        records.append(record)
        heapq.heappush(heap, (record["submitted"], 1, "arrive", index))
    active, queue = 0, deque()

    def log(t, kind, request, **details):
        events.append(dict(t=round(t, 6), event=kind, request=request, active=active, queued=len(queue), **details))

    def serve(record, decided):
        record["decided"], record["gate"] = decided, "admitted"
        latest = record["submitted"] + arm["budget_s"] - arm["reserve_s"]
        wait_ms = int((latest - decided) * 1000)
        if wait_ms < 1:
            record.update(outcome="BUDGET_EXHAUSTED", finished=decided, left=decided + 0.0001)
        else:
            pid, reached = 20000 + record["index"], dict(completed=dict(tli=1, end=record["end"]))
            record.update(wait_ms=wait_ms, reader_pid=pid, opened=decided + 0.002)
            start = finish = decided + 0.004
            times = [decided + after for after in (0.0024, 0.0026, 0.003, 0.0032)]
            if record["covered"] > start:
                finish = min(record["covered"], start + wait_ms / 1000)
                trace = whole.waited(pid, "success" if finish >= record["covered"] else "timeout", "BEHIND",
                                     completed=dict(tli=1, end=0))
                trace[-2].update(target=text_lsn(record["end"]), timeout_ms=wait_ms)
                times += [start, finish]
                if finish >= record["covered"]:
                    trace += whole.looked(pid, "after_wait", **reached)
                    times += [finish + 0.0008, finish + 0.001]
                record.update(wait_started=start, wait_finished=finish)
            else:
                trace = whole.compared(pid, **reached)
            if finish >= record["covered"]:
                trace += whole.released(pid, record["snapshot"], "COVERED", whole.seen(pid, **reached), **reached)
                times += [finish + after for after in (0.0012, 0.0015, 0.002, 0.003, 0.0035, 0.004)]
                record.update(outcome="SATISFIED", value=record["effects"][0]["value"], released=finish + 0.005)
            else:
                # Some timed-out reads take long to finish, so that waiters behind them run out of time.
                slow = 0.25 if record["index"] % 2 == 0 else 0.001
                record.update(outcome="TIMEOUT", value=None, released=finish + slow)
            record.update(whole.envelope(record["outcome"], pid), finished=record["released"],
                          closed=record["released"] + 0.001, left=record["released"] + 0.0015,
                          read_trace=whole.timed(whole.short(trace), *times))
        record["queued_s"] = round(decided - record["submitted"], 6)
        heapq.heappush(heap, (record["left"], 0, "leave", record["index"]))

    while heap:
        t, _, kind, index = heapq.heappop(heap)
        record = records[index - 1]
        if kind == "arrive":
            if arm["limit"] is None or (active < arm["limit"] and not queue):
                active += 1
                log(t, "admit", record["request"])
                serve(record, t)
            elif len(queue) < arm["queue_limit"]:
                queue.append(index)
                log(t, "enqueue", record["request"])
                heapq.heappush(heap, (record["submitted"] + arm["budget_s"] - arm["reserve_s"] - 0.001, 2,
                                      "expire", index))
            else:
                log(t, "reject", record["request"])
                record.update(gate="rejected", outcome="REJECTED", decided=t, finished=t, queued_s=0.0)
        elif kind == "leave":
            if queue:
                waiter = queue.popleft()
                log(t, "handoff", records[waiter - 1]["request"], released=record["request"])
                serve(records[waiter - 1], t)
            else:
                active -= 1
                log(t, "leave", record["request"])
        elif kind == "expire" and index in queue:
            queue.remove(index)
            log(t, "expire", record["request"])
            record.update(gate="expired", outcome="QUEUE_TIMEOUT", decided=t, finished=t,
                          queued_s=round(t - record["submitted"], 6))
    ended = max(r.get("left", r["finished"]) for r in records) + 0.01

    def replay(t):
        return max([r["end"] for r in records if r["covered"] <= t] + [0x100000])

    samples = []
    for step in range(int(ended * 10) + 5):
        t = round(step / 10 + 0.05, 6)
        samples.append(dict(node="reader", t=t, server="2026-12-21T00:00:00+00:00", replay=text_lsn(replay(t)),
                            receive=text_lsn(replay(t)), pause="paused" if paused <= t < resumed else "not paused",
                            pids=[r["reader_pid"] for r in records if "opened" in r and r["opened"] <= t <= r["closed"]],
                            waiting=[r["reader_pid"] for r in records
                                     if "wait_started" in r and r["wait_started"] <= t < r["wait_finished"]],
                            clients=3))
        samples.append(dict(node="writer", t=t, server="2026-12-21T00:00:00+00:00", flush="0/1000000",
                            pids=[r["writer_pid"] for r in records if r["writer_opened"] <= t <= r["writer_closed"]],
                            clients=2))
    for record in records:
        for key in ("covered", "end", "wait_started", "wait_finished", "snapshot"):
            record.pop(key, None)
    marks = [dict(event="pause", requested=arm["stall_from_s"], confirmed=paused),
             dict(event="resume", requested=arm["stall_to_s"], confirmed=resumed)] if delay is None else []
    delayed = [[name, str(arm["delay_ms"]), unit] if name == "recovery_min_apply_delay" else [name, setting, unit]
               for name, setting, unit in READER_SETTINGS]
    meta = dict(tag=tag, repetition=repetition, arm=arm, reader="reader", t0_wall=0.0,
                schedule_sha=audit.schedule_sha(schedule), arrivals=len(schedule), dispatched=list(schedule),
                marks=marks, failures=[], sampler_failure=None, ended=ended,
                settings_before=dict(reader=delayed, writer=WRITER_SETTINGS),
                settings_after=dict(reader=READER_SETTINGS, writer=WRITER_SETTINGS),
                start_lsn="0/100000", logs_before=dict(writer=0, reader=0), logs_after=dict(writer=0, reader=0))
    commits = [[str(1000 + r["index"]), *map(text_lsn, commit_record(r["index"]))] for r in records]
    return dict(meta=meta, events=events, records=records, commits=commits, caller=caller,
                samples=dict(tag=tag, samples=samples,
                             bystander=[dict(t=k / 2, ok=True, seconds=0.002) for k in range(int(ended * 2))]),
                logs=dict(writer="", reader=""))


def write_evidence(root, evidence, repeat=1):
    import json as _json
    root = pathlib.Path(root)
    meta = evidence["meta"]
    logs = evidence["logs"]
    meta = dict(meta, logs_after={node: len(logs[node].encode()) for node in logs})
    (root / "o2-plan.json").write_text(_json.dumps(dict(repeat=repeat, plan=[meta["arm"]],
                                                        caller=evidence.get("caller", "receipt"))))
    (root / "authority.jsonl").write_text(_json.dumps(evidence.get("declared", whole.DECLARED)) + "\n")
    (root / "o2-arms.jsonl").write_text(_json.dumps(meta) + "\n")
    (root / "o2-gate.jsonl").write_text(_json.dumps(dict(tag=meta["tag"], events=evidence["events"])) + "\n")
    (root / "o2-samples.jsonl").write_text(_json.dumps(evidence["samples"]) + "\n")
    (root / "o2-commits.jsonl").write_text(_json.dumps(dict(tag=meta["tag"], commits=evidence["commits"])) + "\n")
    (root / "o2-requests.jsonl").write_text("".join(_json.dumps(dict(r, tag=meta["tag"])) + "\n"
                                                    for r in evidence["records"]))
    for node, text in logs.items():
        (root / f"{node}.log").write_text(text)


class AuditTests(unittest.TestCase):
    def audit_of(self, evidence, disable=None):
        import tempfile
        from unittest import mock
        with tempfile.TemporaryDirectory() as root:
            write_evidence(root, evidence)
            if disable is None:
                return audit.audit(root)
            with mock.patch.object(audit.Arm, disable, lambda self: None):
                return audit.audit(root)

    def assert_finds(self, evidence, code, check):
        summary, problems = self.audit_of(evidence)
        tag = evidence["meta"]["tag"]
        self.assertIn(code, summary["arms"][tag]["findings"], problems[:5])
        self.assertEqual("FAIL", summary["result"])
        # The finding comes from that check: without it, the code is gone.
        summary, _ = self.audit_of(evidence, disable=check)
        self.assertNotIn(code, summary["arms"][tag]["findings"])

    def records(self, evidence, outcome=None, **having):
        return [r for r in evidence["records"] if (outcome is None or r["outcome"] == outcome)
                and all(key in r for key in having)]

    def test_the_simulated_arm_is_clean_and_exercises_every_path(self):
        evidence = simulate(TINY)
        summary, problems = self.audit_of(evidence)
        self.assertEqual([], problems)
        # One arm is not the whole plan: a clean subset is PARTIAL, never PASS.
        self.assertEqual("PARTIAL", summary["result"])
        outcomes = summary["arms"]["r1-paused"]["outcomes"]
        # With FIFO order and equal budgets a waiter mostly gets a slot before its deadline, but
        # only with the rest of its budget: it ends as TIMEOUT rather than QUEUE_TIMEOUT.
        for outcome in ("SATISFIED", "TIMEOUT", "REJECTED"):
            self.assertGreater(outcomes.get(outcome, 0), 0, outcomes)
        self.assertEqual(2, summary["arms"]["r1-paused"]["server_max_waits"])

    def test_an_arm_of_the_application_profile_is_clean(self):
        summary, problems = self.audit_of(simulate(TINY, caller="application"))
        self.assertEqual(([], "application"), (problems, summary["caller"]))
        self.assertGreater(summary["arms"]["r1-paused"]["outcomes"]["SATISFIED"], 0)

    def test_an_unknown_caller(self):
        evidence = dict(simulate(TINY), caller="another")
        self.assertEqual(["unknown caller another"], self.audit_of(evidence)[1])

    def test_a_read_that_only_the_workload_refused(self):
        evidence = simulate(TINY)
        self.records(evidence, "SATISFIED")[0].update(outcome="HISTORY_UNKNOWN", value=None)
        self.assert_finds(evidence, "workload-refusal", "check_core")

    def test_a_result_that_the_cycle_did_not_decide(self):
        evidence = simulate(TINY)
        self.records(evidence, "SATISFIED")[0]["core"] = "BEHIND"
        self.assert_finds(evidence, "core-differs", "check_core")

    def test_a_read_that_does_not_say_what_the_cycle_decided(self):
        evidence = simulate(TINY)
        del self.records(evidence, "TIMEOUT")[0]["core"]
        self.assert_finds(evidence, "no-envelope", "check_core")

    def test_a_read_that_the_gate_of_the_harness_refused_has_no_result_of_the_client(self):
        for change in (dict(core="REJECTED"), dict(reader_pid=20000)):
            evidence = simulate(TINY)
            self.records(evidence, "REJECTED")[0].update(change)
            self.assert_finds(evidence, "no-decision", "check_core")

    def test_a_result_that_came_late_where_no_deadline_was_near(self):
        evidence = simulate(TINY)
        next(r for r in self.records(evidence, "TIMEOUT") if "reader_pid" in r)["in_time"] = False
        self.assert_finds(evidence, "in-time-untrue", "check_core")

    def test_a_refused_read_that_hides_the_decision_of_its_cycle(self):
        evidence = simulate(TINY)
        next(r for r in self.records(evidence, "TIMEOUT") if "reader_pid" in r).update(
            core=None, binding=None, incarnation=None)
        self.assert_finds(evidence, "no-decision", "check_core")

    def test_a_read_in_an_open_session_without_its_steps(self):
        for outcome in ("SATISFIED", "TIMEOUT"):
            evidence = simulate(TINY)
            del next(r for r in self.records(evidence, outcome) if "reader_pid" in r)["read_trace"]
            self.assert_finds(evidence, "no-trace", "check_core")

    def test_a_result_of_another_backend_than_the_one_that_the_suite_saw(self):
        for change in (lambda r: r["write"].update(incarnation=home(r["writer_pid"] + 1)),
                       lambda r: r.update(incarnation=home(r["reader_pid"] + 1))):
            evidence = simulate(TINY)
            change(next(r for r in self.records(evidence, "TIMEOUT") if "reader_pid" in r))
            self.assert_finds(evidence, "other-backend", "check_core")

    def test_a_write_state_that_its_own_steps_contradict(self):
        evidence = simulate(TINY)
        record = self.records(evidence, "SATISFIED")[0]
        record.update(outcome="NO_TOKEN", capture="COMMIT_UNKNOWN", token=None)
        record["write"].update(core="COMMIT_UNKNOWN", state="NOT_COMMITTED", reason="CONNECTION_LOST")
        self.assert_finds(evidence, "state-differs", "check_core")

    def test_a_write_in_an_open_session_without_a_result(self):
        evidence = simulate(TINY)
        record = self.records(evidence, "TIMEOUT")[0]
        del record["write"]
        record["effects"] = []
        self.assert_finds(evidence, "no-state", "check_core")

    def test_a_write_state_that_the_writer_contradicts(self):
        evidence = simulate(TINY)
        self.records(evidence, "TIMEOUT")[0]["effects"] = []
        self.assert_finds(evidence, "state-untrue", "check_core")

    def test_a_token_of_another_commit_record(self):
        for place, position in ((1, "0/100008"), (2, "0/100010")):
            evidence = simulate(TINY)
            xid = self.records(evidence, "TIMEOUT")[0]["xid"]
            next(commit for commit in evidence["commits"] if commit[0] == str(xid))[place] = position
            self.assert_finds(evidence, "other-record", "check_core")
        evidence = simulate(TINY)
        xid = self.records(evidence, "TIMEOUT")[0]["xid"]
        evidence["commits"] = [commit for commit in evidence["commits"] if commit[0] != str(xid)]
        self.assert_finds(evidence, "no-record", "check_core")

    def test_a_token_of_another_history_than_the_declared_one(self):
        for changes in (dict(timeline=2), dict(forks=[[3, 0x100000]]), dict(system=8), dict(database=6)):
            with self.subTest(**changes):
                evidence = dict(simulate(TINY), declared=dict(whole.DECLARED, **changes))
                self.assert_finds(evidence, "other-origin", "check_core")

    def test_a_token_of_another_request_or_transaction_than_the_writer_saw(self):
        """The steps of the write changed with it, so only the record of the request and the row show it."""
        for other in (("another", None), (None, 4242)):
            evidence = simulate(TINY)
            record = self.records(evidence, "TIMEOUT")[0]
            request, xid = other[0] or record["request"], other[1] or record["xid"]
            steps = whole.write_steps(request, xid, 6, commit_record(record["index"]))
            record.update(token=steps[-1]["token"], write_trace=[
                dict(step, t=taken["t"]) for step, taken in zip(steps, record["write_trace"])])
            with self.subTest(request=other[0], xid=other[1]):
                self.assert_finds(evidence, "token-differs", "check_core")

    def test_a_row_released_by_a_node_that_had_not_replayed_its_commit(self):
        evidence = simulate(TINY)
        record = self.records(evidence, "SATISFIED")[0]
        record["read_trace"][-1]["observation"]["completed"] = text_lsn(commit_record(record["index"])[1] - 1)
        self.assert_finds(evidence, "not-covered", "check_core")

    def test_only_an_arm_without_a_gate_has_no_connection_for_a_read(self):
        """A read that lost its decision, its steps and its backend would pass for one without a session."""
        lost = dict(whole.unopened("AUTHORITY_UNKNOWN", reason="CONNECTION"), value=None)
        for name, expected in (("paused", True), ("no-gate", False)):
            for reason, found in (("CONNECTION", expected), ("DESIGNATION", True)):
                evidence = simulate(dict(TINY, name=name))
                record = next(r for r in self.records(evidence, "TIMEOUT") if "reader_pid" in r)
                record.update(lost, reason=reason)
                for key in ("reader_pid", "opened", "read_trace"):
                    del record[key]
                with self.subTest(arm=name, reason=reason):
                    codes = self.audit_of(evidence)[0]["arms"][evidence["meta"]["tag"]]["findings"]
                    self.assertEqual(found, "no-cycle" in codes, codes)

    def test_a_write_without_a_result_that_left_a_row(self):
        evidence = simulate(TINY)
        del self.records(evidence, "TIMEOUT")[0]["write"]
        self.assert_finds(evidence, "state-untrue", "check_core")

    def test_a_simulated_slow_arm_under_capacity_is_clean(self):
        evidence = simulate(SLOW_UNDER)
        summary, problems = self.audit_of(evidence)
        self.assertEqual([], problems)
        arm = summary["arms"]["r1-slow-under"]
        self.assertEqual({"SATISFIED"}, set(arm["outcomes"]))
        self.assertEqual(round((SLOW_UNDER["limit"] + SLOW_UNDER["queue_limit"]) / 0.5, 3), arm["capacity_per_s"])

    def test_a_simulated_slow_arm_over_capacity_is_clean(self):
        evidence = simulate(SLOW_OVER)
        summary, problems = self.audit_of(evidence)
        self.assertEqual([], problems)
        outcomes = summary["arms"]["r1-slow-over"]["outcomes"]
        self.assertGreater(outcomes.get("REJECTED", 0), 0, outcomes)
        self.assertGreater(outcomes.get("SATISFIED", 0), 0, outcomes)
        # Queued reads wait in the gate while the standby delays their commit, so many of them
        # wait less than the delay in WAIT itself, and none ends sooner than the delay.
        satisfied = self.records(evidence, "SATISFIED")
        self.assertTrue(any(r["queued_s"] > 0.25 for r in satisfied))
        self.assertTrue(all(r["finished"] - r["captured"] >= 0.5 for r in satisfied))

    def test_a_read_satisfied_before_the_delay_ran_out(self):
        evidence = simulate(SLOW_UNDER)
        record = self.records(evidence, "SATISFIED")[3]
        early = record["captured"] + 0.1
        record.update(finished=early, released=early)
        self.assert_finds(evidence, "stall-not-effective", "check_stall")

    def test_a_slow_arm_over_capacity_whose_waits_never_reach_the_limit(self):
        evidence = simulate(SLOW_OVER)
        for sample in evidence["samples"]["samples"]:
            if sample["node"] == "reader":
                sample["waiting"] = sample["waiting"][:SLOW_OVER["limit"] - 1]
        self.assert_finds(evidence, "server-waits-unseen", "check_server_bound")

    def test_the_gate_replay_follows_a_real_gate_through_expiry(self):
        gate = AdmissionGate(limit=1, queue_limit=2)
        start = time.monotonic()
        gate.enter(start + 5, "r1")
        expired = threading.Thread(target=gate.enter, args=(start + 0.1, "r2"))
        expired.start()
        self.assertEqual("late", gate.enter(start - 1, "r3").status)
        expired.join(2)
        gate.leave("r1")
        self.assertEqual(["admit", "enqueue", "late", "expire", "leave"], [e["event"] for e in gate.events])
        arm = audit.Arm.__new__(audit.Arm)
        arm.events, arm.limit, arm.requests, arm.findings = gate.events, 1, [], []
        arm.arm = dict(limit=1, queue_limit=2)
        arm.check_gate()
        self.assertEqual([], arm.findings)
        arm.events = gate.events[:1] + gate.events[2:]
        arm.check_gate()
        self.assertIn("gate-log", {code for code, _ in arm.findings})

    def test_a_missing_request_breaks_the_schedule(self):
        evidence = simulate(TINY)
        del evidence["records"][3]
        self.assert_finds(evidence, "schedule", "check_schedule")

    def test_a_late_start_is_an_arrival_lag(self):
        evidence = simulate(TINY)
        evidence["records"][5]["started"] += 0.3
        self.assert_finds(evidence, "arrival-lag", "check_schedule")

    def test_only_the_full_plan_with_both_controls_can_pass(self):
        self.assertEqual([arm["name"] for arm in driver.plan()], list(audit.REQUIRED_ARMS))
        # TXA-57 adds a plan of its own; each control belongs to one of the two plans.
        self.assertTrue(set(audit.CONTROL_FAILURES) <= set(audit.REQUIRED_ARMS) | set(audit.REQUIRED_DEADLINE_ARMS))

    def test_a_rejection_while_the_gate_still_had_room(self):
        evidence = simulate(TINY)
        event = next(e for e in evidence["events"] if e["event"] == "admit")
        event["event"] = "reject"
        self.assert_finds(evidence, "gate-early-reject", "check_gate")

    def test_a_newcomer_admitted_past_the_queue(self):
        evidence = simulate(TINY)
        event = next(e for e in evidence["events"] if e["event"] == "handoff")
        event["event"] = "admit"
        self.assert_finds(evidence, "gate-overtake", "check_gate")

    def test_a_paused_arm_that_never_filled_the_queue(self):
        evidence = simulate(TINY)
        evidence["events"] = [e for e in evidence["events"] if e["event"] != "reject"]
        self.assert_finds(evidence, "gate-bound-unreached", "check_gate")

    def test_the_summary_reports_the_time_from_arrival_to_answer(self):
        evidence = simulate(TINY)
        summary, _ = self.audit_of(evidence)
        arm = summary["arms"]["r1-paused"]
        spent = [r["finished"] - r["scheduled"] for r in evidence["records"]]
        self.assertAlmostEqual(max(spent), arm["arrival_to_answer_s"]["max"], places=6)

    def test_more_active_reads_than_the_limit(self):
        evidence = simulate(TINY)
        event = next(e for e in evidence["events"] if e["event"] == "admit" and e["active"] == 2)
        event["active"] = 3
        self.assert_finds(evidence, "gate-over-limit", "check_gate")

    def test_a_longer_queue_than_its_limit(self):
        evidence = simulate(TINY)
        event = next(e for e in evidence["events"] if e["event"] == "enqueue")
        event["queued"] = 3
        self.assert_finds(evidence, "gate-over-queue", "check_gate")

    def test_more_waits_on_the_standby_than_the_limit(self):
        evidence = simulate(TINY)
        sample = next(s for s in evidence["samples"]["samples"] if s["node"] == "reader" and len(s["waiting"]) == 2)
        sample["waiting"].append(99999)
        self.assert_finds(evidence, "server-waits-over-limit", "check_server_bound")

    def test_a_standby_backend_without_a_request(self):
        evidence = simulate(TINY)
        next(s for s in evidence["samples"]["samples"] if s["node"] == "reader")["pids"].append(99999)
        self.assert_finds(evidence, "reader-backend-unattributed", "check_server_bound")

    def test_no_waits_seen_during_the_pause(self):
        evidence = simulate(TINY)
        for sample in evidence["samples"]["samples"]:
            if sample["node"] == "reader":
                sample["waiting"] = []
        self.assert_finds(evidence, "server-waits-unseen", "check_server_bound")

    def test_an_answer_after_the_budget(self):
        evidence = simulate(TINY)
        record = self.records(evidence, "TIMEOUT")[0]
        record["finished"] = record["submitted"] + TINY["budget_s"] + 0.3
        self.assert_finds(evidence, "budget-overrun", "check_budget")

    def test_queue_time_not_taken_off_the_wait(self):
        evidence = simulate(TINY)
        record = next(r for r in self.records(evidence, wait_ms=True) if r["queued_s"] > 0.05)
        record["wait_ms"] = int((TINY["budget_s"] - TINY["reserve_s"]) * 1000)
        self.assert_finds(evidence, "budget-not-charged", "check_budget")

    def test_a_writer_kept_during_the_read(self):
        evidence = simulate(TINY)
        record = self.records(evidence, "SATISFIED")[0]
        record["writer_closed"] = record["finished"]
        self.assert_finds(evidence, "writer-held", "check_writer")

    def test_a_writer_backend_after_the_capture(self):
        evidence = simulate(TINY)
        record = self.records(evidence, "TIMEOUT")[0]
        record["writer_closed"] = record["finished"]
        for sample in evidence["samples"]["samples"]:
            if sample["node"] == "writer" and record["captured"] + 0.6 <= sample["t"] <= record["finished"]:
                sample["pids"].append(record["writer_pid"])
        self.assert_finds(evidence, "writer-backend-beyond-capture", "check_writer")

    def test_a_read_observed_on_another_backend(self):
        evidence = simulate(TINY)
        record = self.records(evidence, "SATISFIED")[0]
        look = next(step for step in record["read_trace"] if step["phase"] == "replay")
        look["observation"] = dict(look["observation"], backend=4242)
        self.assert_finds(evidence, "exclusive", "check_exclusive")

    def test_a_satisfied_read_released_from_another_endpoint(self):
        evidence = simulate(TINY)
        record = self.records(evidence, "SATISFIED")[0]
        release = next(p for p in record["read_trace"] if p["phase"] == "replay" and p["stage"] == "release")
        release["observation"] = dict(release["observation"], endpoint="writer")
        self.assert_finds(evidence, "false-satisfied", "check_satisfied")

    def test_a_satisfied_read_without_its_receipt(self):
        evidence = simulate(TINY)
        record = self.records(evidence, "SATISFIED")[0]
        next(p for p in record["read_trace"] if p["phase"] == "snapshot")["receipts"] = {}
        self.assert_finds(evidence, "false-satisfied", "check_satisfied")

    def test_a_satisfied_read_with_the_row_of_another_write(self):
        for caller in ("receipt", "application"):
            with self.subTest(caller=caller):
                evidence = simulate(TINY, caller=caller)
                first, second = self.records(evidence, "SATISFIED")[:2]
                first["value"] = second["value"]
                self.assert_finds(evidence, "false-satisfied", "check_satisfied")

    def test_a_satisfied_read_before_replay_covered_it(self):
        evidence = simulate(TINY)
        record = next(r for r in self.records(evidence, "SATISFIED")
                      if TINY["stall_from_s"] + 0.1 < r["captured"] < TINY["stall_to_s"] - 0.5)
        snapshot = next(p for p in record["read_trace"] if p["phase"] == "snapshot")
        snapshot["t"] = record["captured"] + 0.05
        self.assert_finds(evidence, "false-satisfied", "check_satisfied")

    def test_a_satisfied_read_with_no_replay_sample_after_its_snapshot(self):
        evidence = simulate(TINY)
        record = max(self.records(evidence, "SATISFIED"), key=lambda r: r["finished"])
        snapshot = next(p for p in record["read_trace"] if p["phase"] == "snapshot")
        evidence["samples"]["samples"] = [s for s in evidence["samples"]["samples"]
                                          if s["node"] != "reader" or s["t"] < snapshot["t"]]
        summary, _ = self.audit_of(evidence)
        findings = summary["arms"]["r1-paused"]["findings"]
        # Missing evidence is a gap in the evidence, not a false SATISFIED.
        self.assertNotIn("false-satisfied", findings)
        self.assert_finds(evidence, "replay-unsampled", "check_satisfied")

    def test_a_connection_refused_for_lack_of_slots(self):
        evidence = simulate(TINY)
        record = self.records(evidence, "TIMEOUT")[0]
        record.update(outcome="AUTHORITY_UNKNOWN", cause="FATAL: remaining connection slots are reserved for "
                                                         "roles with the SUPERUSER attribute")
        self.assert_finds(evidence, "refused-connections", "check_outcomes")

    def test_an_unexpected_outcome(self):
        evidence = simulate(TINY)
        self.records(evidence, "TIMEOUT")[0]["outcome"] = "TOPOLOGY_CHANGED"
        self.assert_finds(evidence, "outcome", "check_outcomes")

    def test_a_refused_bystander(self):
        evidence = simulate(TINY)
        evidence["samples"]["bystander"][4].update(ok=False, error="FATAL: remaining connection slots")
        self.assert_finds(evidence, "bystander", "check_bystander")

    def test_a_failed_read_after_the_resume(self):
        evidence = simulate(TINY)
        record = next(r for r in self.records(evidence, "SATISFIED") if r["submitted"] > TINY["stall_to_s"] + 2.1)
        record["outcome"] = "TIMEOUT"
        self.assert_finds(evidence, "recovery", "check_stall")

    def test_replay_that_did_not_pause(self):
        evidence = simulate(TINY)
        for sample in evidence["samples"]["samples"]:
            if sample["node"] == "reader":
                sample["pause"] = "not paused"
        self.assert_finds(evidence, "stall-not-effective", "check_stall")

    def test_a_missing_pause_mark(self):
        evidence = simulate(TINY)
        evidence["meta"]["marks"] = evidence["meta"]["marks"][1:]
        self.assert_finds(evidence, "stall-marks", "check_stall")

    def test_a_wait_that_missed_its_wakeup(self):
        evidence = simulate(TINY)
        record = self.records(evidence, "TIMEOUT")[0]
        number = 0x100000 + record["index"] * 0x100
        for sample in evidence["samples"]["samples"]:
            if sample["node"] == "reader" and sample["t"] >= record["submitted"]:
                sample["replay"] = text_lsn(max(audit.lsn(sample["replay"]), number))
        self.assert_finds(evidence, "missed-wakeup", "check_wakeups")

    def test_an_error_in_the_server_log(self):
        evidence = simulate(TINY)
        evidence["logs"]["reader"] = "2026-12-21 08:00:00.000 UTC [77] ERROR:  canceling statement due to conflict\n"
        self.assert_finds(evidence, "server-log", "check_logs")

    def test_a_changed_setting(self):
        evidence = simulate(TINY)
        evidence["meta"]["settings_after"] = dict(
            reader=[row if row[0] != "max_connections" else ["max_connections", "200", None] for row in READER_SETTINGS],
            writer=WRITER_SETTINGS)
        self.assert_finds(evidence, "settings", "check_settings")

    def test_a_read_without_a_time_that_the_checks_need(self):
        for outcome, times in (("SATISFIED", ("captured", "submitted", "opened", "released", "closed")),
                               ("REJECTED", ("captured",))):
            for name in times:
                with self.subTest(outcome=outcome, time=name):
                    evidence = simulate(TINY)
                    del self.records(evidence, outcome)[0][name]
                    self.assert_finds(evidence, "harness", "check_harness")

    def test_a_failed_capture_is_a_harness_problem(self):
        evidence = simulate(TINY)
        evidence["records"][0].update(capture="COMMIT_UNKNOWN", outcome="NO_TOKEN")
        self.assert_finds(evidence, "harness", "check_harness")


class JudgeTests(unittest.TestCase):
    def test_a_bounded_arm_fails_on_any_finding(self):
        self.assertEqual(["outcome: x"], audit.judge(dict(name="paused", role="bounded"), [("outcome", "x")]))
        self.assertEqual([], audit.judge(dict(name="paused", role="bounded"), []))

    def test_a_control_must_fail_each_of_its_checks_and_nothing_else(self):
        arm = dict(name="writer-held", role="control")
        findings = [("writer-held", "a"), ("writer-backend-beyond-capture", "b")]
        self.assertEqual([], audit.judge(arm, findings))
        self.assertEqual(["control did not fail writer-backend-beyond-capture"], audit.judge(arm, findings[:1]))
        self.assertEqual(["false-satisfied: c"], audit.judge(arm, findings + [("false-satisfied", "c")]))

    def test_the_comparison_without_limits_expects_the_waits_to_grow(self):
        self.assertEqual({"gate-over-limit", "server-waits-over-limit", "server-backends-over-limit"},
                         audit.CONTROL_FAILURES["unbounded"])

    def test_the_comparison_needs_the_same_arrivals_as_the_paused_arm(self):
        metas = [dict(tag="r1-paused", repetition=1, arm=dict(name="paused"), schedule_sha="a"),
                 dict(tag="r1-unbounded", repetition=1, arm=dict(name="unbounded"), schedule_sha="a"),
                 dict(tag="r2-paused", repetition=2, arm=dict(name="paused"), schedule_sha="b"),
                 dict(tag="r2-unbounded", repetition=2, arm=dict(name="unbounded"), schedule_sha="c")]
        self.assertEqual(["r2-unbounded arrivals differ from r2-paused"], audit.paired_arrivals(metas))
        self.assertEqual([], audit.paired_arrivals(metas[:2]))

    def test_the_comparison_may_differ_only_in_the_limits(self):
        paused = dict(name="paused", role="bounded", limit=8, queue_limit=16, budget_s=5.0)
        metas = [dict(tag="r1-paused", repetition=1, arm=paused, schedule_sha="a"),
                 dict(tag="r1-unbounded", repetition=1, schedule_sha="a",
                      arm=dict(paused, name="unbounded", role="control", limit=None, queue_limit=0, budget_s=30.0))]
        self.assertEqual(["r1-unbounded differs from r1-paused in more than the limits"],
                         audit.paired_arrivals(metas))
        metas[1]["arm"]["budget_s"] = 5.0
        self.assertEqual([], audit.paired_arrivals(metas))

    def test_the_comparison_needs_its_paused_arm(self):
        metas = [dict(tag="r1-unbounded", repetition=1, arm=dict(name="unbounded"), schedule_sha="a")]
        self.assertEqual(["r1-unbounded has no paused arm to compare with"], audit.paired_arrivals(metas))

    def test_the_comparison_reports_both_arms_side_by_side(self):
        arms = {"r1-paused": dict(server_max_waits=8, outcomes=dict(SATISFIED=3)),
                "r1-unbounded": dict(server_max_waits=40, outcomes=dict(SATISFIED=5))}
        pairs = audit.comparison(arms)
        self.assertEqual(8, pairs["r1"]["paused"]["server_max_waits"])
        self.assertEqual(40, pairs["r1"]["unbounded"]["server_max_waits"])

    def test_the_no_gate_control_expects_the_exhaustion_of_the_standby(self):
        self.assertEqual({"gate-over-limit", "server-waits-over-limit", "server-backends-over-limit",
                          "refused-connections", "bystander", "server-log"}, audit.CONTROL_FAILURES["no-gate"])

    def test_the_audit_regenerates_the_drivers_schedule(self):
        self.assertEqual(driver.poisson_schedule(16, 40, 31003), audit.poisson_schedule(16, 40, 31003))


if __name__ == "__main__":
    unittest.main()
