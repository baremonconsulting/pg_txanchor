"""TXA-57, case O2-D: the overload of TXA-27 O2 with the limits on waiting reads in the
reference client and one deadline per request that covers capture, the client's queue
and the read.  These tests need no server: they check the plan, the gate wrapper that
names the client's tickets, the request runner against stand-in sessions and the
audit's deadline checks against simulated evidence."""

import copy
import itertools
import json
import pathlib
import sys
import tempfile
import threading
import time
import types
import unittest
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
import test_txa27_overload as o2  # noqa: E402  (loaders, simulator and the TXA-27 arms)
import whole_results as whole  # noqa: E402

driver, audit, AdmissionGate, Ticket = o2.driver, o2.audit, o2.AdmissionGate, o2.gates.Ticket

D_PAUSED = dict(o2.TINY, name="deadline-paused", admission="client")
D_SLOW_OVER = dict(o2.SLOW_OVER, name="deadline-slow-over", admission="client")
D_UNBOUNDED = dict(D_PAUSED, name="deadline-unbounded", role="control", limit=None, queue_limit=0)
SIMULATED_GAP_S = 0.012   # submitted - started in the TXA-27 simulation


def simulate_deadline(arm, repetition=1):
    """Evidence of a deadline arm: the TXA-27 simulation with the budget counted from the
    start of the request, the queue left when only the reserve is left, and each WAIT
    asking for the time left before the reserve."""
    evidence = o2.simulate(dict(arm, budget_s=arm["budget_s"] - SIMULATED_GAP_S), repetition)
    evidence["meta"]["arm"] = arm
    for record in evidence["records"]:
        record["deadline_at"] = round(record["started"] + arm["budget_s"], 6)
        if "reader_pid" not in record:
            # The client itself refused the read before it opened a session.
            record.update(whole.unopened("REJECTED" if record["outcome"] == "REJECTED" else "TIMEOUT",
                                         reason="DEADLINE" if record["gate"] == "admitted" else "READ_QUEUE"))
        if "wait_ms" in record:
            record["wait_ms"] = driver.MAX_WAIT_MS
            for phase in record["read_trace"]:
                if phase["phase"] == "wait_started":
                    phase["timeout_ms"] = int((record["deadline_at"] - arm["reserve_s"] - phase["t"]) * 1000)
    return evidence


STANDBY_CLOCK = datetime(2026, 12, 21, tzinfo=timezone.utc)


def with_server_clock(evidence):
    """The standby's clock on the samples and on the snapshots, as the laboratory records it."""
    for sample in evidence["samples"]["samples"]:
        sample["server"] = (STANDBY_CLOCK + timedelta(seconds=sample["t"])).isoformat()
    for record in evidence["records"]:
        for entry in record.get("read_trace") or []:
            if entry["phase"] == "snapshot":
                entry["stamp"] = (STANDBY_CLOCK + timedelta(seconds=entry["t"])).isoformat()
    return evidence


def sample_around_a_snapshot(evidence):
    """A SATISFIED read whose COMMIT replay covered between the reader samples just before and
    just after its snapshot: the snapshot and those two samples."""
    reader = [s for s in evidence["samples"]["samples"] if s["node"] == "reader"]
    commits = {int(xid): end for xid, _, end in evidence["commits"]}
    for record in evidence["records"]:
        if record["outcome"] != "SATISFIED":
            continue
        snapshot = next(p for p in record["read_trace"] if p["phase"] == "snapshot")
        before = [s for s in reader if s["t"] < snapshot["t"]]
        after = next((s for s in reader if s["t"] >= snapshot["t"]), None)
        end = int(commits[record["xid"]].replace("/", ""), 16)
        if before and after and int(before[-1]["replay"].replace("/", ""), 16) < end:
            return snapshot, before[-1], after
    raise AssertionError("no read whose COMMIT replayed between two samples")


def without_gate(evidence):
    """A client without limits has no gate: no events, and no admission in the records."""
    evidence["events"] = []
    for record in evidence["records"]:
        for key in ("gate", "queued_s", "decided"):
            record.pop(key, None)
    return evidence


def write_plan(root, evidences):
    """Evidence of several arms of one repetition in one directory, as the laboratory writes it."""
    root = pathlib.Path(root)
    metas = [dict(e["meta"], logs_after=dict(writer=0, reader=0)) for e in evidences]

    def lines(rows):
        return "".join(json.dumps(row) + "\n" for row in rows)

    (root / "o2-plan.json").write_text(json.dumps(dict(repeat=1, plan=[meta["arm"] for meta in metas],
                                                       caller="receipt")))
    (root / "authority.jsonl").write_text(json.dumps(whole.DECLARED) + "\n")
    (root / "o2-arms.jsonl").write_text(lines(metas))
    (root / "o2-gate.jsonl").write_text(lines(dict(tag=m["tag"], events=e["events"]) for m, e in zip(metas, evidences)))
    (root / "o2-samples.jsonl").write_text(lines(e["samples"] for e in evidences))
    (root / "o2-commits.jsonl").write_text(lines(dict(tag=m["tag"], commits=e["commits"])
                                                 for m, e in zip(metas, evidences)))
    (root / "o2-requests.jsonl").write_text(lines(dict(r, tag=m["tag"]) for m, e in zip(metas, evidences)
                                                  for r in e["records"]))
    for node in ("writer", "reader"):
        (root / f"{node}.log").write_text("")


class PlanTests(unittest.TestCase):
    def test_the_deadline_arms_repeat_the_arrivals_stall_and_budget_of_txa27(self):
        txa27 = {arm["name"]: arm for arm in driver.plan()}
        arms = {arm["name"]: arm for arm in driver.plan_deadline()}
        self.assertEqual(sorted(arms), ["deadline-paused", "deadline-slow-over", "deadline-unbounded"])
        for name, base in (("deadline-paused", "paused"), ("deadline-slow-over", "slow-over")):
            kept = {key: value for key, value in arms[name].items() if key not in ("name", "admission")}
            self.assertEqual(kept, {key: value for key, value in txa27[base].items() if key != "name"})
        self.assertTrue(all(arm["admission"] == "client" for arm in arms.values()))

    def test_the_deadline_comparison_differs_from_its_paused_arm_only_in_its_limits(self):
        arms = {arm["name"]: arm for arm in driver.plan_deadline()}
        unbounded, paused = arms["deadline-unbounded"], arms["deadline-paused"]
        self.assertEqual((unbounded["role"], unbounded["limit"], unbounded["queue_limit"]), ("control", None, 0))
        self.assertEqual({k: v for k, v in unbounded.items() if k not in audit.PAIR_MAY_DIFFER},
                         {k: v for k, v in paused.items() if k not in audit.PAIR_MAY_DIFFER})

    def test_the_txa27_plan_is_unchanged(self):
        self.assertEqual([arm["name"] for arm in driver.plan()],
                         ["paused", "slow-under", "slow-over", "no-gate", "writer-held", "unbounded"])
        self.assertTrue(all("admission" not in arm for arm in driver.plan()))


class NamedGateTests(unittest.TestCase):
    def test_tickets_are_logged_under_the_request_names(self):
        gate = driver.NamedGate(AdmissionGate(limit=1, queue_limit=0))
        first, second = (Ticket(number, time.monotonic() + 5) for number in (1, 2))
        gate.current.request = "o2-a"
        self.assertEqual("admitted", gate.admit(first).status)
        gate.current.request = "o2-b"
        self.assertEqual("rejected", gate.admit(second).status)
        first.gone = True
        gate.settle()
        self.assertEqual([(e["event"], e["request"]) for e in gate.events],
                         [("admit", "o2-a"), ("reject", "o2-b"), ("leave", "o2-a")])
        self.assertEqual({name: a.status for name, a in gate.admissions.items()},
                         {"o2-a": "admitted", "o2-b": "rejected"})


class FakeSession:
    def __init__(self, client, writer):
        self.client, self.writer = client, writer
        self._identity = (1, 2, client.next_pid(), "start", not writer)
        self.trace = []

    def capture(self, request, operation):
        self.trace.append(dict(phase="before_commit", request=request, xid=700))
        return types.SimpleNamespace(outcome="EXACT", token=f"TXA2:{request}", lineage="b2", expired=False,
                                     envelope=o2.envelope("EXACT", self._identity[2], "COMMITTED"))

    def protected_read(self, request, token, *, lineage, wait_ms=None):
        self.client.reads.append((request, wait_ms))
        return types.SimpleNamespace(outcome="SATISFIED", receipt=(request, "op", 700),
                                     envelope=o2.envelope("SATISFIED", self._identity[2]))


class FakeClient:
    """The client's open() with its gate: a reader takes a slot until the deadline less the reserve."""

    def __init__(self, gate=None, reserve_s=0.5):
        self.admission = gate
        self.reserve_s = reserve_s
        self.opens, self.reads = [], []
        self._pids, self._tickets = itertools.count(100), itertools.count(1)

    def next_pid(self):
        return next(self._pids)

    @contextmanager
    def open(self, label=None, *, writer=False, deadline=None):
        self.opens.append(("writer" if writer else label, deadline))
        if writer or self.admission is None:
            yield FakeSession(self, writer)
            return
        ticket = Ticket(next(self._tickets), deadline.at - self.reserve_s)
        try:
            admission = self.admission.admit(ticket)
            if admission.status != "admitted":
                raise driver.Refusal("REJECTED" if admission.status == "rejected" else "TIMEOUT")
            yield FakeSession(self, writer)
        finally:
            ticket.gone = True
            self.admission.settle()


def deadline_runner(client, gate, **options):
    settings = dict(reader="reader", budget_s=2.0, reserve_s=0.5, hold_writer=False, t0=time.monotonic())
    settings.update(options)
    return driver.DeadlineRunner(o2.receipt_caller(client), gate, **settings)


class DeadlineRunnerTests(unittest.TestCase):
    def test_one_deadline_from_the_start_covers_capture_and_read(self):
        client = FakeClient()
        record = deadline_runner(client, None).run(1, "o2-r1-x-1", 0.0)
        self.assertEqual("SATISFIED", record["outcome"])
        (writer, first), (reader, second) = client.opens
        self.assertEqual(("writer", "reader"), (writer, reader))
        self.assertIs(first, second)
        self.assertAlmostEqual(record["deadline_at"], record["started"] + 2.0, delta=0.005)

    def test_the_read_asks_for_the_longest_wait_and_the_client_charges_the_deadline(self):
        client = FakeClient()
        deadline_runner(client, None).run(1, "o2-r1-x-1", 0.0)
        self.assertEqual([("o2-r1-x-1", driver.MAX_WAIT_MS)], client.reads)

    def test_a_full_client_queue_is_rejected_without_a_reader(self):
        gate = driver.NamedGate(AdmissionGate(limit=1, queue_limit=0))
        client = FakeClient(gate)
        gate.gate.enter(time.monotonic() + 5, "holder")
        record = deadline_runner(client, gate).run(1, "o2-r1-x-1", 0.0)
        self.assertEqual(("REJECTED", "rejected"), (record["outcome"], record["gate"]))
        self.assertNotIn("reader_pid", record)
        self.assertEqual([], client.reads)

    def test_a_queued_read_runs_out_of_time_as_timeout(self):
        gate = driver.NamedGate(AdmissionGate(limit=1, queue_limit=1))
        client = FakeClient(gate, reserve_s=0.5)
        gate.gate.enter(time.monotonic() + 5, "holder")
        start = time.monotonic()
        record = deadline_runner(client, gate, budget_s=0.7).run(1, "o2-r1-x-1", 0.0)
        self.assertEqual(("TIMEOUT", "expired"), (record["outcome"], record["gate"]))
        self.assertLess(time.monotonic() - start, 0.6)
        self.assertGreater(record["queued_s"], 0.1)

    def test_a_read_that_has_only_its_reserve_left_gets_no_free_slot(self):
        """The capture took the time that a read could wait."""
        gate = driver.NamedGate(AdmissionGate(limit=1, queue_limit=1))
        client = FakeClient(gate, reserve_s=0.5)
        record = deadline_runner(client, gate, budget_s=0.4).run(1, "o2-r1-x-1", 0.0)
        self.assertEqual(("TIMEOUT", "late", 0.0), (record["outcome"], record["gate"], record["queued_s"]))
        self.assertNotIn("reader_pid", record)
        self.assertEqual(([], (0, 0)), (client.reads, gate.state()))

    def test_an_admitted_read_records_its_queue_time(self):
        gate = driver.NamedGate(AdmissionGate(limit=1, queue_limit=1))
        client = FakeClient(gate)
        gate.gate.enter(time.monotonic() + 5, "holder")
        threading.Timer(0.1, gate.gate.leave, args=("holder",)).start()
        record = deadline_runner(client, gate).run(1, "o2-r1-x-1", 0.0)
        self.assertEqual(("SATISFIED", "admitted"), (record["outcome"], record["gate"]))
        self.assertGreater(record["queued_s"], 0.05)


class DeadlineAuditTests(unittest.TestCase):
    """The audit's checks of a deadline arm; the TXA-27 helpers come from AuditTests."""

    audit_of = o2.AuditTests.audit_of
    assert_finds = o2.AuditTests.assert_finds

    def findings(self, evidence):
        summary, _ = self.audit_of(evidence)
        return summary["arms"][evidence["meta"]["tag"]]["findings"]

    def test_the_simulated_deadline_arms_are_clean(self):
        for arm in (D_PAUSED, D_SLOW_OVER):
            with self.subTest(arm=arm["name"]):
                self.assertEqual([], self.findings(simulate_deadline(arm)))

    def test_an_answer_after_the_deadline_and_its_grace(self):
        evidence = simulate_deadline(D_PAUSED)
        record = next(r for r in evidence["records"] if r["outcome"] == "TIMEOUT" and "wait_ms" in r)
        record["finished"] = record["deadline_at"] + audit.HARD_GRACE_S + 0.5
        self.assert_finds(evidence, "budget-overrun", "check_budget")

    def test_an_answer_within_the_grace_is_no_overrun(self):
        evidence = simulate_deadline(D_PAUSED)
        record = next(r for r in evidence["records"] if r["outcome"] == "TIMEOUT" and "wait_ms" in r)
        record.update(finished=record["deadline_at"] + audit.HARD_GRACE_S - 0.1, core="CANCELLED", in_time=False)
        found = self.findings(evidence)
        self.assertEqual((False, False), ("budget-overrun" in found, "in-time-untrue" in found))

    def test_a_result_that_misstates_its_deadline(self):
        for change in (lambda r: r.update(finished=r["deadline_at"] + 0.5),
                       lambda r: r.update(in_time=False),
                       lambda r: r["write"].update(in_time=False)):
            evidence = simulate_deadline(D_PAUSED)
            change(next(r for r in evidence["records"] if r["outcome"] == "TIMEOUT" and "reader_pid" in r))
            self.assert_finds(evidence, "in-time-untrue", "check_core")

    def test_only_the_queue_and_the_deadline_turn_a_read_away_before_its_cycle(self):
        for gate, outcome, reason, found in (
                ("rejected", "REJECTED", "READ_QUEUE", False), ("rejected", "REJECTED", "CONNECTION_LIMIT", True),
                ("rejected", "REJECTED", None, True), ("rejected", "TIMEOUT", "DEADLINE", True),
                ("rejected", "TIMEOUT", "READ_QUEUE", True),
                ("expired", "TIMEOUT", "READ_QUEUE", False), ("expired", "TIMEOUT", "CONNECTION", True),
                ("expired", "REJECTED", "READ_QUEUE", True), ("expired", "TIMEOUT", "RESERVE", True),
                ("late", "TIMEOUT", "RESERVE", False), ("late", "TIMEOUT", "DEADLINE", False),
                ("late", "TIMEOUT", "READ_QUEUE", True), ("late", "REJECTED", "READ_QUEUE", True),
                ("admitted", "TIMEOUT", "RESERVE", True),
                ("admitted", "TIMEOUT", "CONNECTION", False), ("admitted", "TIMEOUT", "DEADLINE", False),
                ("admitted", "TIMEOUT", "WAIT", True), ("admitted", "TIMEOUT", "READ_QUEUE", True),
                ("admitted", "REJECTED", "READ_QUEUE", True), (None, "REJECTED", "READ_QUEUE", True)):
            evidence = simulate_deadline(D_PAUSED)
            record = next(r for r in evidence["records"] if r["outcome"] == "REJECTED")
            record.update(gate=gate, outcome=outcome, reason=reason, finished=record["deadline_at"])
            with self.subTest(gate=gate, outcome=outcome, reason=reason):
                if found:
                    self.assert_finds(evidence, "no-cycle", "check_core")
                else:
                    self.assertNotIn("no-cycle", self.findings(evidence))

    def test_a_read_that_had_a_session_was_not_turned_away_before_its_cycle(self):
        """Without its decision, its steps and its backend, such a read looks like one that never had any."""
        for outcome, reason, found in (("REJECTED", "READ_QUEUE", "no-cycle"), ("TIMEOUT", "READ_QUEUE", "no-cycle"),
                                       ("TIMEOUT", "CONNECTION", "no-cycle"), ("TIMEOUT", "DEADLINE", "early-timeout")):
            evidence = simulate_deadline(D_PAUSED)
            record = next(r for r in evidence["records"] if r["outcome"] == "SATISFIED")
            record.update(whole.unopened(outcome, reason=reason), value=None, read_trace=[])
            with self.subTest(outcome=outcome, reason=reason):
                self.assert_finds(evidence, found, "check_core")

    def test_a_deadline_can_pass_between_the_opening_of_a_session_and_its_cycle(self):
        evidence = simulate_deadline(D_PAUSED)
        record = next(r for r in evidence["records"] if r["outcome"] == "TIMEOUT" and "reader_pid" in r)
        record.update(whole.unopened("TIMEOUT", reason="DEADLINE"), value=None, read_trace=[],
                      finished=record["deadline_at"])
        self.assertFalse({"no-cycle", "early-timeout"} & set(self.findings(evidence)))

    def test_a_wait_that_ignored_the_deadline(self):
        evidence = simulate_deadline(D_PAUSED)
        record = next(r for r in evidence["records"] if any(p["phase"] == "wait_started" for p in r.get("read_trace", [])))
        next(p for p in record["read_trace"] if p["phase"] == "wait_started")["timeout_ms"] += 100
        self.assert_finds(evidence, "budget-not-charged", "check_budget")

    def test_a_satisfied_read_released_after_its_deadline(self):
        evidence = simulate_deadline(D_PAUSED)
        record = next(r for r in evidence["records"] if r["outcome"] == "SATISFIED")
        record["released"] = record["deadline_at"] + 0.01
        self.assert_finds(evidence, "satisfied-after-deadline", "check_budget")

    def test_a_deadline_that_started_after_the_request(self):
        # A driver that starts the deadline late, at the gate as TXA-27 did, charges the WAIT
        # consistently with it: only the start of the request shows the difference.
        evidence = simulate_deadline(D_PAUSED)
        record = next(r for r in evidence["records"]
                      if any(p["phase"] == "wait_started" for p in r.get("read_trace", [])))
        record["deadline_at"] += 1.0
        for entry in record["read_trace"]:
            if entry["phase"] == "wait_started":
                entry["timeout_ms"] += 1000
        self.assert_finds(evidence, "deadline-start", "check_budget")

    def test_a_rejection_that_came_after_a_wait(self):
        for evidence in (simulate_deadline(D_PAUSED), o2.simulate(o2.TINY)):
            with self.subTest(arm=evidence["meta"]["arm"]["name"]):
                record = next(r for r in evidence["records"] if r["outcome"] == "REJECTED")
                record["finished"] = record["submitted"] + 0.6
                self.assert_finds(evidence, "gate-late-reject", "check_gate")

    def test_a_rejection_while_a_read_without_time_kept_its_place(self):
        """A read whose time has ended takes no place in the queue from one that still has time."""
        for simulated in (simulate_deadline(D_PAUSED), o2.simulate(o2.TINY)):
            arm, waiting, rejected = simulated["meta"]["arm"], [], {}
            for event in simulated["events"]:
                if event["event"] == "enqueue":
                    waiting.append(event["request"])
                elif event["event"] in ("handoff", "expire"):
                    waiting.remove(event["request"])
                elif event["event"] == "reject":
                    # The last rejection that each waiting read saw.
                    rejected.update(dict.fromkeys(waiting, event["t"]))
            self.assertGreater(len(rejected), 2)
            for request, t in list(rejected.items())[:3]:
                for left, found in ((-1e-5, True), (0.0, False)):
                    evidence = copy.deepcopy(simulated)
                    record = next(r for r in evidence["records"] if r["request"] == request)
                    if "admission" in arm:
                        record["deadline_at"] = t + arm["reserve_s"] + left
                    else:
                        record["submitted"] = t + arm["reserve_s"] - arm["budget_s"] + left
                    with self.subTest(arm=arm["name"], request=request, left=left):
                        if found:
                            self.assert_finds(evidence, "gate-early-reject", "check_gate")
                        else:
                            self.assertNotIn("gate-early-reject", self.findings(evidence))

    def test_what_the_gate_did_with_a_read_after_or_before_the_end_of_its_time(self):
        """For the gate of the suite and for the one of the client."""
        # Little more than what lies between the two readings of the clock that give the client this time.
        slack = 0.05
        for simulated in (simulate_deadline(D_PAUSED), o2.simulate(o2.TINY)):
            arm = simulated["meta"]["arm"]
            for kind, code, left, found in (
                    ("admit", "gate-expired-admission", -1e-5, True), ("admit", "gate-expired-admission", 1e-5, False),
                    ("handoff", "gate-expired-admission", -1e-5, True),
                    ("handoff", "gate-expired-admission", 1e-5, False),
                    ("enqueue", "gate-expired-admission", -1e-5, True),
                    ("late", "gate-early-expiry", slack + 1e-5, True), ("late", "gate-early-expiry", slack, False),
                    ("late", "gate-expired-admission", -1e-5, False)):
                evidence = copy.deepcopy(simulated)
                event = next(event for event in evidence["events"]
                             if event["event"] == ("reject" if kind == "late" else kind))
                event["event"] = kind
                record = next(r for r in evidence["records"] if r["request"] == event["request"])
                if "admission" in arm:
                    record["deadline_at"] = event["t"] + left + arm["reserve_s"]
                else:
                    record["submitted"] = event["t"] + left + arm["reserve_s"] - arm["budget_s"]
                with self.subTest(arm=arm["name"], kind=kind, left=left):
                    if found:
                        self.assert_finds(evidence, code, "check_gate")
                    else:
                        self.assertNotIn(code, self.findings(evidence))

    def test_a_sample_stamped_after_the_snapshot_but_taken_before_it(self):
        # The sampler stamps its local time when the query returns.  On a busy host that can
        # come after a snapshot that the standby took later, while replay was short of the
        # COMMIT; the standby's own clock orders the two.
        evidence = with_server_clock(simulate_deadline(D_SLOW_OVER))
        snapshot, before, after = sample_around_a_snapshot(evidence)
        taken = datetime.fromisoformat(snapshot["stamp"]) - timedelta(milliseconds=3)
        after.update(server=taken.isoformat(), replay=before["replay"])
        self.assertNotIn("false-satisfied", self.findings(evidence))

    def test_a_sample_taken_after_the_snapshot_short_of_the_commit(self):
        evidence = with_server_clock(simulate_deadline(D_SLOW_OVER))
        snapshot, before, after = sample_around_a_snapshot(evidence)
        after["replay"] = before["replay"]
        self.assert_finds(evidence, "false-satisfied", "check_satisfied")

    def test_a_deadline_arm_that_never_filled_the_queue(self):
        evidence = simulate_deadline(D_PAUSED)
        evidence["events"] = [e for e in evidence["events"] if e["event"] != "reject"]
        self.assert_finds(evidence, "gate-bound-unreached", "check_gate")

    def test_the_deadline_comparison_expects_the_waits_and_backends_to_grow(self):
        self.assertEqual(audit.CONTROL_FAILURES["deadline-unbounded"],
                         {"server-waits-over-limit", "server-backends-over-limit"})
        found = [("server-waits-over-limit", ""), ("server-backends-over-limit", "")]
        self.assertEqual([], audit.judge(D_UNBOUNDED, found))
        self.assertEqual(["control did not fail server-backends-over-limit"], audit.judge(D_UNBOUNDED, found[:1]))

    def test_the_deadline_comparison_pairs_with_the_deadline_paused_arm(self):
        meta = dict(tag="r1-deadline-unbounded", repetition=1, arm=D_UNBOUNDED, schedule_sha="s", arrivals=3)
        partner = dict(tag="r1-deadline-paused", repetition=1, arm=D_PAUSED, schedule_sha="s", arrivals=3)
        self.assertEqual([], audit.paired_arrivals([partner, meta]))
        self.assertTrue(audit.paired_arrivals([meta])[0].endswith("has no paused arm to compare with"))

    def test_the_full_deadline_plan_can_pass(self):
        evidences = [simulate_deadline(D_PAUSED), simulate_deadline(D_SLOW_OVER),
                     without_gate(simulate_deadline(D_UNBOUNDED))]
        with tempfile.TemporaryDirectory() as root:
            write_plan(root, evidences)
            summary, problems = audit.audit(root)
        self.assertEqual([], problems)
        self.assertEqual("PASS", summary["result"])
        self.assertEqual(["server-backends-over-limit", "server-waits-over-limit"],
                         summary["arms"]["r1-deadline-unbounded"]["findings"])

    def test_either_full_plan_is_complete(self):
        self.assertTrue(audit.complete({arm["name"] for arm in driver.plan()}))
        self.assertTrue(audit.complete({arm["name"] for arm in driver.plan_deadline()}))
        self.assertFalse(audit.complete({"deadline-paused", "deadline-slow-over"}))
        self.assertFalse(audit.complete({"paused", "deadline-unbounded"}))


if __name__ == "__main__":
    unittest.main()
