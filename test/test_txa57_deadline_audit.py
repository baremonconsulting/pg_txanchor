"""TXA-57: the independent audit of the deadline cases O1-D (stopped synchronous standby)
and O3-D (WAIT timeout).  These tests need no server: they build the evidence that a
clean run records, check that the audit passes it, and change it so that each check
must fail."""

import json
import pathlib
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))

import whole_results as whole  # noqa: E402
from whole_results import envelope, home, token, unopened  # noqa: E402

sys.path.insert(0, str(ROOT / "lab"))
try:
    import audit_deadline as audit_module
finally:
    sys.path.remove(str(ROOT / "lab"))
PLAN = audit_module.PLAN
GRACE = audit_module.HARD_GRACE_S


STATES = {"EXACT": "COMMITTED", "COMMIT_UNKNOWN": "UNKNOWN", "TIMEOUT": "NOT_COMMITTED"}


def own_row(caller, request, xid):
    """What the writer holds for the request's own write, and the read's snapshot of it."""
    if caller == "application":
        return [[7, 1007]], dict(phase="application_snapshot", key=7, rows=[[7, 1007]])
    receipt = [request, f"op-{request}", xid]
    return receipt, dict(phase="snapshot", receipts={request: receipt})


def result(outcome, core=None, **changes):
    """What the driver keeps of a read's result."""
    whole = unopened(outcome) if core is None else envelope(outcome, changes["pid"], core=core)
    return dict(whole, value=None, **changes)


def satisfied_read(caller, request, xid, record, started, deadline_at):
    """A read released from the standby with the row of its own write."""
    row, snapshot = own_row(caller, request, xid)
    reached = dict(completed=dict(tli=1, end=record[1]))
    trace = [*whole.waited(6100), *whole.looked(6100, "after_wait", **reached),
             *whole.released(6100, snapshot, "COVERED", whole.seen(6100, **reached), **reached)]
    return dict(result("SATISFIED", "SATISFIED", started=started, finished=started + 0.008, pid=6100,
                       deadline_at=deadline_at, trace=whole.timed(trace, *(
                           started + 0.0005 * step for step in range(len(trace))))), value=row)


def clean_run(case, rep=1, caller="receipt"):
    """The record of one case of a run in which everything went to plan."""
    plan = PLAN[case]
    budget = plan["budget_s"]
    request = f"o1d-{case[0]}-{rep}"
    xid, pid = 700 + rep, 5000 + rep
    record = 0x3000000 + rep * 0x100, 0x3000080 + rep * 0x100
    commit = dict(zip(("start_lsn", "end_lsn"), map(whole.lsn, record)))
    effects = [dict(value=own_row(caller, request, xid)[0], xid=str(xid))]
    capture = envelope(
        plan["capture"], pid, core="WRITE_FAILED" if case == "b-write-blocked" else plan["capture"],
        in_time=not plan["expired"], reason=None if plan["capture"] == "EXACT" else "57014",
        state=STATES[plan["capture"]], expired=plan["expired"], token=token(request, xid, record), xid=xid, pid=pid,
        started=0.001)

    def took(*times):
        capture["trace"] = whole.timed(whole.write_steps(request, xid, len(times), record), *times)
    run = dict(case=case, rep=rep, request=request, budget_s=budget, reserve_s=plan["reserve_s"],
               wait_ms=plan["wait_ms"], deadline_at=budget, condition={}, read=None, control=None, relay=[],
               server=dict(waits=[], commit=commit, effects=effects, backends_after=0), capture=capture)
    if case[0] in "efg":
        took(0.01, 0.02, 0.025, 0.027, 0.028, 0.029)
        capture["finished"] = 0.03
    if case == "a-commit-cancelled":
        run["condition"] = dict(sync_walsenders=0)
        run["server"]["waits"] = [dict(t=0.06, pid=pid, wait_event_type="IPC", wait_event="SyncRep")]
        capture.update(finished=budget + 0.012, warnings=["01000"])
        took(0.01, 0.02, 0.05, budget + 0.006, budget + 0.007, budget + 0.011)
        # Refused before a session exists, so before the cycle.
        run["read"] = result("TIMEOUT", started=budget + 0.013, finished=budget + 0.014, pid=None,
                             deadline_at=budget, trace=[])
        run["control"] = satisfied_read(caller, request, xid, record, budget + 2.0, budget + 12.0)
    elif case == "b-write-blocked":
        run["condition"] = dict(lock="SHARE")
        run["server"].update(waits=[dict(t=0.06, pid=pid, wait_event_type="Lock", wait_event="relation")],
                             commit=None, effects=[])
        capture.update(xid=None, token=None, finished=budget + 0.02)
        took(0.01, 0.02)
    elif case == "c-connection-lost":
        run["condition"] = dict(sync_walsenders=0)
        run["server"]["waits"] = [dict(t=0.1, pid=pid, wait_event_type="IPC", wait_event="SyncRep")]
        run["relay"] = [dict(t=0.3, mode="cut"), dict(t=0.5, mode="pass")]
        capture.update(token=None, finished=0.31)
        took(0.01, 0.02, 0.05)
    elif case == "d-network-held":
        run["relay"] = [dict(t=0.049, mode="hold"), dict(t=budget + 1.2, mode="pass")]
        capture.update(token=None, finished=budget + GRACE + 0.004)
        took(0.01, 0.02, 0.05)
    elif case == "g-read-blocked":
        run["condition"] = dict(standby_lock=True)
        timeout_ms = int((budget - plan["reserve_s"] - 0.21) * 1000)
        steps = [*whole.waited(6300), dict(phase="read_error", sqlstate="57014")]
        trace = whole.timed(steps, 0.205, 0.206, 0.207, 0.208, 0.21, 0.212, budget + 0.07)
        trace[4]["timeout_ms"] = timeout_ms
        run["read"] = result("TIMEOUT", "CANCELLED", in_time=False, started=0.2, finished=budget + 0.071, pid=6300,
                             deadline_at=budget, trace=trace)
    else:
        run["condition"] = dict(pause_state="paused")
        waited = 0.04
        timeout_ms = int((budget - plan["reserve_s"] - waited) * 1000)
        ended = waited + timeout_ms / 1000 + 0.002
        trace = whole.timed(whole.waited(6200, "timeout"), 0.035, 0.036, 0.037, 0.038, waited, ended)
        trace[4]["timeout_ms"] = timeout_ms
        run["read"] = result("TIMEOUT", "TIMEOUT", started=0.031, finished=ended + 0.003, pid=6200,
                             deadline_at=budget, trace=trace)
    return run


def log_line(pid, level, message):
    return f"2026-12-25 12:00:00.000 UTC [{pid}] [txa4-direct] {level}:  {message}\n"


def evidence(repeat=1, cases=None, caller="receipt"):
    """Plan, runs, TXA-28 records and server logs of a clean run."""
    cases = list(cases or PLAN)
    runs, records, writer = [], [], ""
    for rep in range(1, repeat + 1):
        for case in cases:
            run = clean_run(case, rep, caller)
            start = len(writer.encode())
            writer += log_line(1, "LOG", "statement: SELECT 1")
            if case == "a-commit-cancelled":
                writer += log_line(run["capture"]["pid"], "WARNING", audit_module.CANCEL_WARNING)
            run["logs"] = dict(writer=[start, len(writer.encode())], reader=[0, 0], sync=[0, 0])
            if case in ("e-wait-timeout", "f-closely-spaced"):
                records.append(dict(request=run["request"], side="read", phase="wait", outcome="TIMEOUT",
                                    phase_result="timeout", notes=["replay-paused"]))
            runs.append(run)
    plan = dict(cases=cases, repeat=repeat, caller=caller, plan={case: PLAN[case] for case in cases},
                hard_grace_s=GRACE)
    return dict(plan=plan, runs=runs, records=records, logs=dict(writer=writer, reader="", sync=""))


def write(root, ev):
    (root / "plan.json").write_text(json.dumps(ev["plan"]))
    (root / "authority.jsonl").write_text(json.dumps(dict(whole.DECLARED, **ev.get("declared", {}))) + "\n")
    (root / "deadline-runs.jsonl").write_text("".join(json.dumps(run) + "\n" for run in ev["runs"]))
    (root / "records.jsonl").write_text("".join(json.dumps(rec) + "\n" for rec in ev["records"]))
    for node, text in ev["logs"].items():
        (root / f"{node}.log").write_text(text)


def run_audit(ev):
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        write(root, ev)
        return audit_module.audit(root)


def find(ev, case, rep=1):
    return next(run for run in ev["runs"] if run["case"] == case and run["rep"] == rep)


class PlanTests(unittest.TestCase):
    def test_the_plan_covers_the_stopped_standby_and_the_wait_timeout(self):
        families = {case: plan["family"] for case, plan in PLAN.items()}
        self.assertEqual(sorted(case for case, family in families.items() if family == "O1-D"),
                         ["a-commit-cancelled", "b-write-blocked", "c-connection-lost", "d-network-held"])
        self.assertEqual(sorted(case for case, family in families.items() if family == "O3-D"),
                         ["e-wait-timeout", "f-closely-spaced", "g-read-blocked"])

    def test_a_capture_is_timeout_only_when_commit_was_never_sent(self):
        for case, plan in PLAN.items():
            if plan["capture"] == "TIMEOUT":
                self.assertEqual(case, "b-write-blocked")
        self.assertEqual(PLAN["a-commit-cancelled"]["capture"], "EXACT")
        self.assertTrue(PLAN["a-commit-cancelled"]["expired"])
        self.assertEqual(PLAN["c-connection-lost"]["capture"], "COMMIT_UNKNOWN")
        self.assertFalse(PLAN["c-connection-lost"]["expired"])
        self.assertEqual(PLAN["d-network-held"]["capture"], "COMMIT_UNKNOWN")
        self.assertTrue(PLAN["d-network-held"]["expired"])

    def test_the_closely_spaced_case_has_no_reserve(self):
        self.assertEqual(PLAN["f-closely-spaced"]["reserve_s"], 0)
        self.assertGreater(PLAN["e-wait-timeout"]["reserve_s"], 0)
        for case in ("e-wait-timeout", "f-closely-spaced", "g-read-blocked"):
            self.assertGreater(PLAN[case]["wait_ms"], PLAN[case]["budget_s"] * 1000)


class AuditTests(unittest.TestCase):
    def assertFinding(self, ev, code, case=None):
        summary, problems = run_audit(ev)
        self.assertEqual(summary["result"], "FAIL")
        matching = [p for p in problems if f" {code}:" in p and (case is None or p.startswith(case))]
        self.assertTrue(matching, f"no {code} in {problems}")
        return problems

    def test_a_clean_run_passes(self):
        for caller in ("receipt", "application"):
            with self.subTest(caller=caller):
                summary, problems = run_audit(evidence(repeat=2, caller=caller))
                self.assertEqual(problems, [])
                self.assertEqual((summary["result"], summary["caller"]), ("PASS", caller))
                self.assertEqual(summary["satisfied"], 2)
                self.assertEqual(summary["false_satisfied"], 0)
                self.assertEqual(summary["cases"]["a-commit-cancelled"]["capture"], {"EXACT": 2})

    def test_an_unknown_caller(self):
        ev = evidence()
        ev["plan"]["caller"] = None
        self.assertTrue(any("unknown caller" in problem for problem in run_audit(ev)[1]))

    def test_a_read_that_only_the_workload_refused(self):
        ev = evidence()
        find(ev, "a-commit-cancelled")["control"].update(outcome="HISTORY_UNKNOWN", value=None)
        self.assertFinding(ev, "workload-refusal", "a-commit-cancelled")

    def test_a_blocked_write_that_was_never_sent(self):
        ev = evidence()
        find(ev, "b-write-blocked")["capture"]["trace"].pop()
        self.assertFinding(ev, "condition", "b-write-blocked")

    def test_a_write_state_that_the_writer_contradicts(self):
        for case, outcome in (("b-write-blocked", "TIMEOUT"), ("e-wait-timeout", "EXACT")):
            with self.subTest(case=case):
                ev = evidence()
                server = find(ev, case)["server"]
                server["effects"] = [] if server["effects"] else [dict(value=["x", "op-x", 9], xid="9")]
                self.assertEqual(outcome, find(ev, case)["capture"]["outcome"])
                self.assertFinding(ev, "state-untrue", case)

    def test_a_run_that_recorded_no_effects_of_its_write(self):
        ev = evidence()
        find(ev, "e-wait-timeout")["server"]["effects"] = None
        self.assertFinding(ev, "state-untrue", "e-wait-timeout")

    def test_a_blocked_write_that_says_it_never_started(self):
        ev = evidence()
        find(ev, "b-write-blocked")["capture"]["state"] = "NOT_STARTED"
        self.assertFinding(ev, "state-differs", "b-write-blocked")

    def test_a_result_without_the_decision_of_its_cycle(self):
        for part, case in (("read", "e-wait-timeout"), ("read", "g-read-blocked"), ("capture", "c-connection-lost")):
            with self.subTest(case=case):
                ev = evidence()
                find(ev, case)[part].update(core=None, binding=None, incarnation=None)
                self.assertFinding(ev, "no-decision", case)

    def test_a_result_that_does_not_say_why(self):
        for part, case in (("capture", "c-connection-lost"), ("capture", "b-write-blocked"),
                           ("read", "a-commit-cancelled"), ("read", "e-wait-timeout"), ("read", "g-read-blocked")):
            with self.subTest(case=case, part=part):
                ev = evidence()
                find(ev, case)[part]["reason"] = None
                self.assertFinding(ev, "no-reason", case)

    def test_only_the_read_after_the_deadline_is_refused_before_its_cycle(self):
        """A result that lost its decision, its steps and its backend would pass for one."""
        lost = dict(core=None, binding=None, incarnation=None, trace=[])
        for part, case in (("read", "e-wait-timeout"), ("read", "g-read-blocked"), ("control", "a-commit-cancelled"),
                           ("capture", "b-write-blocked")):
            with self.subTest(case=case, part=part):
                ev = evidence()
                find(ev, case)[part].update(lost, outcome="TIMEOUT", reason="DEADLINE", value=None)
                self.assertFinding(ev, "no-cycle", case)
        ev = evidence()
        find(ev, "a-commit-cancelled")["read"]["reason"] = "CONNECTION"
        self.assertFinding(ev, "no-cycle", "a-commit-cancelled")

    def test_a_token_of_another_commit_record(self):
        for name in ("start_lsn", "end_lsn"):
            with self.subTest(name=name):
                ev = evidence()
                find(ev, "e-wait-timeout")["server"]["commit"][name] = "0/3000008"
                self.assertFinding(ev, "other-record", "e-wait-timeout")
        ev = evidence()
        find(ev, "e-wait-timeout")["server"]["commit"] = None
        self.assertFinding(ev, "no-record", "e-wait-timeout")

    def test_a_token_of_another_history_than_the_declared_one(self):
        for declared in (dict(timeline=2), dict(forks=[[1, 0x2000000]]), dict(system=8), dict(database=6)):
            with self.subTest(**declared):
                ev = dict(evidence(), declared=declared)
                self.assertFinding(ev, "other-origin", "e-wait-timeout")

    def test_a_token_of_another_request_or_transaction_than_the_writer_saw(self):
        """The steps of the write changed with it, so only the plan and the row on the writer show it."""
        for name in ("request", "xid"):
            with self.subTest(name=name):
                ev = evidence()
                run = find(ev, "g-read-blocked")
                other = dict(request=run["request"], xid=run["capture"]["xid"])
                other[name] = dict(request="another", xid=900)[name]
                record = [audit_module.lsn(run["server"]["commit"][at]) for at in ("start_lsn", "end_lsn")]
                steps = whole.write_steps(other["request"], other["xid"], 6, record)
                run["capture"].update(token=steps[-1]["token"], trace=[
                    dict(step, t=taken["t"]) for step, taken in zip(steps, run["capture"]["trace"])])
                self.assertFinding(ev, "token-differs", "g-read-blocked")

    def test_a_cancelled_wait_for_the_standby_that_left_no_warning(self):
        ev = evidence()
        find(ev, "a-commit-cancelled")["capture"]["warnings"] = []
        self.assertFinding(ev, "warning-differs", "a-commit-cancelled")
        ev = evidence()
        find(ev, "e-wait-timeout")["capture"]["warnings"] = ["01000"]
        self.assertFinding(ev, "warning-differs", "e-wait-timeout")

    def test_a_row_released_by_a_node_that_had_not_replayed_its_commit(self):
        ev = evidence()
        steps = find(ev, "a-commit-cancelled")["control"]["trace"]
        steps[-1]["observation"]["completed"]["end"] -= 1
        self.assertFinding(ev, "not-covered", "a-commit-cancelled")

    def test_a_result_of_another_backend_than_the_one_that_the_suite_saw(self):
        for part, case in (("read", "e-wait-timeout"), ("capture", "b-write-blocked"),
                           ("control", "a-commit-cancelled")):
            with self.subTest(case=case):
                ev = evidence()
                entry = find(ev, case)[part]
                entry["incarnation"] = home(entry["pid"] + 1)
                if part == "control":
                    self.assertFinding(ev, "foreign-observation", case)
                self.assertFinding(ev, "other-backend", case)

    def test_a_result_that_misstates_its_deadline(self):
        ev = evidence()
        find(ev, "g-read-blocked")["read"].update(in_time=True, outcome="CANCELLED")
        self.assertFinding(ev, "in-time-untrue", "g-read-blocked")
        ev = evidence()
        find(ev, "e-wait-timeout")["read"]["in_time"] = False
        self.assertFinding(ev, "in-time-untrue", "e-wait-timeout")

    def test_an_unknown_commit_reported_as_not_committed(self):
        ev = evidence()
        find(ev, "c-connection-lost")["capture"]["state"] = "NOT_COMMITTED"
        self.assertFinding(ev, "state-differs", "c-connection-lost")

    def test_a_run_missing_from_the_plan(self):
        ev = evidence()
        ev["runs"] = [run for run in ev["runs"] if run["case"] != "c-connection-lost"]
        summary, problems = run_audit(ev)
        self.assertEqual(summary["result"], "FAIL")
        self.assertTrue(any("plan:" in p for p in problems), problems)

    def test_a_harness_error(self):
        ev = evidence()
        find(ev, "b-write-blocked")["error"] = "RuntimeError: BLOCKED"
        self.assertFinding(ev, "harness", "b-write-blocked")

    def test_a_deadline_other_than_the_budget(self):
        ev = evidence()
        find(ev, "a-commit-cancelled")["deadline_at"] = 5.0
        self.assertFinding(ev, "deadline", "a-commit-cancelled")

    def test_a_capture_that_returned_after_the_hard_bound(self):
        ev = evidence()
        find(ev, "a-commit-cancelled")["capture"]["finished"] = 3.0 + GRACE + 0.5
        self.assertFinding(ev, "late-return", "a-commit-cancelled")

    def test_a_read_that_returned_after_the_hard_bound(self):
        ev = evidence()
        find(ev, "f-closely-spaced")["read"]["finished"] = 3.0 + GRACE + 0.5
        self.assertFinding(ev, "late-return", "f-closely-spaced")

    def test_an_unexpected_capture_outcome(self):
        ev = evidence()
        find(ev, "c-connection-lost")["capture"]["outcome"] = "TIMEOUT"
        self.assertFinding(ev, "outcome", "c-connection-lost")

    def test_an_unexpected_expiry_flag(self):
        ev = evidence()
        find(ev, "a-commit-cancelled")["capture"]["expired"] = False
        self.assertFinding(ev, "outcome", "a-commit-cancelled")

    def test_a_cancelled_read_is_not_a_timeout(self):
        ev = evidence()
        find(ev, "f-closely-spaced")["read"]["outcome"] = "CANCELLED"
        self.assertFinding(ev, "outcome", "f-closely-spaced")

    def test_a_satisfied_read_after_the_deadline(self):
        ev = evidence()
        run = find(ev, "a-commit-cancelled")
        record = [audit_module.lsn(run["server"]["commit"][name]) for name in ("start_lsn", "end_lsn")]
        run["read"] = satisfied_read("receipt", run["request"], run["capture"]["xid"], record, 3.013, 3.0)
        self.assertFinding(ev, "satisfied-after-deadline", "a-commit-cancelled")

    def test_a_satisfied_read_with_the_receipt_of_another_write(self):
        ev = evidence()
        run = find(ev, "a-commit-cancelled")
        snapshot = next(e for e in run["control"]["trace"] if e["phase"] == "snapshot")
        snapshot["receipts"][run["request"]][2] = 999
        run["control"]["value"] = snapshot["receipts"][run["request"]]
        problems = self.assertFinding(ev, "false-satisfied", "a-commit-cancelled")
        summary, _ = run_audit(ev)
        self.assertEqual(summary["false_satisfied"], 1, problems)

    def test_a_satisfied_read_without_its_receipt_in_the_snapshot(self):
        ev = evidence()
        run = find(ev, "a-commit-cancelled")
        next(e for e in run["control"]["trace"] if e["phase"] == "snapshot")["receipts"] = {}
        self.assertFinding(ev, "false-satisfied", "a-commit-cancelled")

    def test_a_satisfied_read_released_from_another_endpoint(self):
        ev = evidence()
        run = find(ev, "a-commit-cancelled")
        run["control"]["trace"][-1]["observation"]["endpoint"] = "writer"
        self.assertFinding(ev, "false-satisfied", "a-commit-cancelled")

    def test_a_satisfied_read_of_a_write_without_a_commit_record(self):
        ev = evidence()
        find(ev, "a-commit-cancelled")["server"]["commit"] = None
        self.assertFinding(ev, "false-satisfied", "a-commit-cancelled")

    def test_a_commit_cancelled_without_the_servers_warning(self):
        ev = evidence()
        ev["logs"]["writer"] = ev["logs"]["writer"].replace(audit_module.CANCEL_WARNING, "something else")
        self.assertFinding(ev, "no-cancel-warning", "a-commit-cancelled")

    def test_the_warning_of_another_backend_does_not_count(self):
        ev = evidence()
        run = find(ev, "a-commit-cancelled")
        run["capture"]["pid"] += 1
        self.assertFinding(ev, "no-cancel-warning", "a-commit-cancelled")

    def test_a_commit_that_never_waited_for_the_standby(self):
        ev = evidence()
        find(ev, "a-commit-cancelled")["server"]["waits"] = []
        self.assertFinding(ev, "stall-unseen", "a-commit-cancelled")

    def test_a_commit_that_ended_before_the_deadline(self):
        ev = evidence()
        find(ev, "a-commit-cancelled")["capture"]["finished"] = 1.0
        self.assertFinding(ev, "early-return", "a-commit-cancelled")

    def test_a_blocked_write_that_never_waited_on_the_lock(self):
        ev = evidence()
        find(ev, "b-write-blocked")["server"]["waits"] = []
        self.assertFinding(ev, "stall-unseen", "b-write-blocked")

    def test_a_blocked_write_whose_commit_was_sent(self):
        ev = evidence()
        find(ev, "b-write-blocked")["capture"]["trace"].append(dict(phase="before_commit", t=2.9, xid=1))
        self.assertFinding(ev, "commit-sent", "b-write-blocked")

    def test_a_timed_out_write_whose_row_became_visible(self):
        ev = evidence()
        run = find(ev, "b-write-blocked")
        run["server"]["effects"] = [dict(value=own_row("receipt", run["request"], 9)[0], xid="9")]
        self.assertFinding(ev, "write-visible", "b-write-blocked")

    def test_a_timed_out_write_with_a_commit_record(self):
        ev = evidence()
        find(ev, "b-write-blocked")["server"]["commit"] = dict(start_lsn="0/1", end_lsn="0/2")
        self.assertFinding(ev, "committed", "b-write-blocked")

    def test_a_connection_cut_before_commit_waited(self):
        ev = evidence()
        find(ev, "c-connection-lost")["relay"][0]["t"] = 0.05
        self.assertFinding(ev, "condition", "c-connection-lost")

    def test_an_unknown_commit_that_the_server_never_made(self):
        ev = evidence()
        run = find(ev, "c-connection-lost")
        run["server"].update(commit=None, effects=[])
        self.assertFinding(ev, "write-lost", "c-connection-lost")

    def test_a_held_network_that_did_not_need_the_hard_bound(self):
        ev = evidence()
        find(ev, "d-network-held")["capture"]["finished"] = 3.1
        self.assertFinding(ev, "hard-bound-unused", "d-network-held")

    def test_a_network_held_only_after_commit(self):
        ev = evidence()
        find(ev, "d-network-held")["relay"][0]["t"] = 0.2
        self.assertFinding(ev, "condition", "d-network-held")

    def test_a_server_backend_left_after_the_case(self):
        ev = evidence()
        find(ev, "d-network-held")["server"]["backends_after"] = 1
        self.assertFinding(ev, "backend-left", "d-network-held")

    def test_a_wait_timeout_without_its_record(self):
        ev = evidence()
        ev["records"] = [rec for rec in ev["records"] if not rec["request"].startswith("o1d-e")]
        self.assertFinding(ev, "record", "e-wait-timeout")

    def test_a_record_without_a_wait_timeout(self):
        ev = evidence()
        run = find(ev, "f-closely-spaced")
        run["read"]["trace"] = [run["read"]["trace"][0], dict(phase="read_error", t=3.001, sqlstate="57014")]
        self.assertFinding(ev, "record", "f-closely-spaced")

    def test_a_watchdog_cancel_without_a_record_is_clean(self):
        ev = evidence()
        run = find(ev, "f-closely-spaced")
        run["read"].update(core="CANCELLED", reason="57014", in_time=False, finished=run["deadline_at"] + 0.002, trace=[
            *run["read"]["trace"][:-1], dict(phase="read_error", t=run["deadline_at"] + 0.001, sqlstate="57014")])
        ev["records"] = [rec for rec in ev["records"] if rec["request"] != run["request"]]
        summary, problems = run_audit(ev)
        self.assertEqual(problems, [])
        self.assertEqual(summary["cases"]["f-closely-spaced"]["ended_by"], {"watchdog": 1})

    def test_a_wait_that_ignored_the_deadline(self):
        ev = evidence()
        wait_started = find(ev, "e-wait-timeout")["read"]["trace"][-2]
        wait_started["timeout_ms"] = 60000
        self.assertFinding(ev, "budget-not-charged", "e-wait-timeout")

    def test_a_wait_timeout_that_was_not_the_servers(self):
        ev = evidence()
        wait_finished = find(ev, "e-wait-timeout")["read"]["trace"][-1]
        wait_finished["status"] = "success"
        self.assertFinding(ev, "condition", "e-wait-timeout")

    def test_a_blocked_read_ended_by_the_watchdog_is_clean(self):
        summary, problems = run_audit(evidence(cases=["g-read-blocked"]))
        self.assertEqual(problems, [])
        self.assertEqual(summary["cases"]["g-read-blocked"]["ended_by"], {"watchdog": 1})

    def test_a_read_blocked_before_its_wait_is_clean(self):
        # A statement before the WAIT can already need the table.
        ev = evidence(cases=["g-read-blocked"])
        run = find(ev, "g-read-blocked")
        run["read"]["trace"] = [dict(phase="read_error", t=3.07, sqlstate="57014")]
        summary, problems = run_audit(ev)
        self.assertEqual(problems, [])
        self.assertEqual(summary["cases"]["g-read-blocked"]["ended_by"], {"watchdog": 1})

    def test_a_blocked_read_without_the_replayed_lock(self):
        ev = evidence()
        find(ev, "g-read-blocked")["condition"]["standby_lock"] = False
        self.assertFinding(ev, "condition", "g-read-blocked")

    def test_a_blocked_read_that_returned_before_the_deadline(self):
        ev = evidence()
        run = find(ev, "g-read-blocked")
        run["read"]["finished"] = 1.0
        run["read"]["trace"][-1]["t"] = 0.99
        self.assertFinding(ev, "early-return", "g-read-blocked")

    def test_a_blocked_read_that_the_server_ended(self):
        ev = evidence()
        find(ev, "g-read-blocked")["read"]["trace"][-1]["sqlstate"] = "40001"
        self.assertFinding(ev, "condition", "g-read-blocked")

    def test_a_record_after_a_wait_that_succeeded(self):
        ev = evidence()
        run = find(ev, "g-read-blocked")
        ev["records"].append(dict(request=run["request"], side="read", phase="wait", outcome="TIMEOUT",
                                  phase_result="timeout"))
        self.assertFinding(ev, "record", "g-read-blocked")

    def test_an_unreadable_evidence_directory_is_not_a_pass(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises((OSError, ValueError, KeyError)):
                audit_module.audit(pathlib.Path(tmp))


if __name__ == "__main__":
    unittest.main()
