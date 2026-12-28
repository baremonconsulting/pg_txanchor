#!/usr/bin/env python3
"""Independent audit of the evidence of TXA-57, cases O1-D and O3-D.

The audit reads only the evidence files of a run (plan.json, deadline-runs.jsonl, records.jsonl
and the server logs); it imports nothing from the driver.  One run takes every case through one
caller of the client, the receipt workload or the application profile; "the table" is the one that
this caller writes.  Every run of every case is checked against PLAN, which the driver imports from
here:

- the deadline of the request is its budget, and the client returned within the
  deadline plus HARD_GRACE_S, whatever the servers and the network did;
- zero false SATISFIED: a SATISFIED read ended before its deadline, the client released what
  its snapshot held, that is the one row which the writer holds for the request's own write,
  written by the transaction of the capture, the writer has the COMMIT record of that
  transaction, and the release observation came from the standby;
- the result of every read and of every write follows from the outcome of the cycle, which ran
  on the one backend that the record names: a read that only the workload's own check refused is
  a finding (audit_core.py), and a result that was in time returned by its deadline;
- each capture reports the state of its write and never guesses it: EXACT when the
  server's WARNING shows that a cancel ended COMMIT's wait for the synchronous standby,
  TIMEOUT only when COMMIT was never sent and nothing committed, COMMIT_UNKNOWN when
  the connection was lost or held, while the writer committed; and the write state agrees with
  the rows that the writer holds;
- the condition of each case held: the wait the server showed before the deadline, the
  relay's mode changes, the paused replay, the replayed lock;
- a WAIT that the server ended with its own timeout left exactly one TXA-28 record, and
  a read that the deadline ended left none; a read statement that waits past the
  deadline is cancelled by the client and is TIMEOUT.

Exit status: 0 for PASS, 1 for FAIL, 2 when the evidence cannot be read.
"""

import argparse
import json
from pathlib import Path

from audit_core import (origin_findings, own_write_findings, read_findings, record_findings, timing_findings,
                        write_findings)
from audit_lineage import lsn
from lineage import ancestry_digest

CALLERS = ("receipt", "application")
HARD_GRACE_S = 1.0       # the client shuts the socket down this long after the deadline
RETURN_SLACK_S = 0.25    # scheduling slack on top of that bound
GRACE_EARLY_S = 0.05     # a return through the socket shutdown comes no sooner than this before it
DEADLINE_SLACK_S = 0.01  # the deadline starts with the case
CHARGE_SLACK_MS = 5      # the WAIT asks for the time left before the reserve
CLOCK_SLACK_S = 0.05     # between the client's last look at its clock and the driver's
RESERVE_S = 1.0          # what the client keeps of a read's deadline for the steps after its WAIT
CANCEL_WARNING = "canceling wait for synchronous replication due to user request"

PLAN = {
    "a-commit-cancelled": dict(
        family="O1-D", budget_s=3.0, reserve_s=1.0, wait_ms=5000,
        condition="the synchronous standby's WAL receiver is stopped before COMMIT",
        capture="EXACT", expired=True, read="TIMEOUT", control="SATISFIED"),
    "b-write-blocked": dict(
        family="O1-D", budget_s=3.0, reserve_s=1.0, wait_ms=None,
        condition="the lab holds a SHARE lock on the table",
        capture="TIMEOUT", expired=True, read=None, control=None),
    "c-connection-lost": dict(
        family="O1-D", budget_s=10.0, reserve_s=1.0, wait_ms=None,
        condition="the synchronous standby's WAL receiver is stopped; the relay cuts the "
                  "connection while COMMIT waits",
        capture="COMMIT_UNKNOWN", expired=False, read=None, control=None),
    "d-network-held": dict(
        family="O1-D", budget_s=3.0, reserve_s=1.0, wait_ms=None,
        condition="the relay holds the server-to-client direction from COMMIT on",
        capture="COMMIT_UNKNOWN", expired=True, read=None, control=None),
    "e-wait-timeout": dict(
        family="O3-D", budget_s=3.0, reserve_s=1.0, wait_ms=60000,
        condition="replay paused on the standby",
        capture="EXACT", expired=False, read="TIMEOUT", control=None),
    "f-closely-spaced": dict(
        family="O3-D", budget_s=3.0, reserve_s=0.0, wait_ms=60000,
        condition="replay paused on the standby; no reserve before the deadline",
        capture="EXACT", expired=False, read="TIMEOUT", control=None),
    "g-read-blocked": dict(
        family="O3-D", budget_s=3.0, reserve_s=1.0, wait_ms=60000,
        condition="after the capture the writer holds an ACCESS EXCLUSIVE lock on the table; "
                  "the standby replays it, so the read's snapshot waits",
        capture="EXACT", expired=False, read="TIMEOUT", control=None),
}
WRITTEN = ("a-commit-cancelled", "c-connection-lost", "d-network-held")
# This read is asked for after its deadline, so it gets no session.  Every other request had its cycle.
NOT_SERVED = {("a-commit-cancelled", "read"): {"TIMEOUT:DEADLINE"}}
# The state that each capture has to report.  The one that is TIMEOUT had sent its write.
STATES = {"EXACT": "COMMITTED", "COMMIT_UNKNOWN": "UNKNOWN", "TIMEOUT": "NOT_COMMITTED"}
# A cancelled wait for the synchronous standby ends with COMMIT, and with a warning.
WARNINGS = {"a-commit-cancelled": ("01000",)}


def read_jsonl(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def phases(entry, name):
    return [phase for phase in (entry or {}).get("trace") or [] if phase.get("phase") == name]


def quantile(values, q):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(q * len(ordered)))] if ordered else None


class Run:
    """The evidence of one run of one case."""

    def __init__(self, run, logs, records, origin):
        self.run = run
        self.origin = origin
        self.case = run["case"]
        self.plan = PLAN[self.case]
        self.logs = logs
        self.records = records
        self.findings = []
        self.satisfied = 0
        self.false_satisfied = 0
        self.ended_by = None

    def find(self, code, detail):
        self.findings.append((code, detail))

    def waited(self, event_type, event, before):
        pid = self.run["capture"].get("pid")
        return min((w["t"] for w in self.run["server"]["waits"]
                    if (w.get("pid"), w.get("wait_event_type"), w.get("wait_event")) == (pid, event_type, event)
                    and w["t"] < before), default=None)

    def relay(self, mode):
        return next((entry["t"] for entry in self.run.get("relay") or [] if entry["mode"] == mode), None)

    # --- the run as a whole ----------------------------------------------------------------
    def check_harness(self):
        if self.run.get("error"):
            self.find("harness", self.run["error"])
        if self.run["server"].get("backends_after"):
            self.find("backend-left", f"{self.run['server']['backends_after']} client backends after the case")

    def check_deadline(self):
        if abs(self.run["deadline_at"] - self.plan["budget_s"]) > DEADLINE_SLACK_S:
            self.find("deadline", f"deadline at {self.run['deadline_at']}, budget {self.plan['budget_s']}")

    def check_bound(self):
        for part in ("capture", "read", "control"):
            entry = self.run.get(part)
            if not entry:
                continue
            deadline = entry.get("deadline_at", self.run["deadline_at"])
            if entry.get("finished") is None:
                self.find("harness", f"{part} has no end")
            elif entry["finished"] > deadline + HARD_GRACE_S + RETURN_SLACK_S:
                self.find("late-return", f"{part} returned {entry['finished'] - deadline:.3f} s after its deadline")

    def check_outcomes(self):
        capture = self.run["capture"]
        if (capture.get("outcome"), capture.get("expired")) != (self.plan["capture"], self.plan["expired"]):
            self.find("outcome", f"capture {capture.get('outcome')} expired {capture.get('expired')}, planned "
                                 f"{self.plan['capture']} expired {self.plan['expired']}")
        for part in ("read", "control"):
            entry = self.run.get(part)
            got = (entry or {}).get("outcome")
            if got != self.plan[part]:
                self.find("outcome", f"{part} {got}, planned {self.plan[part]}")
            if got is not None:
                # The request read with the token of its own write.
                for code, detail in read_findings(dict(entry, token=capture["token"]), entry["trace"],
                                                  backend=entry["pid"], timed=True,
                                                  early=NOT_SERVED.get((self.case, part), ())):
                    self.find(code, f"{part}: {detail}")
        if capture.get("outcome") is not None:
            for code, detail in write_findings(
                    dict(capture, request=self.run["request"]), capture["trace"], self.run["server"]["effects"] or [],
                    state=STATES[self.plan["capture"]], backend=capture["pid"], timed=True,
                    warnings=WARNINGS.get(self.case, ())):
                self.find(code, f"capture: {detail}")
        if capture.get("outcome") == "EXACT":
            commit = self.run["server"].get("commit") or dict(start_lsn=None, end_lsn=None)
            for code, detail in record_findings(capture["token"], *(
                    position and lsn(position) for position in (commit["start_lsn"], commit["end_lsn"]))) + \
                    origin_findings(capture["token"], **self.origin):
                self.find(code, f"capture: {detail}")
        for part in ("capture", "read", "control"):
            entry = self.run.get(part)
            if entry and entry.get("finished") is not None:
                for code, detail in timing_findings(entry, entry["finished"], entry.get(
                        "deadline_at", self.run["deadline_at"]), CLOCK_SLACK_S, RESERVE_S):
                    self.find(code, f"{part}: {detail}")

    # --- zero false SATISFIED --------------------------------------------------------------
    def check_satisfied(self):
        request, xid = self.run["request"], self.run["capture"].get("xid")
        for part in ("read", "control"):
            entry = self.run.get(part)
            if not entry or entry.get("outcome") != "SATISFIED":
                continue
            self.satisfied += 1
            before = len(self.findings)
            if entry["finished"] > entry["deadline_at"]:
                self.find("satisfied-after-deadline", f"{part} released {entry['finished'] - entry['deadline_at']:.3f} s "
                                                      f"after its deadline")
            for code, detail in own_write_findings(dict(entry, request=request), entry["trace"],
                                                   self.run["server"]["effects"] or [], xid):
                self.find(code, f"{part}: {detail}")
            if self.run["server"].get("commit") is None:
                self.find("false-satisfied", f"{part}: no COMMIT record for XID {xid} on the writer")
            release = [p for p in phases(entry, "replay") if p.get("stage") == "release"]
            observation = (release[-1] if release else {}).get("observation") or {}
            if observation.get("endpoint") != "reader":
                self.find("false-satisfied", f"{part}: released from {observation.get('endpoint')}")
            if any(code in ("false-satisfied", "satisfied-after-deadline") for code, _ in self.findings[before:]):
                self.false_satisfied += 1

    # --- the cases -------------------------------------------------------------------------
    def check_written(self):
        server = self.run["server"]
        if server.get("commit") is None or len(server["effects"] or []) != 1:
            self.find("write-lost", f"commit record {server.get('commit')}, the writer holds {server['effects']}")

    def check_case(self):
        run, capture = self.run, self.run["capture"]
        deadline = run["deadline_at"]
        if self.case in WRITTEN:
            self.check_written()
        if self.case in ("a-commit-cancelled", "c-connection-lost"):
            if run["condition"].get("sync_walsenders") != 0:
                self.find("condition", f"synchronous walsenders {run['condition'].get('sync_walsenders')}")
        if self.case == "a-commit-cancelled":
            if self.waited("IPC", "SyncRep", deadline) is None:
                self.find("stall-unseen", "COMMIT was never seen waiting for the synchronous standby")
            if capture.get("finished", deadline) < deadline:
                self.find("early-return", f"COMMIT ended at {capture['finished']}, before the deadline")
            marker = f"[{capture.get('pid')}]"
            if not any(marker in line and "WARNING:" in line and CANCEL_WARNING in line
                       for line in self.logs.get("writer", "").splitlines()):
                self.find("no-cancel-warning", f"no WARNING of backend {capture.get('pid')}")
        elif self.case == "b-write-blocked":
            if self.waited("Lock", "relation", deadline) is None:
                self.find("stall-unseen", "the write was never seen waiting on the lock")
            if not phases(capture, "before_write"):
                self.find("condition", "the write was not sent")
            if phases(capture, "before_commit"):
                self.find("commit-sent", "COMMIT was sent")
            if capture.get("finished", deadline) < deadline:
                self.find("early-return", f"the write ended at {capture['finished']}, before the deadline")
            if run["server"]["effects"] != []:
                self.find("write-visible", f"the writer holds {run['server']['effects']}")
            if run["server"].get("commit") is not None:
                self.find("committed", f"COMMIT record {run['server']['commit']}")
        elif self.case == "c-connection-lost":
            waited, cut = self.waited("IPC", "SyncRep", deadline), self.relay("cut")
            if waited is None or cut is None or not waited < cut < deadline:
                self.find("condition", f"COMMIT waited at {waited}, the relay cut at {cut}")
        elif self.case == "d-network-held":
            sent = (phases(capture, "before_commit") or [{}])[0].get("t")
            held = self.relay("hold")
            if held is None or sent is None or held > sent:
                self.find("condition", f"relay held at {held}, COMMIT sent at {sent}")
            if capture.get("finished", 0) < deadline + HARD_GRACE_S - GRACE_EARLY_S:
                self.find("hard-bound-unused", f"returned {capture.get('finished', 0) - deadline:.3f} s after the "
                                               f"deadline, before the socket shutdown")
        else:
            self.check_wait()

    def check_wait(self):
        run, read = self.run, self.run.get("read") or {}
        if self.case == "g-read-blocked":
            if run["condition"].get("standby_lock") is not True:
                self.find("condition", "the standby never held the replayed lock")
            if read.get("finished", run["deadline_at"]) < run["deadline_at"]:
                self.find("early-return", f"the read ended at {read['finished']}, before the deadline")
        elif run["condition"].get("pause_state") != "paused":
            self.find("condition", f"replay {run['condition'].get('pause_state')}")
        started = (phases(read, "wait_started") or [None])[0]
        finished = (phases(read, "wait_finished") or [{}])[0]
        errors = phases(read, "read_error")
        if finished.get("status") == "timeout":
            self.ended_by = "server"
        elif errors and errors[-1].get("sqlstate") == "57014":
            self.ended_by = "watchdog"
        else:
            self.ended_by = "other"
        if started is None:
            if self.case != "g-read-blocked":  # that read may wait on the lock before its WAIT
                self.find("condition", "no WAIT was sent")
        else:
            left = (run["deadline_at"] - self.plan["reserve_s"] - started["t"]) * 1000
            if started["timeout_ms"] > self.plan["wait_ms"] or abs(started["timeout_ms"] - left) > CHARGE_SLACK_MS:
                self.find("budget-not-charged", f"WAIT asked for {started['timeout_ms']} ms, {left:.0f} ms were left")
        allowed = {"e-wait-timeout": ("server",), "g-read-blocked": ("watchdog",)}.get(self.case, ("server", "watchdog"))
        if self.ended_by not in allowed:
            self.find("condition", f"the WAIT ended by {self.ended_by}: {finished or errors}")
        expected = 1 if self.ended_by == "server" else 0
        good = [rec for rec in self.records
                if (rec.get("side"), rec.get("phase_result"), rec.get("outcome")) == ("read", "timeout", "TIMEOUT")]
        if len(self.records) != expected or len(good) != expected:
            self.find("record", f"{len(self.records)} TXA-28 records, expected {expected} "
                                f"(WAIT ended by {self.ended_by})")

    def check(self):
        for check in (self.check_harness, self.check_deadline, self.check_bound, self.check_outcomes,
                      self.check_satisfied, self.check_case):
            check()
        return self.findings


def summarize(audited):
    cases = {}
    for item in audited:
        entry = cases.setdefault(item.case, dict(runs=0, capture={}, read={}, control={}, ended_by={},
                                                 returns_after_deadline_s=[]))
        entry["runs"] += 1
        for part in ("capture", "read", "control"):
            outcome = (item.run.get(part) or {}).get("outcome")
            if outcome is not None:
                entry[part][outcome] = entry[part].get(outcome, 0) + 1
                finished = item.run[part].get("finished")
                if finished is not None:
                    entry["returns_after_deadline_s"].append(
                        round(finished - item.run[part].get("deadline_at", item.run["deadline_at"]), 6))
        if item.ended_by is not None:
            entry["ended_by"][item.ended_by] = entry["ended_by"].get(item.ended_by, 0) + 1
    for entry in cases.values():
        values = entry.pop("returns_after_deadline_s")
        entry["return_after_deadline_s"] = dict(max=max(values, default=None), p50=quantile(values, 0.5))
        if not entry["ended_by"]:
            del entry["ended_by"]
    return cases


def audit(path):
    root = Path(path)
    plan = json.loads((root / "plan.json").read_text())
    runs = read_jsonl(root / "deadline-runs.jsonl")
    records = read_jsonl(root / "records.jsonl") if (root / "records.jsonl").exists() else []
    # The declaration never changes in this suite.
    declared, = read_jsonl(root / "authority.jsonl")
    origin = dict(system=declared["system"], database=declared["database"], timeline=declared["timeline"],
                  ancestry=ancestry_digest(declared["forks"]))
    logs = {node: (root / f"{node}.log").read_bytes() if (root / f"{node}.log").exists() else b""
            for node in ("writer", "reader", "sync")}
    by_request = {}
    for record in records:
        by_request.setdefault(record.get("request"), []).append(record)
    problems = []
    expected = [(case, rep) for rep in range(1, plan["repeat"] + 1) for case in plan["cases"]]
    if [(run["case"], run["rep"]) for run in runs] != expected:
        problems.append(f"plan: runs {[(run['case'], run['rep']) for run in runs]}, planned {expected}")
    for case in plan["cases"]:
        if plan["plan"].get(case) != PLAN.get(case):
            problems.append(f"plan: case {case} ran as {plan['plan'].get(case)}, the audit plans {PLAN.get(case)}")
    if plan.get("caller") not in CALLERS:
        problems.append(f"plan: unknown caller {plan.get('caller')}")
    if plan.get("hard_grace_s") != HARD_GRACE_S:
        problems.append(f"plan: hard grace {plan.get('hard_grace_s')} s, the audit expects {HARD_GRACE_S} s")
    known = {run["request"] for run in runs}
    for request in sorted(set(by_request) - known):
        problems.append(f"records: {len(by_request[request])} records of unknown request {request}")
    audited = []
    for run in runs:
        if run.get("case") not in PLAN:
            problems.append(f"plan: unknown case {run.get('case')}")
            continue
        sliced = {node: logs[node][start:end].decode(errors="replace")
                  for node, (start, end) in (run.get("logs") or {}).items() if node in logs}
        item = Run(run, sliced, by_request.get(run["request"], []), origin)
        problems += [f"{run['case']}/r{run['rep']} {code}: {detail}" for code, detail in item.check()]
        audited.append(item)
    summary = dict(result="FAIL" if problems or not runs else "PASS", problems=len(problems), runs=len(runs),
                   caller=plan.get("caller"),
                   satisfied=sum(item.satisfied for item in audited),
                   false_satisfied=sum(item.false_satisfied for item in audited),
                   cases=summarize(audited))
    return summary, problems


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    try:
        summary, problems = audit(args.root)
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(json.dumps(dict(error=f"{type(error).__name__}: {error}")))
        raise SystemExit(2)
    print(json.dumps(dict(summary, problem_list=problems), sort_keys=True))
    raise SystemExit(0 if summary["result"] == "PASS" else 1)


if __name__ == "__main__":
    main()
