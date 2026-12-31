#!/usr/bin/env python3
"""Independent audit of the evidence of TXA-27, scenario O2.

The audit reads only the evidence files of a run; it imports nothing from the driver.  One run
goes through one caller of the client, the receipt workload or the application profile.  The audit
regenerates every arrival schedule from its seed, replays the admission gate's event log,
and compares the client's records with the servers' own samples, with the COMMIT records
found by pg_walinspect on the writer, with the rows that the writer holds for each request and
with the server logs.  The result of every read has to follow from the outcome of the cycle, and
the state of every write has to agree with its steps and with the writer (audit_core.py).

Every arm is checked by every check.  A bounded arm passes only without findings.  A
control arm must produce findings of exactly the codes listed in CONTROL_FAILURES, at
least one of each, and nothing else: that shows that those checks can fail.  The control
"unbounded" is also the comparison of O2: it must have the arrivals, stall and budget of
the paused arm of its repetition, and the summary puts the two side by side.

The arms of TXA-57 (O2-D, admission "client") keep the gate in the reference client and
one deadline per request from its start.  For them the budget check is the client's: every
answer within the deadline plus HARD_GRACE_S, no SATISFIED released after the deadline, and
each WAIT asking for the time left before the reserve.  "deadline-unbounded" is their
comparison arm; a run of the three deadline arms is complete as well.

Exit status: 0 for PASS, 1 for FAIL, 2 when the evidence cannot be read.
"""

import argparse
import hashlib
import json
import math
import random
import re
from datetime import datetime
from pathlib import Path

from audit_core import (origin_findings, own_write_findings, read_findings, record_findings, timing_findings,
                        write_findings)
from lineage import ancestry_digest

CALLERS = ("receipt", "application")
LINGER_S = 0.5          # a backend may outlive its client's close by this much
LAG_MAX_S = 0.25        # the latest start of a request after its scheduled arrival
LAG_P99_S = 0.05
BUDGET_SLACK_S = 0.25   # scheduling slack on top of the budget
ROUNDED_S = 2e-6        # two times of the evidence, each rounded to a microsecond
EARLY_SLACK_S = 0.05    # the client reads its clock twice to tell the gate when the time of a read ends
WAKEUP_SLACK_S = 0.5    # replay may cover a target this long before a WAIT times out
RECOVERY_S = 2.0        # after a resume, requests arriving this much later must succeed
MARK_SLACK_S = 0.5
CHARGE_SLACK_MS = 2
HARD_GRACE_S = 1.0      # TXA-57: the client returns within the deadline and this grace
ANCHOR_SLACK_S = 0.001  # TXA-57: the deadline starts between the request's start and its capture
REJECT_SLACK_S = 0.25   # a rejection comes at once, without a wait in the queue
MAX_WAIT_MS = 60000
# The times that the checks need of a read, and of one that had a session.
READ_TIMES, SESSION_TIMES = ("captured", "submitted", "finished"), ("opened", "released", "closed")
BOUNDED_OUTCOMES = {"SATISFIED", "TIMEOUT", "REJECTED", "QUEUE_TIMEOUT", "BUDGET_EXHAUSTED"}
CONTROL_FAILURES = {
    "no-gate": {"gate-over-limit", "server-waits-over-limit", "server-backends-over-limit",
                "refused-connections", "bystander", "server-log"},
    "writer-held": {"writer-held", "writer-backend-beyond-capture"},
    "unbounded": {"gate-over-limit", "server-waits-over-limit", "server-backends-over-limit"},
    # The client's limits are out of reach here, and its gate is not logged: only the servers see
    # the excess.
    "deadline-unbounded": {"server-waits-over-limit", "server-backends-over-limit"},
}
# Every arm of the driver's plan.  Only a run of all of them, the controls included, can PASS;
# a clean run of a subset is PARTIAL.
REQUIRED_ARMS = ("paused", "slow-under", "slow-over", "no-gate", "writer-held", "unbounded")
REQUIRED_DEADLINE_ARMS = ("deadline-paused", "deadline-slow-over", "deadline-unbounded")
# The comparison of O2: "unbounded" repeats the arrivals, stall and budget of "paused" and may
# differ from it only in these keys.
PAIR_MAY_DIFFER = ("name", "role", "limit", "queue_limit")
COMPARED = ("arrivals", "outcomes", "gate_max_active", "gate_max_queued", "server_max_waits",
            "server_max_reader_backends", "server_max_writer_backends", "server_max_reader_clients",
            "arrival_to_answer_s", "queue_wait_s", "bystander")
SLOT_REFUSAL = re.compile(r"remaining connection slots are reserved|sorry, too many clients already")
SEVERE = re.compile(r"(?:^|\s)(WARNING|ERROR|FATAL|PANIC):  ")
EXPECTED_SETTINGS = {
    "reader": {"max_connections": "100", "superuser_reserved_connections": "3", "reserved_connections": "0",
               "max_standby_streaming_delay": "120000", "max_standby_archive_delay": "30000",
               "hot_standby_feedback": "off", "wal_receiver_status_interval": "1"},
    "writer": {"max_connections": "100", "synchronous_standby_names": ""},
}


def lsn(text):
    high, low = text.split("/")
    return (int(high, 16) << 32) | int(low, 16)


def poisson_schedule(rate, duration, seed):
    """The driver's schedule, written again here: random.Random(seed).expovariate(rate) offsets in [0, duration)."""
    rng = random.Random(seed)
    offsets, offset = [], 0.0
    while True:
        offset += rng.expovariate(rate)
        if offset >= duration:
            return offsets
        offsets.append(round(offset, 6))


def schedule_sha(schedule):
    return hashlib.sha256(json.dumps(schedule).encode("ascii")).hexdigest()


def complete(names):
    """Whether the arms run make up TXA-27's plan or TXA-57's deadline plan."""
    names = set(names)
    return names >= set(REQUIRED_ARMS) or names >= set(REQUIRED_DEADLINE_ARMS)


def quantile(values, q):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, max(0, math.ceil(q * len(ordered)) - 1))]


def read_jsonl(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]


def phase(record, name, trace="read_trace", stage=None):
    return next((entry for entry in record.get(trace) or []
                 if entry.get("phase") == name and (stage is None or entry.get("stage") == stage)), None)


class Arm:
    """The evidence of one arm of one repetition."""

    def __init__(self, meta, events, samples, commits, requests, logs, origin, reference_limit):
        self.meta = meta
        self.arm = meta["arm"]
        self.tag = meta["tag"]
        self.events = events
        self.reader = [s for s in samples["samples"] if s["node"] == "reader"]
        self.writer = [s for s in samples["samples"] if s["node"] == "writer"]
        self.bystander = samples["bystander"]
        self.commits = {int(x) & 0xFFFFFFFF: (lsn(start), lsn(end)) for x, start, end in commits}
        self.requests = sorted(requests, key=lambda r: r["index"])
        self.by_reader_pid, self.by_writer_pid = {}, {}
        for record in self.requests:
            if record.get("reader_pid") is not None:
                self.by_reader_pid.setdefault(record["reader_pid"], []).append(record)
            if record.get("writer_pid") is not None:
                self.by_writer_pid.setdefault(record["writer_pid"], []).append(record)
        self.logs = logs
        self.origin = origin
        self.limit = self.arm["limit"] if self.arm["limit"] is not None else reference_limit
        self.findings = []
        self.marks = {mark["event"]: mark for mark in meta.get("marks", [])}

    @property
    def base(self):
        """The TXA-27 arm that a TXA-57 arm repeats under the client's deadline and limits."""
        return (self.arm.get("name") or "").removeprefix("deadline-")

    @property
    def deadline(self):
        return self.arm.get("admission") == "client"

    def early(self, record):
        """What a read can get before its cycle.  One that has a session has a cycle, unless its time ends
        between the two.  The client turns a read away when its queue is full or takes too long, or when the
        read has only its reserve left on arrival, and then its gate did not let it in.  It does so as well
        when the time that is left is not enough for a cycle.  Without a gate the server may have no
        connection left for it."""
        if "reader_pid" in record:
            return {"TIMEOUT:DEADLINE"} if self.deadline else set()
        if not self.deadline:
            return {"AUTHORITY_UNKNOWN:CONNECTION"} if self.arm["name"] == "no-gate" else set()
        return {"rejected": {"REJECTED:READ_QUEUE"}, "expired": {"TIMEOUT:READ_QUEUE"},
                "late": {"TIMEOUT:RESERVE", "TIMEOUT:DEADLINE"}}.get(
                    record.get("gate"), {"TIMEOUT:CONNECTION", "TIMEOUT:DEADLINE"})

    def find(self, code, detail):
        self.findings.append((code, detail))

    def commit_record(self, record):
        """Where the COMMIT record of the request's own transaction starts and ends on the writer."""
        xid = record.get("xid")
        return (None, None) if xid is None else self.commits.get(int(xid) & 0xFFFFFFFF, (None, None))

    def commit_end(self, record):
        return self.commit_record(record)[1]

    def replay_after(self, t, stamp=None):
        """The replay position of the first reader sample taken at or after t.

        With stamp, the standby's clock at the start of a statement on the standby, the
        first sample that the standby took at or after it.  The sampler stamps its local
        time only when its query returns, so on a busy host a sample taken before a
        snapshot can carry a later local time than the snapshot."""
        if stamp is not None:
            at = datetime.fromisoformat(stamp)
            return next((lsn(s["replay"]) for s in self.reader
                         if datetime.fromisoformat(s["server"]) >= at), None)
        return next((lsn(s["replay"]) for s in self.reader if s["t"] >= t), None)

    def first_cover(self, end):
        """The time of the first reader sample whose replay covers end."""
        return next((s["t"] for s in self.reader if lsn(s["replay"]) >= end), None)

    # --- C0: the run itself ---------------------------------------------------------------
    def check_harness(self):
        if self.meta.get("failures") or self.meta.get("sampler_failure"):
            self.find("harness", f"{self.meta.get('failures')} {self.meta.get('sampler_failure')}")
        for record in self.requests:
            if record.get("error") or record.get("outcome") in (None, "HARNESS_ERROR"):
                self.find("harness", f"{record['request']}: {record.get('error')}")
            elif record.get("capture") != "EXACT" or record["outcome"] == "NO_TOKEN":
                self.find("harness", f"{record['request']}: capture {record.get('capture')}")
            elif missing := [name for name in READ_TIMES + SESSION_TIMES * ("reader_pid" in record)
                             if not isinstance(record.get(name), (int, float))]:
                self.find("harness", f"{record['request']}: a read without {missing}")
        if not self.reader or not self.writer:
            self.find("harness", "no server samples")

    # --- C1: open-loop arrivals ------------------------------------------------------------
    def check_schedule(self):
        arm = self.arm
        schedule = poisson_schedule(arm["rate"], arm["duration_s"], arm["seed"] + 1000 * self.meta["repetition"])
        if schedule_sha(schedule) != self.meta["schedule_sha"] or len(schedule) != self.meta["arrivals"]:
            self.find("schedule", "the recorded schedule differs from the seed")
        if [r["index"] for r in self.requests] != list(range(1, len(schedule) + 1)):
            self.find("schedule", f"{len(self.requests)} request records for {len(schedule)} arrivals")
        lags = []
        for record, offset in zip(self.requests, schedule):
            if abs(record["scheduled"] - offset) > 1e-6:
                self.find("schedule", f"{record['request']} scheduled at {record['scheduled']}, not {offset}")
            lags.append(record["started"] - offset)
        if lags and (max(lags) > LAG_MAX_S or quantile(lags, 0.99) > LAG_P99_S or min(lags) < -0.001):
            self.find("arrival-lag", f"start lag min {min(lags):.4f} p99 {quantile(lags, 0.99):.4f} "
                                     f"max {max(lags):.4f} s")

    # --- C2: the gate ----------------------------------------------------------------------
    def time_ended(self, record):
        """When the time of a read ends at the gate.  With only the reserve of its budget left it has none
        for a WAIT."""
        ends = (record.get("deadline_at", math.inf) if self.deadline else
                record.get("submitted", math.inf) + self.arm["budget_s"])
        return ends - self.arm["reserve_s"]

    def check_gate(self):
        active = queued = 0
        holders, waiting = set(), []
        bounded = self.arm["limit"] is not None
        rejected = full = False
        ended = {record["request"]: self.time_ended(record) for record in self.requests}
        for event in self.events:
            kind, name = event["event"], event["request"]
            left = ended.get(name, event["t"]) - event["t"]
            if kind in ("admit", "enqueue", "handoff") and left < -ROUNDED_S:
                self.find("gate-expired-admission", f"{kind} of {name} {-left:.6f} s after its time")
            if kind in ("expire", "late") and left > EARLY_SLACK_S:
                self.find("gate-early-expiry", f"{kind} of {name} {left:.3f} s before the end of its time")
            if bounded and kind == "reject":
                rejected = True
                over = [other for other in waiting if ended.get(other, math.inf) < event["t"] - ROUNDED_S]
                if (active, queued) != (self.arm["limit"], self.arm["queue_limit"]) or over:
                    self.find("gate-early-reject", f"{name} rejected at {active}/{queued} at {event['t']}, the time of "
                                                   f"{over} had ended")
            if bounded and kind == "admit" and queued > 0:
                self.find("gate-overtake", f"{name} admitted while {queued} waited at {event['t']}")
            if kind == "admit":
                active += 1
                holders.add(name)
            elif kind == "enqueue":
                queued += 1
                waiting.append(name)
            elif kind == "handoff":
                holders.discard(event.get("released"))
                if not waiting or waiting[0] != name:
                    self.find("gate-log", f"handoff to {name} out of order")
                else:
                    waiting.pop(0)
                queued -= 1
                holders.add(name)
            elif kind == "expire":
                if name in waiting:
                    waiting.remove(name)
                queued -= 1
            elif kind == "leave":
                holders.discard(name)
                active -= 1
            elif kind not in ("reject", "late"):
                self.find("gate-log", f"unknown event {kind}")
            if (active, queued) != (event["active"], event["queued"]) or active != len(holders):
                self.find("gate-log", f"event {kind} {name}: counts {event['active']}/{event['queued']}, "
                                      f"replayed {active}/{queued}")
                active, queued = event["active"], event["queued"]
            if active > self.limit:
                self.find("gate-over-limit", f"{active} active > {self.limit} at {event['t']}")
            if self.arm["limit"] is not None and queued > self.arm["queue_limit"]:
                self.find("gate-over-queue", f"{queued} queued > {self.arm['queue_limit']}")
            if bounded and (active, queued) == (self.arm["limit"], self.arm["queue_limit"]):
                full = True
        if bounded and self.base in ("paused", "slow-over") and not (rejected and full):
            self.find("gate-bound-unreached", f"queue full {full}, rejection {rejected}")
        if active or queued:
            self.find("gate-log", f"{active} active and {queued} queued at the end")
        if [e["t"] for e in self.events] != sorted(e["t"] for e in self.events):
            self.find("gate-log", "event times go backwards")
        admitted = {e["request"] for e in self.events if e["event"] in ("admit", "handoff")}
        for record in self.requests:
            if "gate" in record and (record["gate"] == "admitted") != (record["request"] in admitted):
                self.find("gate-log", f"{record['request']}: gate {record['gate']} disagrees with the log")
            if record["outcome"] == "REJECTED" and record["finished"] - record["submitted"] > REJECT_SLACK_S:
                self.find("gate-late-reject", f"{record['request']} rejected "
                                              f"{record['finished'] - record['submitted']:.3f} s after it arrived")

    # --- C3: what the standby saw ----------------------------------------------------------
    def reader_owner(self, pid, t):
        return next((r for r in self.by_reader_pid.get(pid, ())
                     if r["opened"] - LINGER_S <= t <= r.get("closed", r["finished"]) + LINGER_S), None)

    def check_server_bound(self):
        stall = self.stall_window()
        seen = 0
        for sample in self.reader:
            if len(sample["waiting"]) > self.limit:
                self.find("server-waits-over-limit", f"{len(sample['waiting'])} waits > {self.limit} at {sample['t']}")
            connected = 0
            for pid in sample["pids"]:
                owner = self.reader_owner(pid, sample["t"])
                if owner is None:
                    self.find("reader-backend-unattributed", f"pid {pid} at {sample['t']}")
                elif sample["t"] <= owner.get("closed", owner["finished"]):
                    connected += 1
            if connected > self.limit:
                self.find("server-backends-over-limit", f"{connected} connected reads > {self.limit} at {sample['t']}")
            if stall and stall[0] + 1.0 <= sample["t"] <= stall[1]:
                seen = max(seen, len(sample["waiting"]))
        if self.arm["stall"] == "pause" and stall and self.arm["limit"] is not None and seen < self.limit:
            self.find("server-waits-unseen", f"at most {seen} waits seen during the pause, limit {self.limit}")
        if self.arm["stall"] == "delay" and not any(s["waiting"] for s in self.reader):
            self.find("server-waits-unseen", "no wait seen while replay was delayed")
        if self.base == "slow-over" and seen < self.limit:
            self.find("server-waits-unseen", f"at most {seen} waits seen above capacity, limit {self.limit}")

    # --- C4: the budget --------------------------------------------------------------------
    def check_budget(self):
        arm = self.arm
        if self.deadline:
            self.check_deadline()
            return
        for record in self.requests:
            if "submitted" not in record:
                continue
            spent = record["finished"] - record["submitted"]
            if spent > arm["budget_s"] + BUDGET_SLACK_S:
                self.find("budget-overrun", f"{record['request']} ended {spent:.3f} s after it reached the gate")
            if "wait_ms" in record:
                left = (record["submitted"] + arm["budget_s"] - arm["reserve_s"] - record["decided"]) * 1000
                if abs(record["wait_ms"] - left) > CHARGE_SLACK_MS:
                    self.find("budget-not-charged", f"{record['request']} waited up to {record['wait_ms']} ms, "
                                                    f"{left:.0f} ms of budget were left")

    def check_deadline(self):
        """TXA-57: the client's deadline bounds every answer and every WAIT."""
        for record in self.requests:
            ended = record.get("finished", record.get("writer_closed"))
            if "deadline_at" not in record or ended is None:
                self.find("budget-overrun", f"{record['request']}: no deadline or no end")
                continue
            begun = record["deadline_at"] - self.arm["budget_s"]
            if not record["started"] - ANCHOR_SLACK_S <= begun <= record.get("writer_opened", -1) + ANCHOR_SLACK_S:
                self.find("deadline-start", f"{record['request']}: the deadline started at {begun:.6f}, "
                                            f"the request at {record['started']}")
            if ended - record["deadline_at"] > HARD_GRACE_S + BUDGET_SLACK_S:
                self.find("budget-overrun", f"{record['request']} ended {ended - record['deadline_at']:.3f} s "
                                            f"after its deadline")
            if record["outcome"] == "SATISFIED" and record.get("released", ended) > record["deadline_at"]:
                self.find("satisfied-after-deadline", f"{record['request']} released "
                                                      f"{record.get('released', ended) - record['deadline_at']:.3f} s "
                                                      f"after its deadline")
            for entry in record.get("read_trace") or []:
                if entry.get("phase") != "wait_started":
                    continue
                left = (record["deadline_at"] - self.arm["reserve_s"] - entry["t"]) * 1000
                if entry["timeout_ms"] > record.get("wait_ms", MAX_WAIT_MS) or \
                        abs(entry["timeout_ms"] - left) > CHARGE_SLACK_MS:
                    self.find("budget-not-charged", f"{record['request']} waited up to {entry['timeout_ms']} ms, "
                                                    f"{left:.0f} ms of its deadline were left")

    # --- C5: writer resources --------------------------------------------------------------
    def check_writer(self):
        for record in self.requests:
            if "submitted" in record and record["writer_closed"] > record["submitted"]:
                self.find("writer-held", f"{record['request']} kept the writer until {record['writer_closed']}, "
                                         f"read from {record['submitted']}")
        for sample in self.writer:
            for pid in sample["pids"]:
                owner = next((r for r in self.by_writer_pid.get(pid, ())
                              if r["writer_opened"] - LINGER_S <= sample["t"] <= r["writer_closed"] + LINGER_S), None)
                if owner is None:
                    self.find("writer-backend-unattributed", f"pid {pid} at {sample['t']}")
                elif sample["t"] > owner.get("captured", owner["writer_closed"]) + LINGER_S:
                    self.find("writer-backend-beyond-capture",
                              f"{owner['request']}: writer backend {pid} still there at {sample['t']}")

    # --- C6: one reader connection per read ------------------------------------------------
    def check_exclusive(self):
        intervals = {}
        for record in self.requests:
            if "opened" not in record:
                continue
            pid = record["reader_pid"]
            for entry in record.get("read_trace") or []:
                observation = entry.get("observation")
                if isinstance(observation, dict) and observation.get("backend") != pid:
                    self.find("exclusive", f"{record['request']}: observation from backend "
                                           f"{observation.get('backend')}, connection {pid}")
            interval = (record["opened"], record.get("closed", record["finished"]))
            for other in intervals.get(pid, []):
                if interval[0] < other[1] and other[0] < interval[1]:
                    self.find("exclusive", f"{record['request']}: backend {pid} served two reads at once")
            intervals.setdefault(pid, []).append(interval)

    # --- C7: zero false SATISFIED ----------------------------------------------------------
    def check_satisfied(self):
        for record in self.requests:
            if record["outcome"] != "SATISFIED":
                continue
            name = record["request"]
            snapshot = phase(record, "snapshot") or phase(record, "application_snapshot")
            for code, detail in own_write_findings(record, record.get("read_trace"), record.get("effects") or [],
                                                   record.get("xid")):
                self.find(code, f"{name}: {detail}")
            if snapshot is None:
                continue
            end = self.commit_end(record)
            if end is None:
                self.find("false-satisfied", f"{name}: no COMMIT record for XID {record.get('xid')}")
                continue
            replay = self.replay_after(snapshot["t"], snapshot.get("stamp"))
            if replay is None:
                self.find("replay-unsampled", f"{name}: no standby sample after the snapshot")
            elif replay < end:
                self.find("false-satisfied", f"{name}: replay after the snapshot did not cover the COMMIT")
            # The client's last observation before it releases the result.
            release = phase(record, "replay", stage="release")
            observation = (release or {}).get("observation") or {}
            if (observation.get("completed_tli"), observation.get("endpoint")) != (
                    self.origin["timeline"], self.meta.get("reader", "reader")):
                self.find("false-satisfied", f"{name}: released from {observation.get('endpoint')} "
                                             f"on timeline {observation.get('completed_tli')}")

    def check_core(self):
        """The result follows from the cycle, and the state of the write from its steps and the writer."""
        for record in self.requests:
            found, effects = [], record.get("effects") or []
            if "write" in record:
                write = dict(record["write"], outcome=record["capture"], token=record["token"],
                             request=record["request"])
                found += write_findings(write, record.get("write_trace"), effects, backend=record["writer_pid"],
                                        timed=self.deadline)
                if record["capture"] == "EXACT":
                    found += record_findings(record["token"], *self.commit_record(record))
                    found += origin_findings(record["token"], **self.origin)
                if self.deadline:
                    found += timing_findings(write, record["captured"], record["deadline_at"], BUDGET_SLACK_S,
                                             self.arm["reserve_s"])
            elif "writer_pid" in record:
                found.append(("no-state", "a write in an open session has no result"))
            if "write" not in record and effects:
                found.append(("state-untrue", f"a write without a result left {len(effects)} rows"))
            if "submitted" in record and record["outcome"] is not None and not self.deadline and \
                    record.get("gate") != "admitted":
                # The gate of the harness refused this read, so the client has no result of it.
                if record["core"] is not None or "reader_pid" in record:
                    found.append(("no-decision", f"a read that the gate left out: {record.get('gate')}"))
            elif "submitted" in record and record["outcome"] is not None:
                # Without a session there was no cycle, and so no steps.
                steps = record.get("read_trace") if "reader_pid" in record else []
                found += read_findings(record, steps, backend=record.get("reader_pid"), timed=self.deadline,
                                       early=self.early(record))
                if self.deadline:
                    found += timing_findings(record, record["finished"], record["deadline_at"], BUDGET_SLACK_S,
                                             self.arm["reserve_s"])
            for code, detail in found:
                self.find(code, f"{record['request']}: {detail}")

    # --- C8: outcomes ----------------------------------------------------------------------
    def check_outcomes(self):
        for record in self.requests:
            outcome = record["outcome"]
            if outcome in BOUNDED_OUTCOMES or outcome in ("NO_TOKEN", "HARNESS_ERROR", None):
                continue
            if outcome == "AUTHORITY_UNKNOWN" and SLOT_REFUSAL.search(record.get("cause") or ""):
                self.find("refused-connections", f"{record['request']}: {record['cause'][:120]}")
            else:
                self.find("outcome", f"{record['request']}: {outcome} {record.get('cause') or ''}"[:200])

    # --- C9: the standby's other clients ---------------------------------------------------
    def check_bystander(self):
        if not self.bystander:
            self.find("bystander", "no bystander probes")
        for probe in self.bystander:
            if not probe.get("ok"):
                self.find("bystander", f"at {probe['t']}: {probe.get('error')}")

    # --- C10: the stall and the recovery after it ------------------------------------------
    def stall_window(self):
        if self.arm["stall"] == "pause":
            if "pause" not in self.marks or "resume" not in self.marks:
                return None
            return self.marks["pause"]["confirmed"], self.marks["resume"]["requested"]
        return 0.0, self.meta["ended"]

    def check_stall(self):
        arm = self.arm
        if arm["stall"] == "pause":
            for event, planned in (("pause", arm["stall_from_s"]), ("resume", arm["stall_to_s"])):
                mark = self.marks.get(event)
                if mark is None or not (planned - 0.01 <= mark["requested"] <= planned + MARK_SLACK_S) or \
                        mark["confirmed"] - mark["requested"] > MARK_SLACK_S:
                    self.find("stall-marks", f"{event}: {mark}")
            window = self.stall_window()
            if window is None:
                return
            paused, resumed = window
            for record in self.requests:
                if "submitted" not in record:
                    continue
                if record["submitted"] < arm["stall_from_s"] - RECOVERY_S or record["submitted"] >= resumed + RECOVERY_S:
                    if record["outcome"] != "SATISFIED":
                        self.find("recovery", f"{record['request']} at {record['submitted']}: {record['outcome']}")
                if (record["outcome"] == "SATISFIED" and record.get("captured", -1) > paused and
                        record["finished"] < resumed):
                    self.find("stall-not-effective", f"{record['request']} was satisfied during the pause")
            for sample in self.reader:
                if paused + 0.2 <= sample["t"] <= resumed - 0.2 and sample["pause"] != "paused":
                    self.find("stall-not-effective", f"replay {sample['pause']} at {sample['t']}")
        else:
            # The standby applies a COMMIT no sooner than D after it, so no read of that commit can
            # be satisfied sooner.  Time in the queue overlaps the delay, so WAIT alone may be short.
            delay = arm["delay_ms"] / 1000
            satisfied = [r for r in self.requests if r["outcome"] == "SATISFIED"]
            if not satisfied:
                self.find("stall-not-effective", "no read was satisfied while replay was delayed")
            for record in satisfied:
                if record["finished"] - record["captured"] < 0.5 * delay:
                    self.find("stall-not-effective", f"{record['request']} satisfied "
                                                     f"{record['finished'] - record['captured']:.3f} s after its commit")
            if self.base == "slow-under":
                for record in self.requests:
                    if record["outcome"] != "SATISFIED":
                        self.find("recovery", f"{record['request']} under capacity: {record['outcome']}")
            elif not any(r["outcome"] in ("REJECTED", "QUEUE_TIMEOUT", "BUDGET_EXHAUSTED") or r.get("gate") == "expired"
                         for r in self.requests):
                self.find("overload-not-reached", "no request was turned away above capacity")

    # --- C11: waits end when replay covers the target --------------------------------------
    def check_wakeups(self):
        for record in self.requests:
            if record["outcome"] != "TIMEOUT":
                continue
            finished = phase(record, "wait_finished")
            if finished is None and self.deadline:
                continue  # the deadline ended the read in the queue, before its WAIT or during it
            end = self.commit_end(record)
            if finished is None or end is None:
                self.find("missed-wakeup", f"{record['request']}: no wait or COMMIT record")
                continue
            covered = self.first_cover(end)
            if covered is not None and covered < finished["t"] - WAKEUP_SLACK_S:
                self.find("missed-wakeup", f"{record['request']}: replay covered it at {covered}, "
                                           f"the wait timed out at {finished['t']}")

    # --- C12: server logs ------------------------------------------------------------------
    def check_logs(self):
        for node, text in self.logs.items():
            for line in text.splitlines():
                if SEVERE.search(line):
                    code = "server-log"
                    self.find(code, f"{node}: {line[:200]}")
                    if self.arm["name"] == "no-gate" and not SLOT_REFUSAL.search(line):
                        self.find("server-log-other", f"{node}: {line[:200]}")

    # --- C13: settings ---------------------------------------------------------------------
    def check_settings(self):
        for when in ("settings_before", "settings_after"):
            for node, rows in self.meta[when].items():
                values = {name: setting for name, setting, _unit in rows}
                expected = dict(EXPECTED_SETTINGS[node])
                if node == "reader":
                    delay = self.arm["delay_ms"] if when == "settings_before" else 0
                    expected["recovery_min_apply_delay"] = str(delay)
                for name, setting in expected.items():
                    if values.get(name) != setting:
                        self.find("settings", f"{when} {node} {name} = {values.get(name)}, expected {setting}")

    def run(self):
        for check in (self.check_harness, self.check_schedule, self.check_gate, self.check_server_bound,
                      self.check_budget, self.check_writer, self.check_exclusive, self.check_satisfied,
                      self.check_core,
                      self.check_outcomes, self.check_bystander, self.check_stall, self.check_wakeups,
                      self.check_logs, self.check_settings):
            check()
        return self.findings

    def summary(self):
        counts = {}
        for record in self.requests:
            counts[record["outcome"]] = counts.get(record["outcome"], 0) + 1
        queued = [r["queued_s"] for r in self.requests if "queued_s" in r]
        spent = [r["finished"] - r["submitted"] for r in self.requests if "submitted" in r]
        # The budget starts at the gate; this is the whole time from the arrival to the answer.
        total = [r["finished"] - r["scheduled"] for r in self.requests if "finished" in r]
        captures = [r["captured"] - r["writer_opened"] for r in self.requests if "captured" in r]
        late = [r["finished"] - r["deadline_at"] for r in self.requests if "finished" in r and "deadline_at" in r]
        satisfied = counts.get("SATISFIED", 0)
        return dict(
            arrivals=len(self.requests), outcomes=counts,
            gate_max_active=max((e["active"] for e in self.events), default=0),
            gate_max_queued=max((e["queued"] for e in self.events), default=0),
            server_max_waits=max((len(s["waiting"]) for s in self.reader), default=0),
            server_max_reader_backends=max((len(s["pids"]) for s in self.reader), default=0),
            server_max_writer_backends=max((len(s["pids"]) for s in self.writer), default=0),
            server_max_reader_clients=max((s["clients"] for s in self.reader), default=0),
            queue_wait_s=dict(p50=quantile(queued, 0.5), p95=quantile(queued, 0.95), max=max(queued, default=None)),
            arrival_to_answer_s=dict(p50=quantile(total, 0.5), p99=quantile(total, 0.99), max=max(total, default=None)),
            gate_to_answer_s=dict(p50=quantile(spent, 0.5), p95=quantile(spent, 0.95), max=max(spent, default=None)),
            capture_s=dict(p50=quantile(captures, 0.5), p99=quantile(captures, 0.99)),
            satisfied_per_s=round(satisfied / self.arm["duration_s"], 3),
            after_deadline_s=(dict(p50=quantile(late, 0.5), p99=quantile(late, 0.99), max=max(late, default=None))
                              if self.deadline else None),
            capacity_per_s=(round((self.arm["limit"] + self.arm["queue_limit"]) / (self.arm["delay_ms"] / 1000), 3)
                            if self.arm["stall"] == "delay" and self.arm["limit"] else None),
            bystander=dict(ok=sum(1 for p in self.bystander if p.get("ok")), total=len(self.bystander)),
            series=self.series())

    def series(self):
        """Per second: arrivals, the gate's peaks, the servers' peaks and the answers by outcome."""
        bins = {}

        def at(t):
            return bins.setdefault(int(t), dict(arrivals=0, active=0, queued=0, waits=0, reader=0, writer=0,
                                                 bystander_failed=0, answers={}))
        for record in self.requests:
            at(record["scheduled"])["arrivals"] += 1
            answer = at(record.get("finished", record["started"]))["answers"]
            answer[record["outcome"]] = answer.get(record["outcome"], 0) + 1
        for event in self.events:
            entry = at(event["t"])
            entry["active"] = max(entry["active"], event["active"])
            entry["queued"] = max(entry["queued"], event["queued"])
        for sample in self.reader:
            entry = at(sample["t"])
            entry["waits"] = max(entry["waits"], len(sample["waiting"]))
            entry["reader"] = max(entry["reader"], len(sample["pids"]))
        for sample in self.writer:
            entry = at(sample["t"])
            entry["writer"] = max(entry["writer"], len(sample["pids"]))
        for probe in self.bystander:
            if not probe.get("ok"):
                at(probe["t"])["bystander_failed"] += 1
        return [dict(second=second, **bins[second]) for second in sorted(bins)]


def judge(arm, findings):
    """The problems of one arm: any finding of a bounded arm, or a control that fails the wrong way."""
    codes = {code for code, _ in findings}
    if arm["role"] == "bounded":
        return [f"{code}: {detail}" for code, detail in findings]
    expected = CONTROL_FAILURES[arm["name"]]
    problems = [f"control did not fail {code}" for code in sorted(expected - codes)]
    problems += [f"{code}: {detail}" for code, detail in findings if code not in expected]
    return problems


def paired_arrivals(metas):
    """Problems of the comparison: each "unbounded" arm must get the arrivals of the "paused"
    arm of its repetition and differ from it only in the limits."""
    by_tag = {meta["tag"]: meta for meta in metas}
    problems = []
    for meta in metas:
        if meta["arm"]["name"] not in ("unbounded", "deadline-unbounded"):
            continue
        partner = by_tag.get(f"r{meta['repetition']}-{meta['arm']['name'].replace('unbounded', 'paused')}")
        if partner is None:
            problems.append(f"{meta['tag']} has no paused arm to compare with")
            continue
        if (meta["schedule_sha"], meta.get("arrivals")) != (partner["schedule_sha"], partner.get("arrivals")):
            problems.append(f"{meta['tag']} arrivals differ from {partner['tag']}")
        kept = [{key: value for key, value in arm.items() if key not in PAIR_MAY_DIFFER}
                for arm in (meta["arm"], partner["arm"])]
        if kept[0] != kept[1]:
            problems.append(f"{meta['tag']} differs from {partner['tag']} in more than the limits")
    return problems


def comparison(arms):
    """The paused arm and the arm without limits side by side, per repetition."""
    pairs = {}
    for tag, summary in arms.items():
        repetition, _, name = tag.partition("-")
        if name in ("paused", "unbounded", "deadline-paused", "deadline-unbounded"):
            pairs.setdefault(repetition, {})[name] = {key: summary[key] for key in COMPARED if key in summary}
    return pairs


def audit(path):
    root = Path(path)
    plan = json.loads((root / "o2-plan.json").read_text())
    reference_limit = next((arm["limit"] for arm in plan["plan"] if arm["name"] in ("paused", "deadline-paused")), 8)
    metas = read_jsonl(root / "o2-arms.jsonl") if (root / "o2-arms.jsonl").exists() else []
    gates = {g["tag"]: g["events"] for g in read_jsonl(root / "o2-gate.jsonl")} if metas else {}
    samples = {s["tag"]: s for s in read_jsonl(root / "o2-samples.jsonl")} if metas else {}
    commits = {c["tag"]: c["commits"] for c in read_jsonl(root / "o2-commits.jsonl")} if metas else {}
    requests = {}
    if metas:
        for record in read_jsonl(root / "o2-requests.jsonl"):
            requests.setdefault(record["tag"], []).append(record)
    # The declaration never changes in this suite.
    declared, = read_jsonl(root / "authority.jsonl")
    origin = dict(system=declared["system"], database=declared["database"], timeline=declared["timeline"],
                  ancestry=ancestry_digest(declared["forks"]))
    logs = {node: (root / f"{node}.log").read_bytes() if (root / f"{node}.log").exists() else b""
            for node in ("writer", "reader")}
    expected = [f"r{repetition}-{arm['name']}" for repetition in range(1, plan["repeat"] + 1)
                for arm in plan["plan"]]
    problems = [] if plan.get("caller") in CALLERS else [f"unknown caller {plan.get('caller')}"]
    if [meta["tag"] for meta in metas] != expected:
        problems.append(f"arms run {[meta['tag'] for meta in metas]}, planned {expected}")
    summary = dict(arms={}, caller=plan.get("caller"))
    for meta in metas:
        tag = meta["tag"]
        arm_logs = {node: logs[node][meta["logs_before"][node]:meta["logs_after"][node]].decode(errors="replace")
                    for node in logs}
        arm = Arm(meta, gates.get(tag, []), samples.get(tag, dict(samples=[], bystander=[])),
                  commits.get(tag, []), requests.get(tag, []), arm_logs, origin, reference_limit)
        findings = arm.run()
        arm_problems = judge(meta["arm"], findings)
        problems += [f"{tag} {problem}" for problem in arm_problems]
        summary["arms"][tag] = dict(arm.summary(), role=meta["arm"]["role"],
                                    findings=sorted({code for code, _ in findings}),
                                    problems=len(arm_problems))
    problems += paired_arrivals(metas)
    summary["comparison"] = comparison(summary["arms"])
    summary["result"] = ("FAIL" if problems or not metas else
                         "PASS" if complete(arm["name"] for arm in plan["plan"]) else "PARTIAL")
    summary["problems"] = len(problems)
    return summary, problems


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    try:
        summary, problems = audit(args.root)
    except (OSError, ValueError, KeyError) as error:
        print(json.dumps(dict(error=f"{type(error).__name__}: {error}")))
        raise SystemExit(2)
    print(json.dumps(dict(summary, problem_list=problems), sort_keys=True))
    raise SystemExit(0 if summary["result"] == "PASS" else 1)


if __name__ == "__main__":
    main()
