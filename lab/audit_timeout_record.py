"""Independent audit of the TXA-28 laboratory (scenario O3).

The audit reads only the evidence directory.  It classifies every case from the
observer's own samples (superuser connections, writer first), not from the record,
and checks that the record agrees, that its positions lie between the observer's
samples, that the outcome is the same with and without diagnostics, and, from the
server logs, that diagnostics ran only their own read-only statements on their own
connections and never between a COMMIT and its take.  One run goes through one caller of
the client, the receipt workload or the application profile; the result of every read has
to follow from the outcome of the cycle, which ran on the backend that the run names, and
the state of every write has to agree with what the writer holds (audit_core.py).  Every
write of this suite has to be EXACT, so the run keeps no steps of it.

Incomplete evidence or a condition the lab did not hold is BLOCKED; evidence that
contradicts the contract is FAIL.  An unexpected outcome or record class counts against
the client only when the observer saw the planned condition hold.  A SATISFIED read of a
target that the standby had not replayed after the read fails whatever the condition.
"""

import json
import re
from datetime import datetime, timezone
from pathlib import Path

import timeout_record
from audit_core import (UNTRACED, origin_findings, own_write_findings, read_findings, record_findings, token_fields,
                        write_findings)
from lineage import ancestry_digest

APPLICATION = "txa28-diagnostics"
CLIENT_APPLICATION = "txa4-direct"
# The write of each caller as the server logs it.
WRITES = {"receipt": "SELECT txanchor.capture_write(", "application": "INSERT INTO txa23.orders("}

# The plan: the class the lab induces, the class each diagnostics arm must record and
# the arms that run.  "broken" diagnostics cannot log in; "off" has no diagnostics.
PLAN = {
    "c1-not-flushed": dict(design="NOT_FLUSHED", target="lsn",
                           expected=dict(monitor="NOT_FLUSHED", basic="NOT_FLUSHED")),
    "c2a-detached": dict(design="NOT_SENT", expected=dict(monitor="NOT_SENT", basic="NOT_SENT", off=None)),
    "c2b-sender-blocked": dict(design="NOT_SENT", expected=dict(monitor="NOT_SENT", basic="NOT_RECEIVED", off=None)),
    "c2c-in-flight": dict(design="NOT_RECEIVED", expected=dict(monitor="NOT_RECEIVED", basic="NOT_RECEIVED",
                                                                off=None)),
    "c3a-replay-paused": dict(design="NOT_REPLAYED", expected=dict(monitor="NOT_REPLAYED", basic="NOT_REPLAYED",
                                                                    off=None)),
    "c3b-apply-delay": dict(design="NOT_REPLAYED", expected=dict(monitor="NOT_REPLAYED", basic="NOT_REPLAYED",
                                                                  off=None)),
    "c4-replayed": dict(design="REPLAYED", at_timeout="NOT_REPLAYED",
                        expected=dict(monitor="REPLAYED", basic="REPLAYED", off=None)),
    "c5-no-diagnostic-login": dict(design="NOT_REPLAYED", expected=dict(broken="INCOMPLETE")),
    "p-no-stall": dict(design=None, outcome="SATISFIED", expected=dict(monitor=None, off=None)),
}
PRIVILEGES = dict(monitor="monitor", basic="basic", broken=None)
CHECKS = ("evidence", "settings", "outcomes", "same_outcome", "records", "record_valid", "condition",
          "record_class", "privileges", "bounds", "exact_target_flushed", "content", "statements",
          "separate_sessions", "commit_take", "off_silent", "writes", "core")

LINE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}) UTC \[(\d+)\] \[([^\]]*)\] ([A-Z]+):  (.*)$")


def lsn(text):
    return None if text is None else timeout_record.parse_lsn(text)


def stamp(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)


def observed_class(observation, target):
    """The stage of the target in one observer sample: writer, then standby."""
    if lsn(observation["flush"]) < target:
        return "NOT_FLUSHED"
    replay, received = lsn(observation["replay"]), lsn(observation["received"])
    if replay is not None and replay >= target:
        return "REPLAYED"
    if received is not None and received >= target:
        return "NOT_REPLAYED"
    senders = observation["walsenders"]
    if len(senders) != 1 or lsn(senders[0][1]) is None or lsn(senders[0][1]) < target:
        return "NOT_SENT"
    return "NOT_RECEIVED"


def statements(path):
    """Logged statements: time, pid, application name and text."""
    entries = []
    if not path.is_file():
        return None
    for line in path.read_text(errors="replace").splitlines():
        match = LINE.match(line)
        if match:
            at = datetime.strptime(match[1], "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)
            entries.append(dict(at=at, pid=int(match[2]), app=match[3], level=match[4], text=match[5]))
        elif entries:
            entries[-1]["text"] += "\n" + line
    return [dict(entry, text=entry["text"][len("statement: "):]) for entry in entries
            if entry["level"] == "LOG" and entry["text"].startswith("statement: ")]


def _normal(text):
    return " ".join(text.split())


def templates(sql):
    """Regular expressions for the logged form of the diagnostic statements."""
    patterns = []
    for text in sql.values():
        pattern = re.escape(_normal(text)).replace("%s", "'[^']*'")
        patterns.append(re.compile(pattern))
    return patterns


def _load_jsonl(path):
    if not path.is_file():
        return None
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


class Audit:
    def __init__(self, root, secrets=()):
        self.root = Path(root)
        self.secrets = [value for value in secrets if value]
        self.checks = {name: dict(status="PASS", problems=[]) for name in CHECKS}

    def problem(self, check, status, detail):
        entry = self.checks[check]
        entry["problems"].append(detail)
        if status == "FAIL" or entry["status"] == "PASS":
            entry["status"] = status

    def run(self):
        plan = self._json("plan.json")
        runs = _load_jsonl(self.root / "runs.jsonl")
        records = _load_jsonl(self.root / "records.jsonl") or []
        settings = _load_jsonl(self.root / "settings.jsonl")
        sql = self._json("diagnostic-sql.json")
        declared = _load_jsonl(self.root / "authority.jsonl")
        logs = {node: statements(self.root / f"{node}.log") for node in ("writer", "reader")}
        # The declaration never changes in this suite.
        if None in (plan, runs, settings, sql, declared, *logs.values()) or len(declared) != 1:
            self.problem("evidence", "BLOCKED", "missing plan, runs, settings, diagnostic statements, logs or the one "
                                                "declaration")
            return self.result(plan, runs or [], records)
        declaration, = declared
        self.origin = dict(system=declaration["system"], database=declaration["database"],
                           timeline=declaration["timeline"], ancestry=ancestry_digest(declaration["forks"]))
        self.write = WRITES.get(plan.get("caller"))
        if self.write is None:
            self.problem("evidence", "FAIL", f"unknown caller {plan.get('caller')}")
            return self.result(plan, runs, records)
        self.check_plan(plan, runs)
        self.check_settings(settings)
        by_request = {}
        for rec in records:
            by_request.setdefault(rec.get("request"), []).append(rec)
        outcomes = {}
        for run in runs:
            self.check_run(run, by_request.get(run["request"], []), outcomes)
        known = {run["request"] for run in runs}
        for request in sorted(set(by_request) - known):
            self.problem("records", "FAIL", f"record for an unknown request {request}")
        for (case, rep), seen in sorted(outcomes.items()):
            if len(set(seen.values())) > 1:
                self.problem("same_outcome", "FAIL", f"{case} repetition {rep}: outcomes differ by arm {seen}")
        self.check_content(runs, records)
        self.check_logs(runs, logs, sql)
        return self.result(plan, runs, records)

    def _json(self, name):
        path = self.root / name
        return json.loads(path.read_text()) if path.is_file() else None

    def check_plan(self, plan, runs):
        seen = {(run["case"], run["arm"], run["rep"]) for run in runs}
        for case in plan["cases"]:
            if case not in PLAN:
                self.problem("evidence", "FAIL", f"unknown case {case}")
                continue
            for arm in PLAN[case]["expected"]:
                for rep in range(1, plan["repeat"] + 1):
                    if (case, arm, rep) not in seen:
                        self.problem("evidence", "BLOCKED", f"missing run {case}/{arm}/{rep}")
        if sorted(plan["cases"]) != sorted(PLAN):
            self.problem("evidence", "BLOCKED", "the run did not cover the whole plan")

    def check_settings(self, settings):
        values = {(entry["node"], entry["name"]): entry["setting"] for entry in settings}
        required = {("writer", "log_statement"): "all", ("reader", "log_statement"): "all",
                    ("writer", "wal_writer_delay"): "10000", ("reader", "wal_receiver_status_interval"): "1"}
        for key, setting in required.items():
            if values.get(key) != setting:
                self.problem("settings", "BLOCKED", f"{key[0]} {key[1]} is {values.get(key)!r}, not {setting!r}")

    def check_run(self, run, recs, outcomes):
        case, arm, label = run["case"], run["arm"], f"{run['case']}/{run['arm']}/{run['rep']}"
        plan = PLAN[case]
        observations = {item["label"]: item for item in run.get("observations", [])}
        before, timeout = observations.get("before_read"), observations.get("at_timeout")
        pre, post = observations.get("pre_sample", timeout), observations.get("post_sample")
        target = lsn(run["target"]["lsn"])
        held = case == "p-no-stall" or self.check_condition(label, plan, target, before, timeout, pre, post)
        # Only an outcome under the condition the lab planned says anything about the client.
        status = "FAIL" if held else "BLOCKED"
        expected_outcome = plan.get("outcome", "TIMEOUT")
        if run["outcome"] != expected_outcome:
            self.problem("outcomes", status, f"{label}: outcome {run['outcome']}, expected {expected_outcome}")
        replayed = lsn(post["replay"]) if post is not None else None
        if run["outcome"] == "SATISFIED" and replayed is not None and replayed < target:
            # Replay only grows: the read cannot have seen a commit replayed after it.
            self.problem("outcomes", "FAIL", f"{label}: SATISFIED, but the standby replayed the target only later")
        if case != "p-no-stall" and run.get("wait_status") != "timeout":
            self.problem("outcomes", status, f"{label}: the wait ended with {run.get('wait_status')!r}")
        if plan.get("target") != "lsn":
            self.check_core(label, run)
            if held:
                outcomes.setdefault((case, run["rep"]), {})[arm] = run["outcome"]
        # A record is due for a read that timed out with diagnostics on, and for nothing else.
        due = arm != "off" and case != "p-no-stall" and run["outcome"] == "TIMEOUT"
        stats = run.get("stats")
        if arm != "off" and not isinstance(stats, dict):
            self.problem("evidence", "BLOCKED", f"{label}: the run does not say how its diagnostics went")
        if not due and recs:
            self.problem("records", "FAIL", f"{label}: {len(recs)} record(s) without a timeout to diagnose")
        elif due and len(recs) != 1:
            self.problem("records", "FAIL", f"{label}: {len(recs)} records, expected one")
        if stats and (stats.get("skipped") or stats.get("failed")):
            self.problem("records", "FAIL", f"{label}: diagnostics skipped or failed {stats}")
        if case == "p-no-stall" or timeout is None or post is None:
            return
        if run["target"]["kind"] == "exact" and lsn(timeout["flush"]) < target:
            self.problem("exact_target_flushed", "FAIL", f"{label}: a token's commit was not flushed on the writer")
        if not due or len(recs) != 1:
            return
        rec = recs[0]
        problems = timeout_record.validate_record(rec)
        if problems:
            self.problem("record_valid", "FAIL", f"{label}: {problems}")
            return
        expected = plan["expected"][arm]
        if rec["classification"]["class"] != expected:
            self.problem("record_class", status,
                         f"{label}: recorded {rec['classification']['class']}, expected {expected}")
        if rec["target"]["lsn"] != run["target"]["lsn"] or rec["target"]["kind"] != run["target"]["kind"]:
            self.problem("record_class", "FAIL", f"{label}: record target differs from the run's target")
        if run.get("token_sha256") != rec["target"]["token_sha256"]:
            self.problem("record_class", "FAIL", f"{label}: token fingerprint differs")
        privileges = {sample["privileges"] for sample in rec["samples"]}
        if privileges != {PRIVILEGES[arm]}:
            self.problem("privileges", "FAIL", f"{label}: sample privileges {sorted(map(str, privileges))}")
        self.check_bounds(label, run, rec, pre, post)

    def check_core(self, label, run):
        """The result follows from the cycle, and the row that went out is the request's own."""
        found = (read_findings(run, run["trace"], backend=run["reader_pid"]) +
                 write_findings(dict(run["write"], request=run["request"]), UNTRACED, run["effects"],
                                state="COMMITTED"))
        if run["outcome"] == "SATISFIED":
            found += own_write_findings(run, run["trace"], run["effects"], run["xid"])
        token = run["token"]
        if token != run["write"]["token"] or token_fields(token)[2:] != (str(run["xid"]), run["request"]) or \
                timeout_record.fingerprint(token) != run["token_sha256"]:
            found.append(("token-differs", f"the read did not depend on its own write: {token}"))
        commit = run["commit"] or dict(start_lsn=None, end_lsn=None)
        found += record_findings(token, lsn(commit["start_lsn"]), lsn(commit["end_lsn"]))
        found += origin_findings(token, **self.origin)
        if lsn(run["target"]["lsn"]) != lsn(commit["end_lsn"]):
            found.append(("target-differs", f"the read waited for {run['target']['lsn']}, the write ends at {commit}"))
        for code, detail in found:
            self.problem("core", "FAIL", f"{label}: {code}: {detail}")

    def check_condition(self, label, plan, target, before, timeout, pre, post):
        """Whether the observer saw the condition the lab induced; reported when not.

        A read that finished no wait has no sample at the timeout; the samples before and
        after the read stand in for it.  On one timeline and with one walsender the observed
        positions only grow, so a stage seen at both ends held throughout the read."""
        if post is None or (timeout is None and before is None):
            self.problem("condition", "BLOCKED", f"{label}: observer samples missing")
            return False
        at_timeout = plan.get("at_timeout", plan["design"])
        if timeout is None:
            induced = (at_timeout, at_timeout)
            found = (observed_class(before, target), observed_class(post, target))
        else:
            induced = (at_timeout, plan["design"], plan["design"])
            found = (observed_class(timeout, target), observed_class(pre, target), observed_class(post, target))
        if found != induced:
            self.problem("condition", "BLOCKED", f"{label}: observer classes {found}, the lab induced {induced}")
            return False
        return True

    def check_bounds(self, label, run, rec, pre, post):
        def between(name, low, value, high):
            if None in (low, value, high):
                return
            if not low <= value <= high:
                self.problem("bounds", "FAIL", f"{label}: {name} outside the observer's samples")

        samples = {sample["node"]: sample for sample in rec["samples"]}
        writer, standby = samples.get("writer"), samples.get("standby")
        if stamp(rec["ended_at"]) > stamp(pre["started"]):
            self.problem("bounds", "FAIL", f"{label}: the wait ended after the observer's sample")
        for sample in (writer, standby):
            if sample is None:
                continue
            if not stamp(pre["ended"]) <= stamp(sample["started_at"]) <= stamp(sample["ended_at"]) <= stamp(post["started"]):
                self.problem("bounds", "FAIL", f"{label}: {sample['node']} sample outside the observer's samples")
        if run["reader_pid"] != rec["node"]["backend_pid"]:
            self.problem("bounds", "FAIL", f"{label}: record node is not the read session")
        if writer is not None:
            between("writer flush", lsn(pre["flush"]), lsn(writer["flush_lsn"]), lsn(post["flush"]))
            sender = writer.get("walsender")
            if sender and pre["walsenders"] and post["walsenders"]:
                between("sent", lsn(pre["walsenders"][0][1]), lsn(sender["sent_lsn"]), lsn(post["walsenders"][0][1]))
        if standby is not None:
            between("received", lsn(pre["received"]), lsn(standby["receive_lsn"]), lsn(post["received"]))
            between("replay", lsn(pre["replay"]), lsn(standby["replay_lsn"]), lsn(post["replay"]))

    def check_content(self, runs, records):
        forbidden = list(self.secrets)
        for run in runs:
            if not run.get("forbidden"):
                self.problem("evidence", "BLOCKED", f"{run['request']}: the run does not say what its record "
                                                    "must not contain")
            forbidden += [run.get("token"), *(run.get("forbidden") or [])]
        forbidden = sorted({value for value in forbidden if value})
        for rec in records:
            leaked = timeout_record.scan_forbidden(rec, forbidden)
            if leaked:
                self.problem("content", "FAIL", f"{rec.get('request')}: forbidden content in the record")

    def check_logs(self, runs, logs, sql):
        patterns = templates(sql)
        for node, entries in logs.items():
            diagnostic = [entry for entry in entries if entry["app"] == APPLICATION]
            client = {entry["pid"] for entry in entries if entry["app"] == CLIENT_APPLICATION}
            for entry in diagnostic:
                if not any(pattern.fullmatch(_normal(entry["text"])) for pattern in patterns):
                    self.problem("statements", "FAIL", f"{node}: diagnostic statement outside the sampler: "
                                                       f"{_normal(entry['text'])[:80]}")
            shared = client & {entry["pid"] for entry in diagnostic}
            if shared:
                self.problem("separate_sessions", "FAIL", f"{node}: diagnostics ran on client backends {sorted(shared)}")
            if node == "reader":
                readers = {run["reader_pid"] for run in runs if run.get("reader_pid")}
                if readers & {entry["pid"] for entry in diagnostic}:
                    self.problem("separate_sessions", "FAIL", "reader: diagnostics ran on a read session")
            for run in runs:
                start, end = stamp(run["started"]), stamp(run["ended"])
                inside = [entry for entry in diagnostic if start <= entry["at"] <= end]
                if run["arm"] == "off" and inside:
                    self.problem("off_silent", "FAIL", f"{run['request']}: diagnostic statement without diagnostics")
                if (run["arm"] in ("monitor", "basic") and run["case"] != "p-no-stall"
                        and run["outcome"] == "TIMEOUT" and not inside):
                    self.problem("statements", "BLOCKED", f"{run['request']}: no logged diagnostic statement on {node}")
        self.check_commit_take(logs["writer"])
        captures = sum(1 for entry in logs["writer"] if entry["app"] == CLIENT_APPLICATION
                       and entry["text"].startswith(self.write))
        planned = sum(run.get("captures", 0) for run in runs)
        if captures != planned:
            self.problem("writes", "FAIL", f"{captures} logged capture writes, {planned} planned")

    def check_commit_take(self, entries):
        by_pid = {}
        for entry in entries:
            if entry["app"] == CLIENT_APPLICATION:
                by_pid.setdefault(entry["pid"], []).append(entry)
        # Capture sessions only: a read session also ends its snapshot with COMMIT.
        by_pid = {pid: sequence for pid, sequence in by_pid.items()
                  if any(entry["text"].startswith(self.write) for entry in sequence)}
        windows = []
        for pid, sequence in by_pid.items():
            for index, entry in enumerate(sequence):
                if entry["text"].strip() != "COMMIT":
                    continue
                following = sequence[index + 1] if index + 1 < len(sequence) else None
                if following is None or not following["text"].startswith("SELECT txanchor.take_commit_token("):
                    self.problem("commit_take", "FAIL", f"writer backend {pid}: COMMIT not followed by its take")
                else:
                    windows.append((entry["at"], following["at"]))
        for entry in entries:
            if entry["app"] == APPLICATION and any(begin < entry["at"] < end for begin, end in windows):
                self.problem("commit_take", "FAIL", "a diagnostic statement ran between a COMMIT and its take")

    def result(self, plan, runs, records):
        statuses = [check["status"] for check in self.checks.values()]
        verdict = "FAIL" if "FAIL" in statuses else "BLOCKED" if "BLOCKED" in statuses else "PASS"
        classes = {}
        for rec in records:
            classes[rec["classification"]["class"]] = classes.get(rec["classification"]["class"], 0) + 1
        outcomes = {}
        for run in runs:
            outcomes[run["outcome"]] = outcomes.get(run["outcome"], 0) + 1
        return dict(result=verdict, checks=self.checks, runs=len(runs), records=len(records), classes=classes,
                    outcomes=outcomes, plan=plan)


def audit(root, secrets=()):
    return Audit(root, secrets).run()


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    summary = audit(args.root)
    print(json.dumps(dict(result=summary["result"],
                          checks={name: check["status"] for name, check in summary["checks"].items()}),
                     sort_keys=True))
    raise SystemExit(0 if summary["result"] == "PASS" else 1)
