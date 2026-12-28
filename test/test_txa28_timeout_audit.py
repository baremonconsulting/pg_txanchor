"""TXA-28, scenario O3: every check of the independent audit, against recorded evidence
that is changed so that the check must fail.  No server is needed."""

import copy
import importlib
import json
import pathlib
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))

import whole_results as whole  # noqa: E402

sys.path.insert(0, str(ROOT / "lab"))
try:
    audit_module = importlib.import_module("audit_timeout_record")
    record = importlib.import_module("timeout_record")
finally:
    sys.path.remove(str(ROOT / "lab"))

PLAN = audit_module.PLAN
SYSTEM = 7400000000000000001
BASE = datetime(2026, 12, 25, 1, 0, 0, tzinfo=timezone.utc)
SQL = dict(writer="SELECT identity, flush FROM txanchor.validate(NULL::pg_catalog.text) v",
           walsender="SELECT state, sent_lsn FROM pg_catalog.pg_stat_replication WHERE application_name = %s",
           standby="SELECT identity,\n replay FROM txanchor.validate(NULL::pg_catalog.text) v")
POSITIONS = {  # flush, sent (None: no walsender), received, replay; relative to the target
    "NOT_FLUSHED": (-0x10, -0x10, -0x10, -0x10),
    "NOT_SENT": (0x100, -0x10, -0x10, -0x10),
    "NOT_RECEIVED": (0x100, 0x100, -0x10, -0x10),
    "NOT_REPLAYED": (0x100, 0x100, 0x100, -0x10),
    "REPLAYED": (0x100, 0x100, 0x100, 0x100),
}


def text(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def log_time(moment):
    return moment.strftime("%Y-%m-%d %H:%M:%S.") + f"{moment.microsecond // 1000:03d}"


def positions(case, design, target):
    flush, sent, received, replay = (target + delta for delta in POSITIONS[design])
    if case == "c2a-detached":
        sent = None
    return flush, sent, received, replay


def observation(label, case, design, target, at):
    flush, sent, received, replay = positions(case, design, target)
    senders = [] if sent is None else [["streaming", record.lsn_text(sent), None, None, None]]
    return dict(label=label, started=text(at), middle=text(at + timedelta(milliseconds=1)),
                ended=text(at + timedelta(milliseconds=2)), flush=record.lsn_text(flush), walsenders=senders,
                received=record.lsn_text(received), replay=record.lsn_text(replay),
                pause="paused" if design == "NOT_REPLAYED" else "not paused",
                receiver=None if sent is None else ["streaming", None, None])


def samples(case, arm, design, target, at):
    times = [at + timedelta(milliseconds=offset) for offset in (0, 2, 4, 6)]
    if arm == "broken":
        failed = dict(privileges=None, identity=None, unavailable=dict(identity="connect-failed"))
        return (dict(failed, endpoint="writer", started_at=times[0], ended_at=times[1], flush_lsn=None,
                     timeline=None, walsender=None),
                dict(failed, endpoint="reader", started_at=times[2], ended_at=times[3], receive_lsn=None,
                     written_lsn=None, flushed_lsn=None, receiver=None, replay_lsn=None, pause_state=None))
    flush, sent, received, replay = positions(case, design, target)
    monitor = arm == "monitor"
    unavailable, sender = {}, None
    if sent is None:
        unavailable["walsender"] = "absent"
    elif monitor:
        sender = dict(state="streaming", sent_lsn=sent, write_lsn=None, flush_lsn=None, replay_lsn=None)
    else:
        sender = dict.fromkeys(("state", "sent_lsn", "write_lsn", "flush_lsn", "replay_lsn"))
        unavailable["walsender"] = "privilege"
    writer = dict(endpoint="writer", privileges=arm, started_at=times[0], ended_at=times[1],
                  identity=dict(system=SYSTEM, database=5, in_recovery=False), flush_lsn=flush, timeline=1,
                  walsender=sender, unavailable=unavailable)
    receiver = "absent" if sent is None else "streaming" if monitor else "present"
    standby = dict(endpoint="reader", privileges=arm, started_at=times[2], ended_at=times[3],
                   identity=dict(system=SYSTEM, database=5, in_recovery=True), receive_lsn=received,
                   written_lsn=None, flushed_lsn=None, receiver=receiver, replay_lsn=replay,
                   pause_state="paused" if design == "NOT_REPLAYED" else "not paused",
                   unavailable=dict(written_lsn="absent" if sent is None else "privilege",
                                    flushed_lsn="absent" if sent is None else "privilege"))
    return writer, standby


home = whole.home


class Evidence:
    """Consistent evidence for the whole plan, one repetition, that the tests then change."""

    def __init__(self, caller="receipt", declared=whole.DECLARED):
        self.caller, self.declared = caller, declared
        self.runs, self.records, self.writer, self.reader = [], [], [], []
        self.settings = [dict(node="writer", name="log_statement", setting="all"),
                         dict(node="reader", name="log_statement", setting="all"),
                         dict(node="writer", name="wal_writer_delay", setting="10000"),
                         dict(node="reader", name="wal_receiver_status_interval", setting="1")]
        pid = 3000
        for index, (case, arm) in enumerate((case, arm) for case in sorted(PLAN) for arm in PLAN[case]["expected"]):
            pid += 10
            plan = PLAN[case]
            start = BASE + timedelta(seconds=10 * index)
            request = f"o3-{case}-{arm}-1"
            target = 0x3000148 + 0x10000 * index
            exact = plan.get("target") != "lsn"
            written = target - 0x28, target
            token = whole.token(request, 700 + index, written) if exact else None
            fingerprint = record.fingerprint(token) if token else None
            wait_end = start + timedelta(seconds=1)
            design = plan["design"] or "REPLAYED"
            at_timeout = plan.get("at_timeout", design)
            observations = [observation("at_timeout", case, at_timeout, target, wait_end + timedelta(milliseconds=10))]
            if "at_timeout" in plan:
                observations.append(observation("pre_sample", case, design, target,
                                                 wait_end + timedelta(milliseconds=20)))
            observations.append(observation("post_sample", case, design, target, wait_end + timedelta(milliseconds=90)))
            outcome = plan.get("outcome", "TIMEOUT")
            run = dict(case=case, arm=arm, rep=1, request=request,
                       target=dict(kind="exact" if exact else "lsn", lsn=record.lsn_text(target), timeline=1),
                       token=token, token_sha256=fingerprint, outcome=outcome,
                       wait_status=None if case == "p-no-stall" else "timeout", reader_pid=pid,
                       started=text(start), ended=text(start + timedelta(seconds=2)),
                       observations=[observation(label, case, "REPLAYED", target, wait_end + timedelta(milliseconds=ms))
                                     for label, ms in (("before_read", -900), ("post_sample", 90))]
                       if case == "p-no-stall" else observations,
                       stats=None if arm == "off" else dict(submitted=1, written=1, skipped=0, failed=0),
                       captures=1 if exact else 0, forbidden=["reader.txa4.invalid", "127.0.0.1"])
            self.runs.append(run)
            if exact:
                run.update(self.result(request, outcome, index, written, pid, waits=case != "p-no-stall"), token=token,
                           commit=dict(zip(("start_lsn", "end_lsn"), map(record.lsn_text, written))))
                capture = start - timedelta(milliseconds=500)
                write = (f"INSERT INTO txa23.orders(id, value) VALUES ({index}, 1)" if caller == "application" else
                         f"SELECT txanchor.capture_write('{request}', 'op', 'x')")
                for offset, statement in enumerate(("BEGIN", f"SELECT txanchor.arm('{request}')", write,
                                                    "COMMIT", f"SELECT txanchor.take_commit_token('{request}')")):
                    self.line(self.writer, capture + timedelta(milliseconds=offset), pid + 1, "txa4-direct", statement)
            self.line(self.reader, start, pid, "txa4-direct", "WAIT FOR LSN '0/1' WITH (TIMEOUT '1000ms')")
            if arm in ("monitor", "basic") and case != "p-no-stall":
                sample_at = wait_end + timedelta(milliseconds=40)
                self.line(self.writer, sample_at, pid + 2, "txa28-diagnostics", SQL["writer"])
                self.line(self.writer, sample_at, pid + 2, "txa28-diagnostics",
                          SQL["walsender"].replace("%s", "'txa3-stream'"))
                self.line(self.reader, sample_at + timedelta(milliseconds=4), pid + 3, "txa28-diagnostics",
                          SQL["standby"])
            if arm in ("off",) or case == "p-no-stall":
                continue
            context = dict(request=request, side="read", phase="wait", outcome="TIMEOUT", phase_result="timeout",
                           started_at=start, ended_at=wait_end,
                           node=dict(endpoint="reader", system=SYSTEM, database=5, backend_pid=pid,
                                     backend_start=start, in_recovery=True),
                           authority_generation="0123456789abcdef",
                           target=dict(kind="exact" if exact else "lsn", lsn=target, timeline=1 if exact else None,
                                       token_sha256=fingerprint),
                           replay=None)
            writer, standby = samples(case, arm, design, target, wait_end + timedelta(milliseconds=40))
            self.records.append(json.loads(record.dumps(record.build_record(context, writer, standby))))

    def result(self, request, outcome, index, written, pid, waits=True):
        """What the driver keeps of the read on the backend `pid` and of the write behind it."""
        row = [[index, 1]] if self.caller == "application" else [request, "op", 700 + index]
        snapshot = (dict(phase="application_snapshot", rows=row) if self.caller == "application" else
                    dict(phase="snapshot", receipts={request: row}))
        satisfied, reached = outcome == "SATISFIED", dict(completed=dict(tli=1, end=written[1]))
        trace = (whole.waited(pid, "success" if satisfied else "timeout") if waits else
                 whole.compared(pid, **reached))
        if satisfied:
            trace += [*(whole.looked(pid, "after_wait", **reached) if waits else ()),
                      *whole.released(pid, snapshot, "COVERED", whole.seen(pid, **reached), **reached)]
        return dict(whole.envelope(outcome, pid), xid=700 + index, value=row if satisfied else None, trace=trace,
                    effects=[dict(value=row, xid=str(700 + index))],
                    write=dict(whole.envelope("EXACT", pid + 1, state="COMMITTED"),
                               token=whole.token(request, 700 + index, written)))

    @staticmethod
    def line(log, at, pid, app, statement):
        log.append((at, pid, app, statement))

    def write(self, root):
        root = pathlib.Path(root)
        (root / "plan.json").write_text(json.dumps(dict(cases=sorted(PLAN), repeat=1, caller=self.caller)))
        (root / "diagnostic-sql.json").write_text(json.dumps(SQL))
        for name, items in (("runs", self.runs), ("records", self.records), ("settings", self.settings),
                            ("authority", [self.declared])):
            (root / f"{name}.jsonl").write_text("".join(json.dumps(item) + "\n" for item in items))
        for name, log in (("writer", self.writer), ("reader", self.reader)):
            lines = [f"{log_time(at)} UTC [{pid}] [{app}] LOG:  statement: {statement}"
                     for at, pid, app, statement in sorted(log, key=lambda item: item[0])]
            (root / f"{name}.log").write_text("\n".join(lines) + "\n")

    def run(self, request):
        return next(run for run in self.runs if run["request"] == request)

    def rec(self, request):
        return next(rec for rec in self.records if rec["request"] == request)


def lose_condition(evidence, request, outcome):
    """The lab lost its condition before the wait ended, so the wait succeeded and no
    diagnostics ran: the evidence of such a run, from the observer and the logs."""
    run = evidence.run(request)
    target = audit_module.lsn(run["target"]["lsn"])
    run.update(outcome=outcome, wait_status="success", stats=dict(submitted=0, written=0, skipped=0, failed=0))
    if run["target"]["kind"] == "exact":
        run.update(evidence.result(request, outcome, run["xid"] - 700, (target - 0x28, target), run["reader_pid"]))
    run["observations"] = [observation(item["label"], run["case"], "REPLAYED", target,
                                       audit_module.stamp(item["started"])) for item in run["observations"]]
    evidence.records.remove(evidence.rec(request))
    sampler = {run["reader_pid"] + 2, run["reader_pid"] + 3}
    for log in (evidence.writer, evidence.reader):
        log[:] = [line for line in log if not (line[2] == "txa28-diagnostics" and line[1] in sampler)]
    return run


def not_passing(summary):
    return {name: check["status"] for name, check in summary["checks"].items() if check["status"] != "PASS"}


class AuditTests(unittest.TestCase):
    def audit(self, evidence, secrets=()):
        with tempfile.TemporaryDirectory() as root:
            evidence.write(root)
            return audit_module.audit(root, secrets)

    def assertCheck(self, summary, check, status="FAIL"):
        self.assertEqual(status, summary["checks"][check]["status"], summary["checks"][check])
        self.assertEqual(status, summary["result"]) if status == "FAIL" else self.assertNotEqual("PASS",
                                                                                               summary["result"])

    def test_consistent_evidence_passes(self):
        for caller in ("receipt", "application"):
            with self.subTest(caller=caller):
                summary = self.audit(Evidence(caller))
                failing = {name: check for name, check in summary["checks"].items() if check["status"] != "PASS"}
                self.assertEqual({}, failing)
                self.assertEqual("PASS", summary["result"])
                self.assertEqual(len(Evidence().records), summary["records"])

    def test_an_unknown_caller_fails(self):
        self.assertCheck(self.audit(Evidence("another")), "evidence")

    def test_a_result_that_does_not_follow_from_the_cycle_fails(self):
        for change in (dict(core="SATISFIED"), dict(core=None, binding=None, outcome="SATISFIED"),
                       dict(binding="none"), dict(core=None, binding=None, incarnation=None), dict(incarnation=None),
                       dict(incarnation=home(1)), dict(reader_pid=1), dict(trace=None)):
            with self.subTest(change=change):
                evidence = Evidence()
                evidence.run("o3-c3a-replay-paused-monitor-1").update(change)
                self.assertCheck(self.audit(evidence), "core")

    def test_a_satisfied_read_of_another_row_fails(self):
        for change in ("value", "effects", "xid"):
            with self.subTest(change=change):
                evidence = Evidence()
                run = evidence.run("o3-p-no-stall-monitor-1")
                run[change] = dict(value=["x", "op", 1], effects=[], xid=1)[change]
                self.assertCheck(self.audit(evidence), "core")

    def test_a_read_of_another_dependency_than_its_own_write_fails(self):
        name = "o3-c3a-replay-paused-monitor-1"
        run = Evidence().run(name)
        for change in (dict(token=None), dict(token=whole.token(name, run["xid"] + 1)), dict(xid=run["xid"] + 1),
                       dict(token=whole.token("another", run["xid"])), dict(token_sha256="0" * 16)):
            with self.subTest(change=change):
                evidence = Evidence()
                evidence.run(name).update(change)
                self.assertCheck(self.audit(evidence), "core")

    def test_a_token_or_a_target_of_another_commit_record_fails(self):
        name = "o3-c3a-replay-paused-monitor-1"
        commit = Evidence().run(name)["commit"]
        for change in (dict(commit=dict(commit, start_lsn="0/1")), dict(commit=dict(commit, end_lsn="0/1")),
                       dict(commit=None), dict(target=dict(kind="exact", lsn="0/1", timeline=1))):
            with self.subTest(change=change):
                evidence = Evidence()
                evidence.run(name).update(change)
                self.assertCheck(self.audit(evidence), "core")

    def test_a_token_of_another_history_than_the_declared_one_fails(self):
        for changes in (dict(timeline=2), dict(forks=[[3, 0x100000]]), dict(system=8), dict(database=6)):
            with self.subTest(**changes):
                summary = self.audit(Evidence(declared=dict(whole.DECLARED, **changes)))
                self.assertCheck(summary, "core")
                self.assertEqual({"other-origin"}, {problem.split(": ")[1] for problem in
                                                    summary["checks"]["core"]["problems"]})

    def test_a_row_released_by_a_node_that_had_not_replayed_its_commit_fails(self):
        evidence = Evidence()
        look = evidence.run("o3-p-no-stall-monitor-1")["trace"][-1]["observation"]
        look["completed"] = dict(tli=1, end=look["completed"]["end"] - 1)
        summary = self.audit(evidence)
        self.assertCheck(summary, "core")
        self.assertIn("not-covered", summary["checks"]["core"]["problems"][0])

    def test_a_write_state_that_the_writer_contradicts_fails(self):
        for change in (dict(state="UNKNOWN"), dict(core=None), dict(incarnation=None), dict(token=None)):
            with self.subTest(change=change):
                evidence = Evidence()
                evidence.run("o3-c3a-replay-paused-monitor-1")["write"].update(change)
                self.assertCheck(self.audit(evidence), "core")

    def test_observer_classes(self):
        target = 0x4000000
        for design in POSITIONS:
            with self.subTest(design=design):
                self.assertEqual(design, audit_module.observed_class(
                    observation("x", "c3a-replay-paused", design, target, BASE), target))
        self.assertEqual("NOT_SENT", audit_module.observed_class(
            observation("x", "c2a-detached", "NOT_SENT", target, BASE), target))

    def test_missing_evidence_is_blocked(self):
        evidence = Evidence()
        for name in ("plan.json", "runs.jsonl", "settings.jsonl", "diagnostic-sql.json", "authority.jsonl",
                     "reader.log"):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as root:
                evidence.write(root)
                (pathlib.Path(root) / name).unlink()
                self.assertCheck(audit_module.audit(root), "evidence", "BLOCKED")

    def test_a_second_declaration_is_blocked(self):
        with tempfile.TemporaryDirectory() as root:
            Evidence().write(root)
            path = pathlib.Path(root) / "authority.jsonl"
            path.write_text(path.read_text() * 2)
            self.assertCheck(audit_module.audit(root), "evidence", "BLOCKED")

    def test_a_missing_run_is_blocked(self):
        evidence = Evidence()
        evidence.runs = [run for run in evidence.runs if run["request"] != "o3-c3b-apply-delay-off-1"]
        self.assertCheck(self.audit(evidence), "evidence", "BLOCKED")

    def test_ineffective_settings_are_blocked(self):
        evidence = Evidence()
        evidence.settings[0]["setting"] = "none"
        self.assertCheck(self.audit(evidence), "settings", "BLOCKED")

    def test_a_satisfied_stalled_read_fails(self):
        evidence = Evidence()
        evidence.run("o3-c3a-replay-paused-off-1")["outcome"] = "SATISFIED"
        summary = self.audit(evidence)
        self.assertCheck(summary, "outcomes")
        self.assertCheck(summary, "same_outcome")

    def test_an_outcome_under_a_lost_condition_is_blocked(self):
        # As in a run where a checkpoint flushed the numeric target before the wait
        # ended: no diagnostics were due, and the outcome says nothing about the client.
        evidence = Evidence()
        lose_condition(evidence, "o3-c1-not-flushed-basic-1", "success")
        summary = self.audit(evidence)
        self.assertEqual({"condition": "BLOCKED", "outcomes": "BLOCKED"}, not_passing(summary))
        self.assertEqual("BLOCKED", summary["result"])

    def test_a_lost_condition_is_not_a_different_outcome(self):
        evidence = Evidence()
        lose_condition(evidence, "o3-c3a-replay-paused-monitor-1", "SATISFIED")
        summary = self.audit(evidence)
        self.assertEqual({"condition": "BLOCKED", "outcomes": "BLOCKED"}, not_passing(summary))

    def test_a_read_that_skipped_its_wait_under_a_held_condition_fails(self):
        # A client that returns without waiting gives no sample at the timeout; the samples
        # before and after the read show that replay stayed paused below the target.
        evidence = Evidence()
        run = evidence.run("o3-c3a-replay-paused-monitor-1")
        target = audit_module.lsn(run["target"]["lsn"])
        start = audit_module.stamp(run["started"])
        run.update(outcome="SATISFIED", wait_status=None, stats=dict(submitted=0, written=0, skipped=0, failed=0))
        run["observations"] = [observation("before_read", run["case"], "NOT_REPLAYED", target, start),
                               observation("post_sample", run["case"], "NOT_REPLAYED", target,
                                           start + timedelta(milliseconds=50))]
        evidence.records.remove(evidence.rec(run["request"]))
        sampler = {run["reader_pid"] + 2, run["reader_pid"] + 3}
        for log in (evidence.writer, evidence.reader):
            log[:] = [line for line in log if not (line[2] == "txa28-diagnostics" and line[1] in sampler)]
        summary = self.audit(evidence)
        self.assertCheck(summary, "outcomes")
        self.assertEqual("FAIL", summary["result"])

    def test_a_satisfied_read_of_a_target_not_yet_replayed_fails(self):
        # Replay only grows: a read cannot see a commit the standby replays after it.
        evidence = Evidence()
        run = evidence.run("o3-p-no-stall-monitor-1")
        target = audit_module.lsn(run["target"]["lsn"])
        post = run["observations"][-1]
        run["observations"][-1] = observation("post_sample", run["case"], "NOT_REPLAYED", target,
                                              audit_module.stamp(post["started"]))
        self.assertCheck(self.audit(evidence), "outcomes")

    def test_a_record_that_followed_a_lost_condition_is_blocked(self):
        # Replay resumed after the wait: the record describes what the sampler saw, which is
        # not the class the lab planned, and says nothing against the client.
        evidence = Evidence()
        run = evidence.run("o3-c3a-replay-paused-monitor-1")
        target = audit_module.lsn(run["target"]["lsn"])
        post = run["observations"][-1]
        run["observations"][-1] = observation("post_sample", run["case"], "REPLAYED", target,
                                              audit_module.stamp(post["started"]))
        rec = evidence.rec(run["request"])
        rec["samples"][1].update(replay_lsn=record.lsn_text(target + 0x100), pause_state="not paused")
        rec["classification"] = record.reclassify(rec)
        self.assertEqual("REPLAYED", rec["classification"]["class"])
        summary = self.audit(evidence)
        self.assertEqual({"condition": "BLOCKED", "record_class": "BLOCKED"}, not_passing(summary))

    def test_a_record_for_a_read_that_did_not_time_out_fails(self):
        evidence = Evidence()
        run = lose_condition(evidence, "o3-c3b-apply-delay-basic-1", "SATISFIED")
        evidence.records.append(copy.deepcopy(evidence.rec("o3-c3b-apply-delay-monitor-1")))
        evidence.records[-1]["request"] = run["request"]
        self.assertCheck(self.audit(evidence), "records")

    def test_a_wait_that_did_not_time_out_fails(self):
        evidence = Evidence()
        evidence.run("o3-c2c-in-flight-basic-1")["wait_status"] = "success"
        self.assertCheck(self.audit(evidence), "outcomes")

    def test_outcomes_must_not_depend_on_diagnostics(self):
        evidence = Evidence()
        evidence.run("o3-c2a-detached-off-1")["outcome"] = "BEHIND"
        self.assertCheck(self.audit(evidence), "same_outcome")

    def test_missing_extra_or_dropped_records_fail(self):
        for change in ("missing", "extra", "skipped"):
            with self.subTest(change=change):
                evidence = Evidence()
                if change == "missing":
                    evidence.records.remove(evidence.rec("o3-c3a-replay-paused-monitor-1"))
                elif change == "extra":
                    extra = copy.deepcopy(evidence.rec("o3-c3a-replay-paused-monitor-1"))
                    extra["request"] = "o3-c3a-replay-paused-off-1"
                    evidence.records.append(extra)
                else:
                    evidence.run("o3-c4-replayed-basic-1")["stats"]["skipped"] = 1
                self.assertCheck(self.audit(evidence), "records")

    def test_a_tampered_record_fails(self):
        evidence = Evidence()
        evidence.rec("o3-c3b-apply-delay-basic-1")["classification"]["class"] = "REPLAYED"
        self.assertCheck(self.audit(evidence), "record_valid")

    def test_a_condition_the_lab_did_not_hold_is_blocked(self):
        evidence = Evidence()
        run = evidence.run("o3-c3a-replay-paused-monitor-1")
        target = audit_module.lsn(run["target"]["lsn"])
        run["observations"][-1] = observation("post_sample", run["case"], "REPLAYED", target,
                                              audit_module.stamp(run["observations"][-1]["started"]))
        self.assertCheck(self.audit(evidence), "condition", "BLOCKED")

    def test_a_wrong_class_fails(self):
        evidence = Evidence()
        run = evidence.run("o3-c2b-sender-blocked-basic-1")
        rec = evidence.rec(run["request"])
        rec["samples"][0]["unavailable"]["walsender"] = "absent"  # basic diagnostics saw a walsender
        rec["classification"] = record.reclassify(rec)
        self.assertEqual("NOT_SENT", rec["classification"]["class"])
        self.assertCheck(self.audit(evidence), "record_class")

    def test_a_record_for_another_target_fails(self):
        evidence = Evidence()
        evidence.run("o3-c4-replayed-monitor-1")["token_sha256"] = "0" * 16
        self.assertCheck(self.audit(evidence), "record_class")

    def test_privileges_must_match_the_arm(self):
        evidence = Evidence()
        rec = evidence.rec("o3-c3a-replay-paused-basic-1")
        for sample in rec["samples"]:
            sample["privileges"] = "monitor"
        self.assertCheck(self.audit(evidence), "privileges")

    def test_positions_and_times_outside_the_observer_samples_fail(self):
        for change in ("flush", "replay", "time", "pid", "wait"):
            with self.subTest(change=change):
                evidence = Evidence()
                run = evidence.run("o3-c3a-replay-paused-monitor-1")
                rec = evidence.rec(run["request"])
                if change == "flush":
                    rec["samples"][0]["flush_lsn"] = "F/0"
                elif change == "replay":
                    rec["samples"][1]["replay_lsn"] = "0/1"
                elif change == "time":
                    rec["samples"][1]["ended_at"] = text(audit_module.stamp(run["ended"]) + timedelta(seconds=5))
                elif change == "pid":
                    run["reader_pid"] += 1
                else:
                    rec["ended_at"] = run["ended"]
                rec["classification"] = record.reclassify(rec)
                self.assertCheck(self.audit(evidence), "bounds")

    def test_an_unflushed_exact_target_fails(self):
        evidence = Evidence()
        run = evidence.run("o3-c3a-replay-paused-basic-1")
        run["observations"][0]["flush"] = "0/1"
        self.assertCheck(self.audit(evidence), "exact_target_flushed")

    def test_forbidden_content_fails(self):
        summary = self.audit(Evidence(), secrets=("0123456789abcdef",))
        self.assertCheck(summary, "content")

    def test_a_run_says_what_its_record_must_not_contain_and_how_its_diagnostics_went(self):
        """Without either of them the audit would look at less, and nobody would notice."""
        for name in ("forbidden", "stats"):
            for change in (lambda run: run.pop(name), lambda run: run.update({name: None}),
                           lambda run: run.update({name: []})):
                evidence = Evidence()
                change(evidence.run("o3-c3a-replay-paused-monitor-1"))
                with self.subTest(name=name):
                    self.assertEqual({"evidence": "BLOCKED"}, not_passing(self.audit(evidence)))

    def test_tokens_hosts_and_addresses_are_forbidden(self):
        evidence = Evidence()
        run = evidence.run("o3-c4-replayed-basic-1")
        run["forbidden"].append(evidence.rec(run["request"])["request"])
        self.assertCheck(self.audit(evidence), "content")

    def test_a_foreign_diagnostic_statement_fails(self):
        evidence = Evidence()
        evidence.line(evidence.writer, BASE, 9999, "txa28-diagnostics", "UPDATE accounts SET balance = 0")
        self.assertCheck(self.audit(evidence), "statements")

    def test_diagnostics_on_client_or_read_sessions_fail(self):
        for node in ("writer", "reader"):
            with self.subTest(node=node):
                evidence = Evidence()
                run = evidence.run("o3-c3a-replay-paused-monitor-1")
                log = evidence.writer if node == "writer" else evidence.reader
                pid = run["reader_pid"] + (1 if node == "writer" else 0)
                evidence.line(log, audit_module.stamp(run["ended"]) - timedelta(milliseconds=5), pid,
                              "txa28-diagnostics", SQL["writer"])
                self.assertCheck(self.audit(evidence), "separate_sessions")

    def test_commit_must_be_followed_by_its_take(self):
        for change in ("client", "diagnostic"):
            with self.subTest(change=change):
                evidence = Evidence()
                run = evidence.run("o3-c3a-replay-paused-off-1")
                capture = audit_module.stamp(run["started"]) - timedelta(milliseconds=500)
                pid = run["reader_pid"] + 1
                if change == "client":
                    # Between the COMMIT (3 ms) and the take (4 ms) of the same backend.
                    evidence.line(evidence.writer, capture + timedelta(microseconds=3500), pid, "txa4-direct",
                                  "SELECT 1")
                else:
                    # The take comes 10 ms after the COMMIT; a diagnostic statement runs in between.
                    evidence.writer = [(at + timedelta(milliseconds=10) if (who == pid and
                                        statement.startswith("SELECT txanchor.take_commit_token(")) else at,
                                        who, app, statement) for at, who, app, statement in evidence.writer]
                    evidence.line(evidence.writer, capture + timedelta(milliseconds=8), 8888, "txa28-diagnostics",
                                  SQL["writer"])
                self.assertCheck(self.audit(evidence), "commit_take")

    def test_a_read_session_commit_is_not_a_capture_commit(self):
        evidence = Evidence()
        evidence.line(evidence.writer, BASE, 5555, "txa4-direct", "COMMIT")
        evidence.line(evidence.writer, BASE + timedelta(milliseconds=1), 5555, "txa4-direct", "SELECT 1")
        self.assertEqual("PASS", self.audit(evidence)["checks"]["commit_take"]["status"])

    def test_diagnostics_must_stay_silent_when_off(self):
        evidence = Evidence()
        run = evidence.run("o3-c2a-detached-off-1")
        evidence.line(evidence.reader, audit_module.stamp(run["started"]) + timedelta(seconds=1), 7777,
                      "txa28-diagnostics", SQL["standby"])
        self.assertCheck(self.audit(evidence), "off_silent")

    def test_unlogged_sampling_is_blocked(self):
        evidence = Evidence()
        run = evidence.run("o3-c3b-apply-delay-monitor-1")
        start, end = audit_module.stamp(run["started"]), audit_module.stamp(run["ended"])
        evidence.reader = [entry for entry in evidence.reader
                           if not (start <= entry[0] <= end and entry[2] == "txa28-diagnostics")]
        self.assertCheck(self.audit(evidence), "statements", "BLOCKED")

    def test_a_repeated_write_fails(self):
        evidence = Evidence()
        evidence.line(evidence.writer, BASE, 6666, "txa4-direct", "SELECT txanchor.capture_write('again', 'op', 'x')")
        self.assertCheck(self.audit(evidence), "writes")

    def test_the_whole_plan_is_required(self):
        evidence = Evidence()
        dropped = "c3b-apply-delay"
        evidence.runs = [run for run in evidence.runs if run["case"] != dropped]
        evidence.records = [rec for rec in evidence.records if not rec["request"].startswith(f"o3-{dropped}")]
        with tempfile.TemporaryDirectory() as root:
            evidence.write(root)
            plan = dict(cases=sorted(case for case in PLAN if case != dropped), repeat=1, caller="receipt")
            (pathlib.Path(root) / "plan.json").write_text(json.dumps(plan))
            summary = audit_module.audit(root)
        self.assertCheck(summary, "evidence", "BLOCKED")


if __name__ == "__main__":
    unittest.main()
