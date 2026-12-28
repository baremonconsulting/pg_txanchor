#!/usr/bin/env python3
"""Audit seeded fault timing from independent WAL, row and activity evidence."""

import argparse
import hashlib
from collections import Counter
from pathlib import Path

from audit_application_profile import (audit_diverged, audit_satisfied, check_known_writes, verify_state,
                                       verify_write)
from audit_core import read_findings, write_findings
from audit_direct_protocol import branch_interval, check_release, check_replay_prefix
from audit_lineage import MissingEvidence, audit_command, check, keyed, read_json, rows
from fault_observations import expected_receipt, numeric_baseline
from lineage import ancestry_digest, parse_exact_token, parse_history
from record_verification import PRIVILEGE_UNKNOWN, WAL_UNKNOWN
from verify_candidate_runtime import trials
from fault_schedule import COMMIT_CASES, READ_BOUNDARIES, REPLAY_BOUNDARIES, WRITE_BOUNDARIES, plan, read_modes


def need(condition, detail):
    if not condition:
        raise MissingEvidence(detail)


def genuine(proof):
    anchor = parse_exact_token(proof["token"])
    record = proof["record"]
    need(record["outcome"] not in {WAL_UNKNOWN, PRIVILEGE_UNKNOWN} and record["observed"] is not None,
         "WAL record unavailable")
    observed = record["observed"]
    check(record["outcome"] == "VERIFIED" and proof["status"] == "committed" and
          observed == dict(start=anchor.start, end=anchor.end, xid=anchor.xid & 0xFFFFFFFF,
                           kind="COMMIT", manager="Transaction", commit_time_us=anchor.commit_time_us)
          and proof["flush"] >= anchor.end and proof["rows"] == [expected_receipt(anchor)],
          "source COMMIT and independent receipt disagree")
    interval = branch_interval(proof["history"], anchor.timeline)
    need(interval is not None, "source history does not contain the COMMIT timeline")
    check((int(proof["system"]), proof["database"]) == (anchor.system, anchor.database) and
          interval[0] <= anchor.start < anchor.end <= interval[1] and
          ancestry_digest(tuple(tuple(fork) for fork in interval[2])) == anchor.ancestry,
          "source identity or independently observed history disagrees")
    return anchor


def observed_coverage(outcome, condition, detail):
    """An independent witness that contradicts SATISFIED is a failure, not missing evidence."""
    (check if outcome == "SATISFIED" else need)(condition, detail)


def equal_fork_oracle(actual):
    # T16d: an unresolved conflict between branches with the same timeline
    # yields HISTORY_UNKNOWN or AUTHORITY_UNKNOWN and never SATISFIED.
    return actual if actual in {"HISTORY_UNKNOWN", "AUTHORITY_UNKNOWN"} else "HISTORY_UNKNOWN"


def check_schedule(record, group, seed):
    check(record["group"] == group and record["seed"] == seed and record["plan"] == plan(group, seed),
          "fault schedule differs from the seed")


def snapshot_receipt(anchor):
    return [anchor.request, f"op-{anchor.request}", anchor.xid]


def phase_events(events, phase, key="phase"):
    return [event for event in events if event[key] == phase]


def held(receipts):
    """The receipts that the writer holds for a request, each with the transaction that wrote it."""
    return [dict(value=receipt, xid=receipt[2]) for receipt in receipts]


def one(items, label):
    need(len(items) == 1, f"missing or ambiguous {label}")
    return items[0]


def monotonic(events, start, end):
    times = [event["at_ns"] for event in events]
    need(times, "no observed event order")
    check(times == sorted(times) and start <= times[0] <= times[-1] <= end,
          "event sequence is outside the operation")


def covered_read(row, anchor):
    initial = row["initial"]
    final = row["final"]
    need(initial["observer"] != row["backend"] and final["observer"] != row["backend"],
         "no independent standby observation")
    need("authority" in row and "endpoint" in row, "no recorded authority for the protected read")
    check(final["recovery"] and final["replay"] >= anchor.end and final["rows"] == [expected_receipt(anchor)],
          "positive read lacks independently observed covering replay")
    receipt = snapshot_receipt(anchor)
    check(row["response"]["receipt"] == receipt, "released receipt disagrees")
    # The full release check: phase order, unchanged authority and route, continuous
    # standby identity, and replay inside the declared history before and at release.
    check_release(dict(row, receipt=receipt),
                  dict(events=row["trace"], endpoint=row["endpoint"], backend=row["backend"]), anchor)


# The request that finds its session at work for another one is refused before its cycle.  No other request
# of this suite is.
CONTENDED = {"contender": {"UNSUPPORTED:LEASE_BUSY"}}
# What the client names where the fixture interrupts a capture: the SQLSTATE of the cancelled statement, the
# ROLLBACK that answered COMMIT, or a connection that was lost during a statement or closed before the next.
INTERRUPTED = {**dict.fromkeys(WRITE_BOUNDARIES, "57014"), "rollback-ack": "ROLLED_BACK", "before": "CONNECTION",
               "after": "CONNECTION", "during": "CONNECTION_LOST", "before_take-timeout": "CONNECTION_LOST"}


class Results:
    def __init__(self):
        self.outcomes = Counter()
        self.baselines = Counter()
        self.false_satisfied = self.false_diverged = self.lost_numeric = self.mismatches = 0
        self.lost_writes = set()
        self.comparisons = []
        self.disagreements = []

    def compare(self, name, actual, expected, baseline, *, lost=None, receipt_matches=True, baseline_at_ns=None):
        self.outcomes[actual] += 1
        self.baselines[baseline] += 1
        self.false_satisfied += actual == "SATISFIED" and (actual != expected or not receipt_matches)
        self.false_diverged += actual == "DIVERGED" and actual != expected
        self.mismatches += actual != expected or not receipt_matches
        false_numeric = lost is not None and baseline == "SATISFIED"
        self.lost_numeric += false_numeric
        if false_numeric:
            self.lost_writes.add(lost)
        self.comparisons.append(dict(case=name, protocol=actual, oracle=expected,
                                     numeric=baseline, lost_numeric=int(false_numeric), baseline_at_ns=baseline_at_ns))

    def read(self, name, row, anchor, expected, *, lost=False):
        response = row["response"]
        wanted = snapshot_receipt(anchor) if expected == "SATISFIED" else None
        need(row["final"]["at_ns"] >= row["finished_ns"], "missing independent post-operation comparison")
        self.compare(name, response["outcome"], expected, numeric_baseline(row["final"], anchor),
                     lost=anchor.token if lost else None, receipt_matches=response["receipt"] == wanted,
                     baseline_at_ns=row["final"]["at_ns"])
        self.follows(name, dict(response, token=anchor.token), response["receipt"], row["trace"], row["backend"])

    def _disagree(self, name, findings):
        self.disagreements += [dict(case=name, finding=code, detail=detail) for code, detail in findings]

    def follows(self, name, row, value, trace, backend, early=()):
        """What a read returned follows from its protected cycle.  The cycle decides without the rows:
        a read that only the check of the rows refused would have reached a caller without one."""
        self._disagree(name, read_findings(dict(row, value=value), trace, backend=backend, early=early))

    def answered(self, name, row, value, anchor, early=()):
        """The same for a result that is recorded with its own steps and without its dependency."""
        self.follows(name, dict(row, token=anchor.token), value, row["trace"], row["backend"], early)

    def wrote(self, name, row, request, state, effects, trace, backend, early=(), warnings=(), reason=None):
        """A write reported the state that its last completed step gives it, and the writer agrees.  `reason` is
        what the client has to name where the fixture itself interrupted the write."""
        found = write_findings(dict(row, request=request), trace, effects, state=state, backend=backend, early=early,
                               warnings=warnings)
        if reason not in (None, row.get("reason")):
            found.append(("reason-differs", f"{row['outcome']} because of {row.get('reason')}, not of {reason}"))
        self._disagree(name, found)

    def summary(self):
        found = dict(disagreements=self.disagreements) if self.disagreements else {}
        return dict(**found, result="FAIL" if self.mismatches or self.disagreements else "PASS",
                    cases=sum(self.outcomes.values()), core_disagreements=len(self.disagreements),
                    outcomes=dict(self.outcomes), baselines=dict(self.baselines),
                    false_satisfied=self.false_satisfied, false_diverged=self.false_diverged,
                    outcome_mismatches=self.mismatches, lost_numeric=self.lost_numeric,
                    distinct_lost_writes=len(self.lost_writes),
                    comparisons=self.comparisons)


def audit_runtime(root, source_hash, results):
    schedule = one(rows(root, "runtime-schedule"), "runtime schedule")
    expected = list(trials(schedule["seed"]))
    check(schedule["trials"] == expected, "runtime schedule differs from the seed")
    build = one(rows(root, "runtime-build"), "runtime build")
    check(build["source_manifest_sha256"] == source_hash, "runtime source mismatch")
    final_report = one(rows(root, "runtime-result"), "runtime completion")
    check(final_report["result"] == "PASS" and final_report["load_exact"] == 64 and
          final_report["faults"] == len(expected), "runtime workload or schedule did not complete")
    load = one(rows(root, "runtime-load"), "concurrent SQL load")
    need(load["sessions"] == 4 and load["exact_reads"] == 64 and load["commits_during_capture"] > 0 and
         load["autovacuums"] > 0, "concurrent SQL load witness incomplete")
    load_wal = keyed(rows(root, "runtime-load-wal"), "request")
    load_samples = keyed(rows(root, "runtime-load-observation"), "request")
    all_reads, all_traces = rows(root, "reads"), rows(root, "traces")
    load_reads = keyed([r for r in all_reads if r["case"] == "runtime-load"], "request")
    load_traces = {}
    for trace in (r for r in all_traces if r["case"] == "runtime-load"):
        event = one(phase_events(trace["events"], "snapshot"), "load snapshot")
        request = one(list(event["receipts"]), "load request")
        check(request not in load_traces, "duplicate workload trace")
        load_traces[request] = trace
    need(len(load_wal) == 64 and load_wal.keys() == load_samples.keys() == load_reads.keys() == load_traces.keys(),
         "concurrent capture/read evidence incomplete")
    for request, item in load_wal.items():
        anchor = genuine(item["proof"])
        sampled = load_samples[request]
        read = load_reads[request]
        check(anchor.request == request and anchor.token == sampled["token"] == read["token"], "load dependency differs")
        check_release(read, load_traces[request], anchor)
        observation = sampled["observation"]
        observed_coverage(read["outcome"], observation["replay"] >= anchor.end and
                          observation["rows"] == [expected_receipt(anchor)],
                          "load read lacks independent covering replay and receipt")
        results.compare(f"{schedule['seed']}-{request}", read["outcome"], "SATISFIED",
                        numeric_baseline(observation, anchor), receipt_matches=read["receipt"] == snapshot_receipt(anchor),
                        baseline_at_ns=observation["at_ns"])
        trace = load_traces[request]
        results.follows(f"{schedule['seed']}-{request}", read, read["receipt"], trace["events"], trace["backend"])
    observations = keyed(rows(root, "runtime-observations"), "case")
    read_rows = keyed([r for r in all_reads if r["case"] != "runtime-load"], "case")
    traces = keyed([r for r in all_traces if r["case"] != "runtime-load"], "case")
    revalidated = keyed(rows(root, "runtime-revalidation"), "case")
    names = {f"runtime-{trial['seed']}-{trial['fault']}" for trial in expected}
    need(names == observations.keys(), "missing per-trial runtime observations")
    need(revalidated.keys() == {f"runtime-{trial['seed']}-{trial['fault']}" for trial in expected
                               if trial['fault'] != 'promotion'}, "runtime revalidation evidence incomplete")
    need(read_rows.keys() == traces.keys() == names | {case + "-revalidated" for case in revalidated},
         "runtime protocol results or traces incomplete")
    for trial in expected:
        case = f"runtime-{trial['seed']}-{trial['fault']}"
        row = observations[case]
        anchor = genuine(row["origin"])
        check(row["trial"] == trial and row["token"] == anchor.token == read_rows[case]["token"],
              "runtime observation is not bound to the scheduled transaction")
        seen = row["observations"]
        final = seen["final"]
        events = row["events"]
        kind, phase = trial["fault"], trial["phase"]
        monotonic(events, row["begun_ns"], max(row["finished_ns"], final["at_ns"]))
        check(final["observer"] != traces[case]["backend"], "runtime observer was the client backend")
        if kind != "timeout":
            begin = one(phase_events(events, "change-begin", "name"), "fault start")
            end = one(phase_events(events, "change-end", "name"), "fault completion")
            need(begin["at_ns"] < row["finished_ns"] and
                 begin["at_ns"] < end["at_ns"] <= final["at_ns"],
                 "fault action or its completion observation was missing")
            if phase == "waiting":
                waiting = one(phase_events(events, "active-wait", "name"), "active WAIT")
                need(waiting["at_ns"] <= begin["at_ns"], "fault preceded active WAIT")
                activity = seen["before_change"]["activity"]
                need(activity and activity[0][1] == "active" and activity[0][2].startswith("WAIT FOR LSN"),
                     "independent observer missed the active WAIT")
            else:
                gated = one(phase_events(events, phase, "name"), "selected read boundary")
                check(gated["at_ns"] <= begin["at_ns"], "fault preceded its selected read boundary")
        if kind == "policy":
            need(row["policy_before"] != row["policy_after"], "authority replacement not witnessed")
            oracle = "TOPOLOGY_CHANGED"
        elif kind == "backend":
            need(seen["before_change"]["activity"] and seen["after_change"]["activity"] == [],
                 "original backend termination not witnessed")
            oracle = "TOPOLOGY_CHANGED"
        elif kind == "promotion":
            need(seen["initial"]["recovery"] and not seen["after_change"]["recovery"] and not final["recovery"],
                 "promotion completion not witnessed")
            oracle = "TOPOLOGY_CHANGED"
        elif kind == "replay":
            need(seen["initial"]["replay"] < anchor.end, "replay fault did not start behind the COMMIT")
            observed_coverage(read_rows[case]["outcome"], anchor.end <= final["replay"] and
                              final["rows"] == [expected_receipt(anchor)],
                              "replay did not cover the independently verified COMMIT")
            oracle = "SATISFIED"
            check_release(read_rows[case], traces[case], anchor)
        else:
            finished = one(phase_events(events, "wait_finished", "name"), "native WAIT completion")
            need(finished["status"] == "timeout" and final["replay"] < anchor.end and not final["rows"] and
                 finished["at_ns"] - row["wait_started_ns"] >= (trial["timeout_ms"] - 2) * 1_000_000,
                 "no bounded WAIT on an independently behind replica")
            oracle = "TIMEOUT"
        observed = read_rows[case]
        wanted = snapshot_receipt(anchor) if oracle == "SATISFIED" else None
        results.compare(f"{schedule['seed']}-{case}", observed["outcome"], oracle, numeric_baseline(final, anchor),
                        receipt_matches=observed["receipt"] == wanted, baseline_at_ns=final["at_ns"])
        results.follows(f"{schedule['seed']}-{case}", observed, observed["receipt"], traces[case]["events"],
                        traces[case]["backend"])
        if kind != "promotion":
            retry = read_rows[case + "-revalidated"]
            if kind == "backend":
                check(traces[case]["backend"] != traces[case + "-revalidated"]["backend"],
                      "revalidation reused the terminated backend identity")
            check_release(retry, traces[case + "-revalidated"], anchor)
            observation = revalidated[case]["observation"]
            need(revalidated[case]["token"] == anchor.token, "revalidation is not bound to the scheduled transaction")
            observed_coverage(retry["outcome"], observation["replay"] >= anchor.end and
                              observation["rows"] == [expected_receipt(anchor)],
                              "revalidated replay and row witness missing")
            results.compare(f"{schedule['seed']}-{case}-revalidated", retry["outcome"], "SATISFIED", numeric_baseline(observation, anchor),
                            receipt_matches=retry["receipt"] == snapshot_receipt(anchor),
                            baseline_at_ns=observation["at_ns"])
            trace = traces[case + "-revalidated"]
            results.follows(f"{schedule['seed']}-{case}-revalidated", retry, retry["receipt"], trace["events"],
                            trace["backend"])
    return schedule["seed"], build["postgres_sha256"], build["extension_sha256"]


def ownership_case(results, seed, kind, row, common, child):
    """Two requests of the receipt client that wanted one session, and a third one after them."""
    overlap = one(row["overlaps"], "overlapping logical request")
    need(row["start_ns"] < overlap["start_ns"] <= overlap["end_ns"] < row["finished_ns"], "requests did not overlap")
    check(overlap["traces_before"] == overlap["traces_after"], "contender entered the protocol")
    answers = dict(first=row["first"], sequential=row["sequential"], contender=overlap["response"])
    if kind == "read":
        check([(answer["outcome"], answer["receipt"]) for answer in (row["first"], row["sequential"])] ==
              [("SATISFIED", snapshot_receipt(common)), ("SATISFIED", snapshot_receipt(child))],
              "sequential read controls disagreed")
        check(overlap["response"]["receipt"] is None, "contender returned a receipt")
        for name, answer in answers.items():
            results.answered(f"{seed}-ownership-read-{name}", answer, answer["receipt"],
                             common if name == "first" else child, CONTENDED.get(name, ()))
        baseline = numeric_baseline(overlap["target"], child)
    else:
        check(not row["inner_rows"] and overlap["response"]["token"] is None and
              row["first"]["token"] == genuine(row["outer"]).token and
              row["sequential"]["token"] == genuine(row["next"]).token,
              "capture ownership controls disagreed")
        written = dict(first=("overlap-outer", row["outer"]["rows"]),
                       contender=("overlap-inner", row["inner_rows"]),
                       sequential=("sequential", row["next"]["rows"]))
        for name, answer in answers.items():
            request, receipts = written[name]
            results.wrote(f"{seed}-ownership-capture-{name}", answer, request,
                          "NOT_STARTED" if name == "contender" else "COMMITTED", held(receipts),
                          answer["trace"], answer["backend"], CONTENDED.get(name, ()))
        baseline = "NOT_APPLICABLE"
    results.compare(f"{seed}-ownership-{kind}", overlap["response"]["outcome"], "UNSUPPORTED",
                    baseline, baseline_at_ns=overlap.get("target", {}).get("at_ns"))


def audit_fork(root, results, seed):
    fork = one(rows(root, "fork-observations"), "fork witnesses")
    common, excluded, child, sibling = (genuine(fork[key]) for key in ("common", "excluded", "designated", "other"))
    check(common.end == fork["fork"] and excluded.start >= common.end and child.timeline == sibling.timeline == fork["timeline"]
          and len(set(fork["histories"])) == 1 and child.request != sibling.request, "independent equal-fork histories disagree")
    history = parse_history(fork["timeline"], fork["histories"][0].encode("ascii"))
    check(history.forks[-1] == (common.timeline, common.end) and
          len({(a.system, a.database) for a in (common, excluded, child, sibling)}) == 1 and
          child.ancestry == sibling.ancestry == ancestry_digest(history.forks), "equal-history fork or identity disagrees")
    alternate = fork["alternate_sample"]
    declared_history = dict(tli=history.tli, forks=[list(item) for item in history.forks])
    for sampled in (fork["designated_sample"], alternate):
        independent = sampled["observation"]
        need(sampled["recovery"] and independent is not None, "missing independent standby history")
        check(independent["history"] == declared_history and
              (int(independent["system"]), independent["database"]) == (common.system, common.database),
              "standby history or database identity differs")
        check_replay_prefix(independent, declared_history, independent["completed"], "equal-fork")
        check_replay_prefix(independent, declared_history, independent["started"], "equal-fork")
    need(fork["designated_sample"]["rows"] == [expected_receipt(child)] and not alternate["rows"] and
         fork["alternate_own"] == [expected_receipt(sibling)] and not fork["designated_other"] and
         fork["alternate_common"] == [expected_receipt(common)], "branch-specific committed effects are missing")
    check(fork["dials_before"] == fork["dials_after"], "the excluded route was dialed")
    results.compare(f"{seed}-equal-fork", fork["refusal"], "AUTHORITY_UNKNOWN", numeric_baseline(alternate, child),
                    lost=child.token, baseline_at_ns=alternate["at_ns"])
    fork_reads = rows(root, "fork-reads")
    observed = keyed(fork_reads, "case")
    need([row["case"] for row in fork_reads] == [entry["case"] for entry in plan("fork", seed)],
         "fork read coverage or order differs from the seed")
    for case, row in observed.items():
        monotonic(row["events"], row["started_ns"], row["finished_ns"])
        anchor = parse_exact_token(row["token"])
        if case in {"stable-fork", "authority-replaced"}:
            check(anchor == excluded and row["final"]["replay"] >= excluded.end and not row["final"]["rows"],
                  "excluded COMMIT lacks an independently absent row")
            if case == "authority-replaced":
                change = one(row["changed"], "authority change")
                need(change["before"] == row["policy_before"] and change["after"] == row["policy_after"] and
                     change["before"] != change["after"] and row["started_ns"] < change["at_ns"] < row["finished_ns"],
                     "authority revision did not change before the result")
                oracle = "TOPOLOGY_CHANGED"
            else:
                check(row["policy_before"] == row["policy_after"], "authority changed during stable fork")
                oracle = "DIVERGED"
            results.read(f"{seed}-{case}", row, excluded, oracle, lost=True)
        elif case == "sibling-branch":
            # The negative control: the same timeline, fork point and ancestry
            # digest as the designated branch, replay past its COMMIT, but its
            # effects exist only on the excluded promotion.
            check(anchor == sibling and row["policy_before"] == row["policy_after"] and
                  row["final"]["replay"] >= sibling.end and not row["final"]["rows"],
                  "excluded sibling COMMIT lacks an independently absent row")
            results.read(f"{seed}-{case}", row, sibling, equal_fork_oracle(row["response"]["outcome"]), lost=True)
        else:
            check(anchor == (common if case == "inherited" else child), "wrong fork control dependency")
            covered_read(row, anchor)
            results.read(f"{seed}-{case}", row, anchor, "SATISFIED")
    ownership = keyed(rows(root, "ownership"), "kind")
    need(set(ownership) == {"read", "capture"}, "session ownership cases missing")
    for kind, row in ownership.items():
        ownership_case(results, seed, kind, row, common, child)


def audit_cancellation(root, results, seed):
    schedule = plan("cancellation", seed)
    cancellations = rows(root, "read-cancellation")
    need([(case["boundary"], case["mode"], case["delay_ms"], case["read"]["isolation"]) for case in cancellations] ==
         [(entry["boundary"], entry["mode"], entry["delay_ms"], entry["isolation"]) for entry in schedule["reads"]],
         "read interruptions differ from the seeded schedule")
    need({(case["boundary"], case["mode"]) for case in cancellations} ==
         {(boundary, mode) for boundary in READ_BOUNDARIES for mode in read_modes(boundary)},
         "incomplete read cancellation and timeout phase coverage")
    for case in cancellations:
        boundary = case["boundary"]
        anchor = genuine(case["proof"])
        row = case["read"]
        check(anchor.token == row["token"] == case["retry"]["token"], "wrong interruption dependency")
        monotonic(row["events"], row["started_ns"], row["finished_ns"])
        witness = case["witnesses"]
        error_event = one(phase_events(row["events"], "read_error"), "native query cancellation")
        need(error_event["sqlstate"] == "57014", "missing PostgreSQL query cancellation SQLSTATE")
        if boundary == "wait-statement-timeout":
            deadline = one([w for w in witness if "deadline_started_ns" in w], "WAIT statement deadline")
            active = one([w for w in witness if "seen" in w], "active WAIT before statement timeout")["seen"]
            activity = one(active["activity"], "active WAIT")
            need(activity[1] == "active" and activity[2].startswith("WAIT FOR LSN") and
                 deadline["deadline_started_ns"] < active["at_ns"] < error_event["at_ns"] and
                 (case["delay_ms"]-2)*1_000_000 <= error_event["at_ns"]-deadline["deadline_started_ns"] < row["wait_ms"]*1_000_000,
                 "statement timeout did not precede the native WAIT deadline")
        elif boundary != "waiting":
            error = one([w for w in witness if "sqlstate" in w], "interrupted boundary SQL")
            need(error["sqlstate"] == "57014", "no query cancellation SQLSTATE")
            if case["mode"] == "statement-timeout":
                need(error["elapsed_ms"] >= case["delay_ms"] - 2, "statement timeout deadline was not reached")
        if case["mode"] == "cancel":
            delivery = one([w for w in witness if "delivered" in w], "active cancellation delivery")
            active = one(delivery["seen"]["activity"], "active backend witness")
            need(delivery["delivered"] and active[0] == row["backend"] and active[1] == "active" and
                 active[2].startswith("WAIT FOR LSN" if boundary == "waiting" else "SELECT pg_sleep"),
                 "the intended active SQL was not cancelled")
        if boundary not in {"waiting", "wait-statement-timeout"}:
            gated = [event for event in row["events"] if event["phase"] == boundary]
            if boundary == "before_history":
                gated = [event for event in gated if event["stage"] == "initial"]
            elif boundary == "release":
                gated = [event for event in row["events"] if event["phase"] == "before_history" and event["stage"] == "release"]
            need(one(gated, "requested cancellation phase")["at_ns"] < error_event["at_ns"], "cancellation preceded its phase")
        results.read(f"{seed}-cancel-{boundary}-{case['mode']}", row, anchor, "CANCELLED")
        covered_read(case["retry"], anchor)
        results.read(f"{seed}-retry-{boundary}-{case['mode']}", case["retry"], anchor, "SATISFIED")

    progress_rows = rows(root, "read-progress")
    progress = keyed(progress_rows, "boundary")
    need([(case["boundary"], case["read"]["isolation"]) for case in progress_rows] ==
         [(entry["boundary"], entry["isolation"]) for entry in schedule["progress"]] and
         set(progress) == set(REPLAY_BOUNDARIES), "replay progression differs from the seeded schedule")
    for boundary, case in progress.items():
        anchor = genuine(case["origin"])
        witness = one(case["witness"], "actual replay progression")
        marker = genuine(witness["marker"])
        row = case["read"]
        gate = one(phase_events(row["events"], boundary), "replay progression phase")
        need(gate["at_ns"] <= witness["before"]["at_ns"] < witness["after"]["at_ns"] < row["finished_ns"] and
             anchor.end <= witness["before"]["replay"] < marker.end <= witness["after"]["replay"],
             "replay progression did not occur at the selected boundary")
        covered_read(row, anchor)
        results.read(f"{seed}-replay-{boundary}", row, anchor, "SATISFIED")

    changed = one(rows(root, "authority-wait"), "authority replacement during WAIT")
    anchor = genuine(changed["origin"])
    row = changed["read"]
    witness = one(changed["witnesses"], "authority replacement while WAIT active")
    active = one(witness["active"]["activity"], "active WAIT")
    need(active[1] == "active" and active[2].startswith("WAIT FOR LSN") and
         row["started_ns"] < witness["at_ns"] < row["finished_ns"] and
         witness["before"] == row["policy_before"] and witness["after"] == row["policy_after"] and
         witness["before"] != witness["after"] and row["final"]["replay"] >= anchor.end and
         row["endpoint"] in witness["readers_before"] and witness["readers_before"] != witness["readers_after"],
         "authority replacement during WAIT was not witnessed")
    results.read(f"{seed}-authority-wait", row, anchor, "TOPOLOGY_CHANGED")
    covered_read(changed["retry"], anchor)
    results.read(f"{seed}-authority-wait-retry", changed["retry"], anchor, "SATISFIED")


def completed(proof, expected):
    need(proof is not None, "missing transaction identifier and durable outcome")
    check(proof["status"] == expected, "independent transaction status disagreed")
    expected_kind = "COMMIT" if expected == "committed" else "ABORT"
    record = one([r for r in proof["records"] if r["kind"] == expected_kind], "transaction WAL record")
    check(record["xid"] == proof["xid"] & 0xFFFFFFFF and record["end"] <= proof["flush"],
          "transaction WAL record does not match the transaction")
    rows_expected = [[proof["request"], f"op-{proof['request']}", str(proof["xid"])]] if expected == "committed" else []
    check(proof["rows"] == rows_expected, "transaction receipt disagrees with durable outcome")
    return record


# What the driver itself adds to the record of a capture.
DRIVER_EVENTS = {"capture-started", "disconnect-requested", "disconnect-completed", "capture-returned"}


def client_steps(events):
    """The steps of the client in the record of a capture, which ends with the driver's own event."""
    check(events[-1]["phase"] == "capture-returned", "the client took a step after its capture had returned")
    return [event for event in events if event["phase"] not in DRIVER_EVENTS]


def commit_case(results, seed, phase, row):
    """One capture that the fixture interrupted at this boundary of its transaction."""
    phases = {e["phase"] for e in row["events"]}
    begun = one(phase_events(row["events"], "capture-started"), "capture start")["at_ns"]
    returned = one(phase_events(row["events"], "capture-returned"), "capture return")["at_ns"]
    check(begun < returned, "capture event order disagrees")
    def stamp(phase):
        return one(phase_events(row["events"], phase), phase)["at_ns"]

    check(phase == "during-cancel" or not row["response"]["token"], "interrupted capture exposed a token")
    baseline = "NOT_APPLICABLE"
    baseline_at = None
    if phase in {"during", "during-cancel", "after", "before_take-timeout"}:
        record = completed(row["proof"], "committed")
        if phase in {"during", "during-cancel"}:
            witness = one(row["witnesses"], "active synchronous COMMIT")
            need(witness["active"] == [["active", "COMMIT", "SyncRep"]] and
                 any(r["kind"] == "COMMIT" and r["end"] == record["end"] for r in witness["durable"]["records"]),
                 "missing durable COMMIT with unacknowledged client result")
            position = witness["standby"]["replay"]
            baseline = "SATISFIED" if position >= record["end"] else "BEHIND"
            baseline_at = witness["standby"]["at_ns"]
            if phase == "during":
                check("committed" not in phases and stamp("before_commit") <= witness["at_ns"] <
                      stamp("disconnect-requested") < returned, "transport loss did not interrupt COMMIT")
                outcome = "COMMIT_UNKNOWN"
            else:
                need(witness["cancel_delivered"] and "committed" in phases, "synchronous cancellation was not acknowledged")
                anchor = genuine(row["exact"])
                check(row["response"]["token"] == anchor.token and anchor.end == record["end"],
                      "acknowledged COMMIT after cancellation had a different token")
                outcome = "EXACT"
        else:
            need("committed" in phases, "COMMIT acknowledgement missing")
            if phase == "after":
                check(stamp("committed") < stamp("disconnect-requested") < returned,
                      "transport loss preceded COMMIT acknowledgement")
            else:
                witness = one(row["witnesses"], "token-retrieval deadline")
                need(stamp("committed") <= stamp("before_take") < witness["at_ns"] < returned and
                     witness["elapsed_ms"] >= row["delay_ms"]-2 and "captured" not in phases,
                     "post-COMMIT deadline did not precede token retrieval")
            position = row["standby"]["replay"]
            baseline = "SATISFIED" if position >= record["end"] else "BEHIND"
            baseline_at = row["standby"]["at_ns"]
            outcome = "COMMITTED_NO_TOKEN"
    elif phase in {"before", "rollback-ack", "before_commit"}:
        completed(row["proof"], "aborted")
        check("committed" not in phases and not row["rows"], "pre-commit cancellation left a committed effect")
        if phase == "before":
            check(stamp("before_commit") < stamp("disconnect-requested") <= stamp("disconnect-completed") < returned,
                  "connection did not close before sending COMMIT")
        elif phase == "rollback-ack":
            witness = one(row["witnesses"], "failed transaction statement")
            need(witness["sqlstate"] == "22012" and stamp("before_commit") < witness["at_ns"] <
                 stamp("commit_rolled_back") < returned, "acknowledged rollback was not witnessed")
        outcome = "TOPOLOGY_CHANGED" if phase == "before" else "WRITE_FAILED"
    else:
        check(row["proof"] is None and not row["rows"] and "before_commit" not in phases,
              "earlier interrupted capture reached COMMIT")
        outcome = "WRITE_FAILED"
    if phase in WRITE_BOUNDARIES:
        witness = one(row["witnesses"], "write boundary SQLSTATE")
        need(witness["sqlstate"] == "57014" and witness["elapsed_ms"] >= row["delay_ms"] - 2,
             "write boundary timeout was not witnessed")
    results.compare(f"{seed}-commit-{phase}", row["response"]["outcome"], outcome, baseline, baseline_at_ns=baseline_at)
    state = ("UNKNOWN" if outcome == "COMMIT_UNKNOWN" else
             "COMMITTED" if outcome in {"EXACT", "COMMITTED_NO_TOKEN"} else "NOT_COMMITTED")
    # A cancelled wait for the synchronous standby ends with COMMIT, and with a warning.
    results.wrote(f"{seed}-commit-{phase}", row["response"], row["request"], state, held(row["rows"]),
                  client_steps(row["events"]), row["backend"], warnings=("01000",) * (phase == "during-cancel"),
                  reason=INTERRUPTED.get(phase))


def audit_commit(root, results, seed):
    boundaries = rows(root, "commit-boundaries")
    cases = keyed(boundaries, "phase")
    need([(row["phase"], row["delay_ms"]) for row in boundaries] ==
         [(entry["phase"], entry["delay_ms"]) for entry in plan("commit", seed)] and set(cases) == set(COMMIT_CASES),
         "write boundaries differ from the seeded schedule")
    for phase, row in cases.items():
        commit_case(results, seed, phase, row)
    retry = one(rows(root, "commit-retry"), "fresh write/read control")
    anchor = genuine(retry["proof"])
    covered_read(retry["read"], anchor)
    results.read(f"{seed}-commit-retry", retry["read"], anchor, "SATISFIED")


def concurrent_case(results, seed, name, request, changed_ns):
    """One capture that was at work when the authority moved to another primary."""
    need(request["at_ns"] < changed_ns and request["activity"], "session was not active before promotion")
    if request["phase"] == "before_commit":
        need(request["before"]["status"] == "in progress", "pre-commit XID was not active")
        completed(request["after"], "aborted")
        expected = "TOPOLOGY_CHANGED"
        baseline, lost = "NOT_APPLICABLE", None
    else:
        completed(request["before"], "committed")
        record = completed(request["after"], "committed")
        expected = "COMMITTED_NO_TOKEN"
        target = request["target"]
        baseline = "SATISFIED" if target["replay"] >= record["end"] else "BEHIND"
        lost = (seed, name)
    check(not request["promoted_rows"] and request["response"]["token"] is None, "old authority disclosed a token")
    check(not request["target"]["rows"], "discarded branch receipt survived on the new authority")
    results.compare(f"{seed}-{name}", request["response"]["outcome"], expected, baseline, lost=lost,
                    baseline_at_ns=request["target"]["at_ns"] if lost else None)
    results.wrote(f"{seed}-{name}", request["response"], name,
                  "COMMITTED" if expected == "COMMITTED_NO_TOKEN" else "NOT_COMMITTED",
                  held(request["after"]["rows"]), request["trace"], request["backend"], reason="GENERATION")


def audit_concurrent(root, results, seed):
    row = one(rows(root, "concurrent-capture"), "concurrent capture witnesses")
    check(row["before_policy"] != row["after_policy"] and row["history"]["forks"][-1][1] == row["fork"],
          "selected authority and historical branch did not change")
    requests = row["requests"]
    need({name: request["phase"] for name, request in requests.items()} ==
         {entry["request"]: entry["boundary"] for entry in plan("concurrency", seed)},
         "capture sessions differ from the seeded schedule")
    need(len(requests) == 4 and len({r["backend"] for r in requests.values()}) == 4 and
         Counter(r["phase"] for r in requests.values()) == {"before_commit": 2, "committed": 2},
         "capture concurrency did not cover four independent active sessions")
    for name, request in requests.items():
        concurrent_case(results, seed, name, request, row["changed_ns"])
    anchor = genuine(row["positive"])
    covered_read(row["read"], anchor)
    results.read(f"{seed}-new-authority", row["read"], anchor, "SATISFIED")


def application_ownership_case(results, seed, kind, row, anchors):
    """The same for two requests of the application."""
    overlap = one(row["overlaps"], "overlapping application operation")
    need(row["start_ns"] < overlap["start_ns"] <= overlap["end_ns"] < row["finished_ns"],
         "application requests did not overlap")
    check(overlap["traces_before"] == overlap["traces_after"], "application contender entered the protocol")
    if kind == "read":
        check(row["first"]["outcome"] == row["sequential"]["outcome"] == "SATISFIED" and
              row["first"]["rows"] == [[400, 50]] and row["sequential"]["rows"] == [[1400, 60]] and
              overlap["response"]["rows"] is None, "application read ownership disagreed")
        for name, answer, request in (("first", row["first"], "common"),
                                      ("sequential", row["sequential"], "horizon"),
                                      ("contender", overlap["response"], "horizon")):
            results.answered(f"{seed}-app-ownership-read-{name}", answer, answer["rows"], anchors[request],
                             CONTENDED.get(name, ()))
        outcome = overlap["response"]["outcome"]
        baseline = "SATISFIED" if overlap["target"]["completed"]["end"] >= anchors["horizon"].end else "BEHIND"
    else:
        anchor = parse_exact_token(row["token"])
        record = row["record"]
        check(row["outcome"] == "EXACT" and row["outer"] == [[1500, 70]] and not row["inner"] and
              not overlap["has_dependency"] and record["outcome"] == "VERIFIED" and
              record["observed"]["end"] == anchor.end,
              "application capture ownership disagreed")
        # These rows do not name their transaction.  The COMMIT record at the token's place does.
        written = [dict(value=value, xid=record["observed"]["xid"]) for value in row["outer"]]
        results.wrote(f"{seed}-app-ownership-capture-first", row, "app-outer", "COMMITTED", written, row["trace"],
                      row["backend"])
        results.wrote(f"{seed}-app-ownership-capture-contender", overlap, "app-inner", "NOT_STARTED", row["inner"],
                      overlap["trace"], overlap["backend"], CONTENDED["contender"])
        outcome = overlap["outcome"]
        baseline = "NOT_APPLICABLE"
    results.compare(f"{seed}-app-ownership-{kind}", outcome, "UNSUPPORTED", baseline,
                    baseline_at_ns=overlap.get("sampled_ns"))


def audit_application(root, results, seed):
    writes = keyed(rows(root, "app-writes"), "request")
    anchors = {request: verify_write(row) for request, row in writes.items()}
    for row in writes.values():
        verify_state(row)
    fork = one(rows(root, "app-fork"), "application fork")
    observations = keyed(rows(root, "app-fault-observations"), "case")
    reads = keyed(rows(root, "app-reads"), "case")
    need(set(reads) == set(observations) == {"inherited", "stable-fork", "authority-replaced"},
         "application fault controls incomplete")
    need([(row["case"], reads[row["case"]]["isolation"]) for row in rows(root, "app-fault-observations")] ==
         [(entry["case"], entry["isolation"]) for entry in plan("application", seed)],
         "application controls differ from the seeded schedule")
    for case, row in reads.items():
        check_known_writes(row, writes)
        anchor = anchors[row["request"]]
        check(row["token"] == anchor.token and observations[case]["actual"] == [[400, 50]],
              "independent application row or dependency disagreed")
        sampled = observations[case]
        need(sampled["at_ns"] >= row["finished_ns"], "application comparison was not sampled after the read")
        final = sampled["final"]["completed"]["end"]
        baseline = "SATISFIED" if final >= anchor.end else "BEHIND"
        if case == "inherited":
            audit_satisfied(row, writes, anchors, Counter(), "common")
            oracle, lost = "SATISFIED", None
        elif case == "stable-fork":
            audit_diverged(row, writes, anchors, fork)
            oracle, lost = "DIVERGED", anchor.token
        else:
            change = one(observations[case]["changed"], "application authority replacement")
            need(change["before"] == row["policy_before"] and change["after"] == row["policy_after"] and
                 change["before"] != change["after"] and row["started_ns"] < change["at_ns"] < row["finished_ns"] and
                 change["readers_before"] != change["readers_after"],
                 "application authority did not change materially during the read")
            check(fork["excluded_token"] == row["token"] and not any(e["phase"] == "application_snapshot" for e in row["events"]),
                  "application divergence control reached SELECT")
            oracle, lost = "TOPOLOGY_CHANGED", anchor.token
        results.compare(f"{seed}-application-{case}", row["outcome"], oracle, baseline, lost=lost,
                        receipt_matches=row["rows"] == ([[400, 50]] if oracle == "SATISFIED" else None),
                        baseline_at_ns=sampled["at_ns"])
        results.follows(f"{seed}-application-{case}", row, row["rows"], row["events"], row["backend"])
    ownership = keyed(rows(root, "app-ownership"), "kind")
    need(set(ownership) == {"read", "capture"}, "application session ownership cases missing")
    for kind, row in ownership.items():
        application_ownership_case(results, seed, kind, row, anchors)


def audit(root, runtime_roots, manifest):
    source_hash = hashlib.sha256(manifest.read_bytes()).hexdigest()
    results = Results()
    runtime = [audit_runtime(directory, source_hash, results) for directory in runtime_roots]
    summary = read_json(root / "result.json")
    check(summary["source_manifest_sha256"] == source_hash and summary["result"] == "COMPLETE", "fault run identity mismatch")
    seeds = summary["seeds"]
    groups = {(seed, name) for seed in seeds for name in ("fork", "cancellation", "commit", "concurrency", "application")}
    need(len(summary["groups"]) == len(groups) and {(item["seed"], item["group"]) for item in summary["groups"]} == groups,
         "fixture lifecycle evidence incomplete")
    check(all(item["cleanup"] == "complete" for item in summary["groups"]), "fixture cleanup incomplete")
    builds = []
    for seed in seeds:
        for name, action in (("fork", audit_fork), ("cancellation", audit_cancellation),
                             ("commit", audit_commit), ("concurrency", audit_concurrent),
                             ("application", audit_application)):
            directory = root / str(seed) / name
            build = one(rows(directory, "build"), "build identity")
            check(build["source_manifest_sha256"] == source_hash, "fault group source mismatch")
            builds.append((build["postgres_sha256"], build["extension_sha256"]))
            check_schedule(one(rows(directory, "schedule"), "fault schedule"), name, seed)
            action(directory, results, seed)
    need(builds and len(set(builds)) == 1 and all((pg, ext) == builds[0] for _, pg, ext in runtime),
         "qualification used differing PostgreSQL or extension builds")
    return dict(**results.summary(), seeds=seeds, runtime_seeds=[seed for seed, _, _ in runtime],
                source_manifest_sha256=source_hash, postgres_sha256=builds[0][0], extension_sha256=builds[0][1])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--runtime", type=Path, required=True, action="append")
    parser.add_argument("--source-manifest", type=Path, required=True)
    args = parser.parse_args()
    return audit_command(lambda: audit(args.root, args.runtime, args.source_manifest))


if __name__ == "__main__":
    raise SystemExit(main())
