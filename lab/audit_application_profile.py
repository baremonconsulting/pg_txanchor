#!/usr/bin/env python3
"""Independently audit the bounded application-table proof from raw observations."""

import argparse
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

from audit_core import read_findings, write_findings
from audit_direct_protocol import branch_interval, check_replay_prefix
from audit_lineage import MissingEvidence, audit_command, check, keyed, rows
from lineage import ancestry_digest, parse_exact_token

@dataclass(frozen=True)
class ExpectedRead:
    outcome: str
    request: str
    operation: str
    isolation: str
    key: int
    latest: str | None = None


ISOLATIONS = (("rc", "read committed", 100), ("rr", "repeatable read", 110))
STOCK = {
    "q03-held-transaction": ExpectedRead("UNSUPPORTED", "held-read-dependency", "insert", "repeatable read", 200),
    "wait-read": ExpectedRead("SATISFIED", "wait-dependency", "insert", "repeatable read", 201, "wait-dependency"),
    "concurrent-read": ExpectedRead("SATISFIED", "held-read-dependency", "insert", "repeatable read", 200, "held-read-dependency"),
}
for label, isolation, key in ISOLATIONS:
    for operation in ("insert", "update", "delete"):
        request = f"{label}-{operation}"
        STOCK[f"q01-{operation}-{label}"] = ExpectedRead("SATISFIED", request, operation, isolation, key, request)
    for operation in ("update", "delete"):
        STOCK[f"q02-later-{operation}-{label}"] = ExpectedRead("SATISFIED", f"{label}-insert", "insert",
                                                             isolation, key, f"{label}-{operation}")
LOSSLESS = {f"q05-inherited-{label}": ExpectedRead("SATISFIED", "common", "insert", isolation, 400, "common")
            for label, isolation, _ in ISOLATIONS}
LOSSY = LOSSLESS | {f"q05-diverged-{label}": ExpectedRead("DIVERGED", "lost", "update", isolation, 400)
                    for label, isolation, _ in ISOLATIONS}
BARRIER = {"q04-in-flight": ExpectedRead("TOPOLOGY_CHANGED", "barrier-common", "insert", "repeatable read", 501)}
SNAPSHOT = re.compile(r"([0-9]+):([0-9]+):([0-9,]*)\Z")
TUPLE_ID = re.compile(r"\([0-9]+,[0-9]+\)\Z")


def need(condition, message):
    if not condition:
        raise MissingEvidence(message)


def assert_record_header(record, a, label):
    check((record["start"], record["end"], record["xid"], record["manager"], record["kind"]) ==
          (a.start, a.end, a.xid & 0xFFFFFFFF, "Transaction", "COMMIT"),
          f"{label}: decoded COMMIT header differs from token")
    if "commit_time_us" in record:
        check(record["commit_time_us"] == a.commit_time_us, f"{label}: decoded COMMIT time differs from token")


def assert_record(check_record, a, label):
    need(check_record["outcome"] == "VERIFIED" and check_record["observed"] is not None,
         f"{label}: genuine COMMIT observation unavailable")
    record = check_record["observed"]
    need("commit_time_us" in record, f"{label}: genuine COMMIT time unavailable")
    assert_record_header(record, a, label)


def audit_target_record(target_record, record, label):
    if target_record["outcome"] == "VERIFIED":
        assert_record(target_record, record, label)
        return "target_wal_verified"
    need(target_record["outcome"] != "WAL_PRIVILEGE_UNKNOWN", f"{label}: independent observer lacks WAL privilege")
    check(target_record["outcome"] == "WAL_UNKNOWN", f"{label}: contradictory target COMMIT record")
    # A missing segment or undecodable timestamp is optional diagnostic
    # evidence. Every available header field still has to agree.
    if target_record["observed"] is not None:
        assert_record_header(target_record["observed"], record, label)
    return "target_wal_unknown"


def verify_write(row, *, receipt=False):
    """The write that a token names, from the rows and the WAL of its writer.  A receipt also names its
    transaction."""
    a = parse_exact_token(row["token"])
    label = row["request"]
    check(a.request == label and (row["system"], row["database"]) == (a.system, a.database),
          f"{label}: write identity differs")
    check(row["begun_ns"] < row["captured_ns"] <= row["observed_ns"], f"{label}: inconsistent write timing")
    assert_record(row["commit"], a, label)
    origin = branch_interval(row["origin"], a.timeline)
    need(origin is not None, f"{label}: originating history missing")
    check(origin[0] <= a.start < a.end <= origin[1] and
          ancestry_digest(tuple(origin[2])) == a.ancestry, f"{label}: origin interval differs")
    returned = row["returned"]
    check(len(returned) == 3 and returned[0] == row["key"] and TUPLE_ID.fullmatch(returned[2]),
          f"{label}: missing exact tuple evidence")
    heap, = row["heap"]
    check((heap["operation"], heap["ctid"], heap["xid"]) ==
          (row["operation"], returned[2], a.xid & 0xFFFFFFFF) and heap["start"] < heap["end"] <= a.start,
          f"{label}: heap WAL evidence differs")
    before, after = row["before"], row["after"]
    expected = [[row["key"], row["value"], *([a.xid] if receipt else [])]]
    check(not receipt or row["operation"] == "insert", f"{label}: a receipt is inserted")
    if row["operation"] == "insert":
        check(before == [] and after == expected and returned[:2] == expected[0][:2],
              f"{label}: incorrect independent insert observation")
    elif row["operation"] == "update":
        check(len(before) == 1 and before[0][0] == row["key"] and after == expected and
              returned[:2] == expected[0], f"{label}: incorrect independent update observation")
    elif row["operation"] == "delete":
        check(len(before) == 1 and before[0] == returned[:2] and after == [],
              f"{label}: incorrect independent delete observation")
    else:
        raise RuntimeError(f"{label}: unknown write operation")
    return a


def verify_state(row):
    """The state and the token that the client reported for a write, against its decoded row version."""
    differs = write_findings(row, row["trace"], row["heap"], backend=row["backend"])
    check(not differs, f"{row['request']}: {differs}")


def in_authoritative_history(a, origin_history, authority):
    bound = branch_interval(authority, a.timeline)
    original = branch_interval(origin_history, a.timeline)
    need(bound is not None and original is not None, "required authoritative history missing")
    check(bound[2] == original[2] and ancestry_digest(tuple(bound[2])) == a.ancestry,
          "independent origin ancestry does not match the declared history")
    return bound[0] <= a.start < a.end <= bound[1]


def phase(row, name):
    events = [event for event in row["events"] if event["phase"] == name or
              (name == "release" and event["phase"] == "replay" and event["stage"] == "release")]
    need(len(events) == 1, f"{row['case']}: missing or duplicate {name} observation")
    return events[0]


def snapshot_horizon(row):
    recorded = phase(row, "application_snapshot")["snapshot"]
    match = SNAPSHOT.fullmatch(recorded)
    need(match is not None, f"{row['case']}: snapshot horizon unavailable")
    xmin, xmax = map(int, match.groups()[:2])
    need(3 <= xmin <= xmax, f"{row['case']}: invalid snapshot horizon")
    return xmin


def independent_observation(row, name):
    obs = row["observations"].get(name)
    need(obs is not None and obs["history"] is not None, f"{row['case']}: missing independent {name} observation")
    check(obs["endpoint"] == row["reader_port"] and obs["backend"] != row["backend"] and obs["recovery"] and
          (obs["system"], obs["database"]) == (row["authority"]["system"], row["authority"]["database"]),
          f"{row['case']}: independent observation has the wrong identity")
    return obs


def check_read_sequence(row):
    names = ("pre_snapshot", "transaction_open", "application_snapshot", "before_release", "release")
    observed = ["release" if e["phase"] == "replay" and e["stage"] == "release" else e["phase"]
                for e in row["events"]]
    check(tuple(name for name in observed if name in names) == names,
          f"{row['case']}: application read has missing or reordered phases")
    check(phase(row, "transaction_open")["isolation"] == phase(row, "application_snapshot")["isolation"] == row["isolation"],
          f"{row['case']}: isolation differs")
    initial = phase(row, "pre_snapshot")["observation"]
    final = phase(row, "release")["observation"]
    for observation in (initial, final):
        check((observation["system"], observation["database"], observation["endpoint"], observation["backend"]) ==
              (row["authority"]["system"], row["authority"]["database"], row["reader"], row["backend"]) and
              observation["recovery"], f"{row['case']}: backend lease changed")
    return initial, final


def check_known_writes(row, writes):
    case = row["case"]
    cutoff = row["write_cutoff_ns"]
    check(cutoff <= row["started_ns"] < row["finished_ns"], f"{case}: invalid read timing")
    relevant = {request: write for request, write in writes.items()
                if write["key"] == row["key"] or request == row["request"]}
    expected = {request for request, write in relevant.items() if write["observed_ns"] <= cutoff}
    requests = row["write_requests"]
    check(len(requests) == len(set(requests)) and set(requests) == expected and row["request"] in expected,
          f"{case}: incomplete write lineage")
    for request in relevant.keys() - expected:
        need(relevant[request]["begun_ns"] > row["finished_ns"],
             f"{case}: relevant write {request} overlapped the oracle's observation interval")


def audit_satisfied(row, writes, anchors, counts, latest):
    case = row["case"]
    a = anchors[row["request"]]
    approved = row["authority"]["history"]
    candidate_initial, candidate_final = check_read_sequence(row)
    before = independent_observation(row, "pre_snapshot")
    snapshot = independent_observation(row, "application_snapshot")
    final = independent_observation(row, "before_release")
    for observation in (before, snapshot, candidate_initial):
        check_replay_prefix(observation, approved, observation["completed"], case)
    for observation in (final, candidate_final):
        check_replay_prefix(observation, approved, observation["completed"], case)
        check_replay_prefix(observation, approved, observation["started"], case)
    ends = [observation["completed"]["end"] for observation in
            (candidate_initial, before, snapshot, final, candidate_final)]
    check(a.end <= ends[0] and ends == sorted(ends) and
          all(observation["completed"]["end"] <= observation["started"]["end"]
              for observation in (final, candidate_final)) and
          row["policy_before"] == row["policy_after"] == row["revision"], f"{case}: covering preflight or authority absent")
    check(row["validity"] == candidate_final, f"{case}: returned validity observation differs")
    check(in_authoritative_history(a, writes[a.request]["origin"], approved), f"{case}: genuine anchor excluded")
    xmin = snapshot_horizon(row)
    applicable = []
    requests = row["write_requests"]
    need(set(row["record_checks"]) == set(requests), f"{case}: target WAL diagnostics incomplete")
    for request in requests:
        write = writes[request]
        record = anchors[request]
        check(write["key"] == row["key"] or request == a.request, f"{case}: unrelated key in oracle")
        if not in_authoritative_history(record, write["origin"], approved):
            check(request != a.request, f"{case}: excluded dependency")
            continue
        # pg_current_snapshot on recovery is not a complete list of in-progress
        # XIDs. A below-xmin horizon alone is also insufficient: require the
        # independent actual COMMIT and authoritative replay. Target WAL
        # inspection supplies an additional check when it is available.
        need(record.xid < xmin, f"{case}: XID {request} has no conclusive snapshot horizon")
        need(before["completed"]["end"] >= record.end and snapshot["completed"]["end"] >= record.end,
             f"{case}: independent target replay did not cover {request}")
        diagnostic = audit_target_record(row["record_checks"][request], record, f"{case}/{request} target")
        counts[diagnostic] += 1
        if write["key"] == row["key"]:
            applicable.append((record.end, write))
    check(applicable, f"{case}: no independently proved application lineage")
    check(len({end for end, _ in applicable}) == len(applicable), f"{case}: ambiguous commit order")
    expected_rows = []
    ordered = sorted(applicable, key=lambda x: x[0])
    for _, write in ordered:
        check(write["before"] == expected_rows, f"{case}: application history has a gap")
        expected_rows = write["after"]
    last_write = ordered[-1][1]
    check(last_write["request"] == latest, f"{case}: expected latest write missing")
    if latest != a.request:
        check(last_write["before"] != last_write["after"], f"{case}: later application effect missing")
    held = phase(row, "application_snapshot")
    check(held["key"] == row["key"] and held["rows"] == expected_rows == row["rows"],
          f"{case}: application payload differs from the independent commit/snapshot oracle")


def audit_diverged(row, writes, anchors, fork):
    case = row["case"]
    a = anchors[row["request"]]
    approved = row["authority"]["history"]
    before = independent_observation(row, "initial")
    after = independent_observation(row, "final")
    for observation in (before, after):
        check_replay_prefix(observation, approved, observation["completed"], case)
        check_replay_prefix(observation, approved, observation["started"], case)
    check(not in_authoritative_history(a, writes[a.request]["origin"], approved),
          f"{case}: DIVERGED did not exclude a genuine record")
    inherited = parse_exact_token(fork["fork_token"])
    check(fork["excluded_token"] == row["token"] and approved["forks"][-1] == [inherited.timeline, inherited.end]
          and a.timeline == inherited.timeline and a.end > inherited.end,
          f"{case}: exact genuine fork/loss boundary differs")
    validity = row["validity"]
    check(row["policy_before"] == row["policy_after"] == row["revision"] and validity is not None and
          (validity["system"], validity["database"], validity["endpoint"], validity["backend"], validity["recovery"]) ==
          (row["authority"]["system"], row["authority"]["database"], row["reader"], row["backend"], True),
          f"{case}: divergence validity evidence missing")
    check_replay_prefix(validity, approved, validity["completed"], case)
    check_replay_prefix(validity, approved, validity["started"], case)
    check(not any(e["phase"] == "application_snapshot" for e in row["events"]),
          f"{case}: divergence reached the application SELECT")


def audit_fork(fork, group, writes, anchors, reads):
    inherited = anchors["common"]
    history = fork["history"]
    check(fork["mode"] == group and fork["fork_token"] == inherited.token and
          history["forks"][-1] == [inherited.timeline, inherited.end] and
          in_authoritative_history(inherited, writes[inherited.request]["origin"], history),
          f"{group}: genuine inherited fork boundary missing")
    for row in reads.values():
        check(row["authority"]["history"] == history, f"{group}: recorded authority differs")
        if row["outcome"] == "SATISFIED":
            check(row["token"] == inherited.token, f"{group}: inherited witness differs")
    if group == "lossless":
        check(fork["excluded_token"] is None, "lossless promotion has an excluded dependency")
    else:
        lost = anchors["lost"]
        check(fork["excluded_token"] == lost.token and lost.timeline == inherited.timeline and
              inherited.end <= lost.start < lost.end and
              not in_authoritative_history(lost, writes[lost.request]["origin"], history),
              "lossy promotion lacks a genuine excluded commit")


def audit_barrier(row, writes, anchors, witness):
    case = row["case"]
    initial, final = check_read_sequence(row)
    common = parse_exact_token(witness["fork_token"])
    marker = parse_exact_token(witness["marker_token"])
    check(common.request in anchors and marker.request in anchors and row["token"] == common.token and
          anchors[common.request].token == common.token and anchors[marker.request].token == marker.token,
          f"{case}: exact write witnesses absent")
    check(witness["first_after_fork"] == dict(start=marker.start, end=marker.end,
                                             manager="Transaction", kind="COMMIT", xid=marker.xid & 0xFFFFFFFF) and
          witness["before_marker"]["completed"] == dict(end=common.end, tli=common.timeline),
          f"{case}: genuine first excluded record observation differs")
    obs = independent_observation(row, "pre_snapshot")
    bracket = witness["observed"]
    check(obs["completed"] == bracket["completed"] and obs["started"] == bracket["started"] and
          obs["history"] == bracket["history"] and
          bracket["completed"] == dict(end=common.end, tli=common.timeline) and
          bracket["started"] == dict(end=marker.end, tli=marker.timeline),
          f"{case}: in-flight replay observation disagrees")
    # The helper observer uses a new admin backend each time. Compare only the
    # paired replay positions against the candidate's final observation.
    check(initial["completed"] == bracket["completed"] and final["completed"] == bracket["completed"] and
          final["started"] == bracket["started"] and bracket["backend"] != row["backend"],
          f"{case}: candidate and independent replay evidence differ")
    approved = row["authority"]["history"]
    check(approved == witness["authority"] and approved["forks"][-1] == [common.timeline, common.end] and
          in_authoritative_history(common, writes[common.request]["origin"], approved) and
          not in_authoritative_history(marker, writes[marker.request]["origin"], approved),
          f"{case}: genuine marker is not excluded by the authoritative fork")
    held = phase(row, "application_snapshot")
    check(writes[marker.request]["after"] == [witness["expected_marker_row"]] == held["rows"] and
          writes[marker.request]["before"] != held["rows"] and row["rows"] is None,
          f"{case}: non-vacuous incompatible application effect was not held and discarded")


def core_findings(case, row):
    """How a result differs from what its cycle decided.  A session with an open transaction is refused
    before the cycle, and no other request is."""
    early = {"UNSUPPORTED:SESSION_BUSY"} if case == "q03-held-transaction" else ()
    return read_findings(dict(row, value=row["rows"]), row["events"], backend=row["backend"], early=early)


def audit_group(root, expected, source_hash):
    builds = rows(root, "build")
    need(len(builds) == 1 and builds[0]["source_manifest_sha256"] == source_hash and
         builds[0]["version"] == "postgres (PostgreSQL) 19.0" and
         builds[0]["mode"] == ("replay-barrier" if root.name == "replay-barrier" else "stock"),
         f"{root.name}: build identity evidence missing")
    roles, = rows(root, "app-roles")
    check(roles["roles"] == [
        ["txa23_reader", False, False, False, False, True, True, False, False, True, False, False, False],
        ["txa23_writer", False, False, False, False, True, True, True, True, True, True, True, True],
    ], f"{root.name}: application role isolation differs")
    writes = keyed(rows(root, "app-writes"), "request")
    anchors = {request: verify_write(row) for request, row in writes.items()}
    for row in writes.values():
        verify_state(row)
    reads = keyed(rows(root, "app-reads"), "case")
    cases = keyed(rows(root, "cases"), "case")
    need(reads.keys() == cases.keys() == expected.keys(), f"{root.name}: required read cases missing or extra")
    fork = rows(root, "app-fork")[0] if root.name in ("lossless", "lossy") else None
    witness = rows(root, "app-barrier")[0] if root.name == "replay-barrier" else None
    if fork is not None:
        audit_fork(fork, root.name, writes, anchors, reads)
    counts = dict(satisfied=0, diverged=0, refused=0, false_satisfied=0, false_diverged=0,
                  target_wal_verified=0, target_wal_unknown=0)
    for case, row in reads.items():
        expectation = expected[case]
        check(cases[case]["result"] == "PASS" and
              row["expected"] == expectation.outcome == row["outcome"] == cases[case]["outcome"],
              f"{case}: outcome mismatch")
        check((row["request"], row["isolation"], row["key"], writes[row["request"]]["operation"]) ==
              (expectation.request, expectation.isolation, expectation.key, expectation.operation),
              f"{case}: required operation or isolation witness differs")
        check(row["token"] == writes[row["request"]]["token"], f"{case}: dependency was not genuinely captured")
        check_known_writes(row, writes)
        differs = core_findings(case, row)
        check(not differs, f"{case}: the result does not follow from its cycle: {differs}")
        check(row["outcome"] == "SATISFIED" or row["rows"] is None, f"{case}: rows escaped on refusal")
        if row["outcome"] == "SATISFIED":
            audit_satisfied(row, writes, anchors, counts, expectation.latest)
            counts["satisfied"] += 1
        elif row["outcome"] == "DIVERGED":
            audit_diverged(row, writes, anchors, fork)
            counts["diverged"] += 1
        else:
            counts["refused"] += 1
            if case == "q04-in-flight":
                audit_barrier(row, writes, anchors, witness)
            elif case == "q03-held-transaction":
                # PQTRANS_INTRANS (libpq) independently recorded by the fixture.
                check(row["held_transaction"] and row["transaction_status_before"] == 2 and
                      not any(e["phase"] == "application_snapshot" for e in row["events"]),
                      "unsupported pre-existing transaction reached the protected SELECT")
    if root.name == "stock":
        load, = rows(root, "app-load")
        concurrent = reads["concurrent-read"]
        snapshot_event, = [event for event in concurrent["timing"] if event["phase"] == "application_snapshot"]
        check(load["case"] == concurrent["case"] and load["reader_backend"] == concurrent["backend"] and
              load["read_started_ns"] == concurrent["started_ns"] and load["read_finished_ns"] == concurrent["finished_ns"] and
              snapshot_event["entered_ns"] <= load["snapshot_ns"] <= snapshot_event["observed_ns"] and
              {w["request"] for w in load["writes"]} == {"load-insert-0", "load-insert-1"} and
              len({w["backend"] for w in load["writes"]}) == len(load["writes"]) == 2,
              "concurrent read or writer identities differ")
        for w in load["writes"]:
            write = writes[w["request"]]
            check(w["backend"] == write["backend"] != concurrent["backend"] and write["key"] != concurrent["key"] and
                  w["status_before"] == w["status_after"] == 2 and
                  load["read_started_ns"] < w["active_ns"] < load["snapshot_ns"] <= w["gate_released_ns"] <
                  write["captured_ns"] <= write["observed_ns"] <= w["end_ns"],
                  "concurrent write transaction did not stay active through the SELECT")
        wait = reads["wait-read"]
        check(any(e["phase"] == "preliminary" and e["verdict"] == "BEHIND" for e in wait["events"]) and
              any(e["phase"] == "wait_finished" and e["status"] == "success" for e in wait["events"]),
              "bounded WAIT was not witnessed")
    return dict(group=root.name, writes=len(writes), reads=len(reads), build=builds[0], **counts)


def audit(stock, barrier, source_manifest):
    source_hash = hashlib.sha256(source_manifest.read_bytes()).hexdigest()
    groups = [audit_group(stock / name, expected, source_hash) for name, expected in
              (("stock", STOCK), ("lossless", LOSSLESS), ("lossy", LOSSY))]
    groups.append(audit_group(barrier / "replay-barrier", BARRIER, source_hash))
    totals = {key: sum(group[key] for group in groups) for key in
              ("writes", "reads", "satisfied", "diverged", "refused", "false_satisfied", "false_diverged",
               "target_wal_verified", "target_wal_unknown")}
    return dict(result="PASS", source_manifest_sha256=source_hash, groups=groups, **totals)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stock", type=Path, required=True)
    parser.add_argument("--barrier", type=Path, required=True)
    parser.add_argument("--source-manifest", type=Path, required=True)
    args = parser.parse_args()
    return audit_command(lambda: audit(args.stock, args.barrier, args.source_manifest))


if __name__ == "__main__":
    raise SystemExit(main())
