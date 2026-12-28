"""Reconcile the direct protocol outcomes with independent writer and replay evidence."""

import argparse
import hashlib
from collections import Counter
from pathlib import Path

from audit_core import UNTRACED, read_findings
from audit_lineage import READ_OUTCOMES, audit_command, check, keyed, required_bytes, rows
from lineage import ancestry_digest, parse_exact_token, parse_lsn


STOCK_READS = {
    "G1-C5": "SATISFIED",
    "direct-RC": "SATISFIED",
    "direct-RR": "SATISFIED",
    "T24-cross-request": "INVALID_TOKEN",
    "T19": "TOPOLOGY_CHANGED",
    "T36-replace-before_history": "TOPOLOGY_CHANGED",
    "T36-replace-pre_snapshot": "TOPOLOGY_CHANGED",
    "T36-replace-transaction_open": "TOPOLOGY_CHANGED",
    "T36-replace-snapshot": "TOPOLOGY_CHANGED",
    "T36-replace-before_release": "TOPOLOGY_CHANGED",
    "T36-fresh-retry": "SATISFIED",
    "T36-after-numeric-control": "SATISFIED",
    "T30-standalone-wait": "SATISFIED",
    "T09-bounded-timeout": "TIMEOUT",
    "T09-cancelled-wait": "CANCELLED",
    "T09-disconnect": "TOPOLOGY_CHANGED",
    "T31-cancel-after-wait": "CANCELLED",
    "T31-retry": "SATISFIED",
    "T31-after-wait-fresh-retry": "SATISFIED",
    "T20b-fresh-snapshot": "SATISFIED",
    "T32-replay-reobserved": "SATISFIED",
    "T32-authority-replaced": "TOPOLOGY_CHANGED",
}
STOCK_CASES = STOCK_READS.keys() | {
    "T28-interleave", "T28-mismatch", "T21", "T21a", "direct-wrong-node-certificate", "T25b",
    "T19b", "T36-numeric-snapshot", "T30-unsafe-timeouts", "T30-held-transaction", "T20", "T20b",
}
PROMOTION_READS = {
    "T22-waiting": "TOPOLOGY_CHANGED",
    "T22-wait-finished": "TOPOLOGY_CHANGED",
    "T22-before-history": "TOPOLOGY_CHANGED",
    "T22-snapshot": "TOPOLOGY_CHANGED",
}
PROMOTION_CASES = PROMOTION_READS.keys() | {"T22a"}
BARRIER_READS = {
    "T18-authority-changed": "TOPOLOGY_CHANGED",
    "T35-inside": "SATISFIED",
    "T35-in-flight": "TOPOLOGY_CHANGED",
    "T35-completed-outside": "TOPOLOGY_CHANGED",
    "T35-inherited-on-authority": "SATISFIED",
    "authority-child-token": "SATISFIED",
    "T35-lost-on-authority": "DIVERGED",
}
BARRIER_CASES = BARRIER_READS.keys()
# What a case without a protected read has to have seen.
ANSWERS = {
    "T28-interleave": dict(nested="interleaved-b", different_backend="UNAVAILABLE:NO_TOKEN"),
    "T28-mismatch": dict(wrong_request="UNAVAILABLE:REQUEST_MISMATCH", after_mismatch="UNAVAILABLE:NO_TOKEN",
                         outcome="COMMIT_UNKNOWN"),
    "direct-wrong-node-certificate": dict(outcome="AUTHORITY_UNKNOWN"),
    "T25b": dict(sqlstate="42501"),
    "T19b": dict(barriers=5),
    "T30-unsafe-timeouts": dict(refused=[0, 0.4]),
    "T30-held-transaction": dict(sqlstate="55000"),
    "T20": dict(candidate="UNSUPPORTED", missing_receipt=True),
    "T20b": dict(candidate="UNSUPPORTED", stale_transaction_coverage="COVERED"),
    "T22a": dict(promoted_after_wait="success"),
    "T36-numeric-snapshot": dict(baseline="SATISFIED", receipt=False),
}
# The SQL driver of the lineage scenarios captured these tokens, and it binds them to no lineage.
UNBOUND_READS = BARRIER_READS.keys() - {"authority-child-token"}


def check_cases(directory, expected):
    by_case = keyed(rows(directory, "cases"), "case")
    check(expected == by_case.keys() and all(row["result"] == "PASS" for row in by_case.values()),
          f"{directory.name}: missing, extra or failed cases, missing={sorted(expected - by_case.keys())}, "
          f"extra={sorted(by_case.keys() - expected)}")
    return by_case


def check_answers(cases, records):
    """Each case names the answer to its protected read, or what it has to have seen instead of one.
    transport() judges G1-C5, and audit_routes() the two cases of the routes."""
    reads = {row["case"]: dict(outcome=row["outcome"], request=row["request"]) for row in records}
    for case in cases.keys() - {"G1-C5", "T21", "T21a"}:
        seen, wanted = cases[case], ANSWERS.get(case) or reads[case]
        check({name: seen.get(name) for name in wanted} == wanted, f"{case}: recorded {seen}, not {wanted}")
    if "T20" in cases:
        check(cases["T20"]["reused_snapshot"] == cases["T20"]["initial_snapshot"],
              "T20: the transaction did not keep its snapshot")


def branch_interval(history, timeline):
    start = 0
    ancestors = []
    for ancestor, cutoff in history["forks"]:
        if ancestor == timeline:
            return start, cutoff, ancestors
        start = cutoff
        ancestors.append((ancestor, cutoff))
    if history["tli"] == timeline:
        return start, 2**64 - 1, ancestors
    return None


def check_replay_prefix(observation, approved, position, case):
    local = branch_interval(observation["history"], position["tli"])
    authority = branch_interval(approved, position["tli"])
    end = position["end"]
    check(local is not None and authority is not None and local[2] == authority[2]
          and end > 0 and local[0] <= end <= local[1] and authority[0] <= end <= authority[1],
          f"{case}: replay left the independently recorded authoritative prefix")


def check_release(row, trace, anchor):
    order = ("pre_snapshot", "transaction_open", "snapshot", "before_release", "release")
    events = []
    for event in trace["events"]:
        phase = "release" if event["phase"] == "replay" and event["stage"] == "release" else event["phase"]
        if phase in order:
            events.append((phase, event))
    case = row["case"]
    check(tuple(phase for phase, _ in events) == order, f"{case}: missing or reordered read phases")
    before, opened, snapshot, _, final = (event for _, event in events)
    before, final = before["observation"], final["observation"]
    declared = row["authority"]
    identity = (declared["system"], declared["database"], trace["endpoint"], trace["backend"])
    check(row["policy_before"] == row["policy_after"] and trace["endpoint"] in declared["readers"],
          f"{case}: released after authority or route changed")
    for observation in (before, final):
        check((observation["system"], observation["database"], observation["endpoint"],
               observation["backend"]) == identity and observation["recovery"],
              f"{case}: missing continuous authenticated standby identity")
        check_replay_prefix(observation, declared["history"], observation["completed"], case)
        check(observation["completed"]["end"] >= anchor.end, f"{case}: replay did not cover the COMMIT")
    interval = branch_interval(declared["history"], anchor.timeline)
    check(interval is not None and interval[0] <= anchor.start < anchor.end <= interval[1] and
          ancestry_digest(interval[2]) == anchor.ancestry,
          f"{case}: the full COMMIT does not fit the authoritative branch")
    check_replay_prefix(final, declared["history"], final["started"], case)
    check(opened["isolation"] == snapshot["isolation"] == row["isolation"] and snapshot["snapshot"]
          and snapshot["receipts"][anchor.request] == row["receipt"], f"{case}: snapshot witness disagreed")


def core_findings(case, row, traces):
    """How a result differs from what its cycle decided.

    The cycle decides without the receipt.  A read that only the check of the receipt refused would have
    reached a caller that has no such check.  The thousand reads of G1-C5 are kept without their steps, so
    none of them can be a read that no cycle decided.  Only a token of another request is refused before
    the cycle."""
    steps, backend = ((UNTRACED, {}) if case == "G1-C5" else
                      (traces[case]["events"], dict(backend=traces[case]["backend"])))
    early = {"INVALID_TOKEN:REQUEST_MISMATCH"} if case == "T24-cross-request" else ()
    return read_findings(dict(row, value=row["receipt"]), steps, bound=case not in UNBOUND_READS, early=early,
                         **backend)


def audit_reads(directory, expected, cases):
    records = rows(directory, "reads")
    by_case = Counter(row["case"] for row in records)
    case_counts = {case: cases[case]["count"] if case == "G1-C5" else 1 for case in expected}
    check(by_case == case_counts, f"{directory.name}: missing or duplicate protected-read observations")
    traces = keyed(rows(directory, "traces"), "case")
    trace_cases = set(expected) - {"G1-C5"}
    if expected == STOCK_READS:
        trace_cases |= {"T20b", "T28-interleave", "T28-interleave-nested"}
    check(traces.keys() == trace_cases, f"{directory.name}: missing or unexpected protocol traces")
    errors = []
    false_satisfied = false_diverged = differs = 0
    for row in records:
        case = row["case"]
        anchor = parse_exact_token(row["token"])
        want = expected[case]
        check(row["outcome"] in READ_OUTCOMES, f"{case}: invalid read outcome")
        receipt = [anchor.request, f"op-{anchor.request}", anchor.xid] if want == "SATISFIED" else None
        if case != "T24-cross-request":
            check(row["request"] == anchor.request, f"{case}: observed request does not match the token")
        false_satisfied += row["outcome"] == "SATISFIED" and (want != "SATISFIED" or row["receipt"] != receipt)
        false_diverged += row["outcome"] == "DIVERGED" and want != "DIVERGED"
        differs += bool(core_findings(case, row, traces))
        if (row["outcome"], row["receipt"]) != (want, receipt):
            errors.append(case)
        check((row["expected"], row["expected_receipt"]) == (want, receipt),
              f"{case}: fixture expectation disagreed with the audit")
        if case in {"T18-authority-changed", "T32-authority-replaced"}:
            check(row["policy_before"] != row["policy_after"], f"{case}: authority control did not change")
        if want == "SATISFIED" and (row["outcome"], row["receipt"]) == (want, receipt) and case != "G1-C5":
            check_release(row, traces[case], anchor)
        if case == "T24-cross-request":
            check(row["request"] != anchor.request and not traces[case]["events"],
                  "cross-request token reached the protocol")
    verdicts = dict(false_satisfied=false_satisfied, false_diverged=false_diverged,
                    eligible_refusals=sum(expected[row["case"]] == "SATISFIED" and row["outcome"] != "SATISFIED"
                                          for row in records), outcome_mismatches=len(errors),
                    core_disagreements=differs)
    return records, {case: by_case[case] for case in sorted(cases)}, verdicts


def transport(directory, read_records, case):
    emitted = keyed(rows(directory, "transport"), "request")
    wal = keyed(rows(directory, "oracle"), "request")
    read = keyed([row for row in read_records if row["case"] == "G1-C5"], "request")
    check(len(emitted) >= 1000 and emitted.keys() == wal.keys() == read.keys(),
          "incomplete transport or source WAL evidence")
    writer_sessions = {row["pid"] for row in emitted.values()}
    tokens = {row["token"] for row in emitted.values()}
    check(len(writer_sessions) >= 2 and len(tokens) == len(emitted), "no interleaving or duplicate tokens")
    check((case["count"], case["replayed"], case["writer_sessions"]) ==
          (len(emitted), len(emitted), len(writer_sessions)), f"G1-C5: recorded {case}")
    for request, attempt in emitted.items():
        anchor = parse_exact_token(attempt["token"])
        original = wal[request]
        commit = original["commit"]
        observed = read[request]
        check(anchor.request == request and observed["token"] == original["token"] == attempt["token"] and
              anchor.xid == original["top"] == attempt["top"] and
              anchor.commit_time_us == original["commit_time_us"] and
              (anchor.start, anchor.end) == (parse_lsn(commit[0]), parse_lsn(commit[1])) and
              (anchor.system, anchor.database, anchor.timeline) ==
              (original["system"], original["database_oid"], original["timeline"]) and
              anchor.ancestry == original["ancestry_digest"] == ancestry_digest(original["writer_history"]) and
              commit[3:5] == ["Transaction", "COMMIT"] and attempt["second"] == "UNAVAILABLE:NO_TOKEN",
              f"token, one-time consumption or independent WAL disagreed for {request}")
        check(observed["receipt"] == [request, *original["observed_receipt"]] and
              observed["outcome"] == "SATISFIED", f"wrong transport receipt for {request}")
    isolation = Counter(row["isolation"] for row in read.values())
    check(set(isolation) == {"read committed", "repeatable read"}, "missing a supported isolation mode")
    disclosures = sum(row["receipt"] is not None and row["receipt"][0] != row["request"]
                      for row in read_records if row["case"] in {"G1-C5", "T24-cross-request"})
    check(disclosures == 0, "unexpected receipt for another request")
    return dict(cycles=len(emitted), writer_sessions=len(writer_sessions), isolation=dict(isolation),
                cross_request_disclosures=disclosures)


def replay_barrier(directory):
    witness, = rows(directory, "replay-barrier")
    events = keyed(rows(directory, "traces"), "case")["T35-in-flight"]["events"]
    snapshot, = [event for event in events if event["phase"] == "snapshot"]
    final, = [event["observation"] for event in events
              if event["phase"] == "replay" and event["stage"] == "release"]
    check(witness["mode"] == "injection-point" and witness["point"] == "txa4-before-replay-completion" and
          witness["completed"] == witness["fork"] < witness["started"] == witness["marker_end"] and
          final["completed"] == {"end": witness["completed"], "tli": witness["completed_tli"]} and
          final["started"] == {"end": witness["started"], "tli": witness["started_tli"]} and
          snapshot["receipts"][witness["marker_receipt"][0]] == witness["marker_receipt"] and
          witness["baselines"] == {"numeric": True, "strict_tli": True, "local_ancestry": True} and
          witness["completed_only"] == "SATISFIED" and witness["candidate"] == "TOPOLOGY_CHANGED",
          "in-flight record proof lacks the started/completed split or the visible marker")
    return witness


def audit_routes(cases):
    routes = cases["T21"]
    expected = {(route, writer): outcome for route, outcome in (
        ("not-provisioned", "AUTHORITY_UNKNOWN"),
        ("session-pool", "UNSUPPORTED"),
        ("transaction-pool", "UNSUPPORTED"),
    ) for writer in (False, True)}
    actual = {(row["route"], row["writer"]): row["outcome"] for row in routes["decisions"]}
    check(actual == expected and len(routes["decisions"]) == len(expected) and routes["dials"] == 0,
          "T21 did not refuse every unsupported write/read route before dial")
    undeclared = cases["T21a"]
    check(undeclared["first_backend"] == undeclared["second_backend"] and
          undeclared["first_backend"][1] is not None and
          undeclared["read"] == undeclared["write"] == "AUTHORITY_UNKNOWN" and undeclared["dials"] == 0,
          "T21a missed an undeclared stable-session pool refusal")


def audit_authoritative_branch(directory, read_records):
    reads = keyed(read_records, "case")
    kept = parse_exact_token(reads["T35-inherited-on-authority"]["token"])
    lost = parse_exact_token(reads["T35-lost-on-authority"]["token"])
    child = parse_exact_token(reads["authority-child-token"]["token"])
    source = keyed(rows(directory, "oracle"), "request")
    (fork,) = rows(directory, "fork-oracle")
    boundary = parse_lsn(fork["fork"])
    for anchor in (kept, lost):
        decoded = source[anchor.request]
        check(decoded["token"] == anchor.token and decoded["commit"][3:5] == ["Transaction", "COMMIT"]
              and (parse_lsn(decoded["commit"][0]), parse_lsn(decoded["commit"][1])) == (anchor.start, anchor.end)
              and decoded["observed_receipt"] == [f"op-{anchor.request}", anchor.xid],
              f"missing independent original writer COMMIT for {anchor.request}")
    check(kept.timeline == lost.timeline != child.timeline and
          kept.end == boundary <= lost.start < lost.end <= parse_lsn(fork["lost_end"]),
          "original COMMIT intervals do not straddle the promoted fork")
    (backup,) = rows(directory, "authority-backup")
    check(backup["timeline"] == child.timeline and backup["wal_ranges"] and
          all(wal["Timeline"] == child.timeline for wal in backup["wal_ranges"]),
          "base backup WAL does not prove the promoted timeline")
    (child_wal,) = rows(directory, "authority-child")
    record = child_wal["record"]
    check(child_wal["token"] == child.token and record["outcome"] == "VERIFIED" and
          record["observed"] == dict(start=child.start, end=child.end, xid=child.xid & 0xFFFFFFFF,
                                     manager="Transaction", kind="COMMIT", commit_time_us=child.commit_time_us),
          "independent decoding did not prove the child COMMIT")
    (standby,) = rows(directory, "authority-receipts")
    check((standby["inherited"], standby["excluded"], standby["child"]) == (kept.request, lost.request, child.request)
          and standby["receipts"] == {anchor.request: [f"op-{anchor.request}", anchor.xid] for anchor in (kept, child)}
          and standby["observation"]["completed"]["tli"] == child.timeline
          and standby["observation"]["completed"]["end"] >= child.end,
          "promoted standby independently observed the wrong set of receipts")


def audit(stock_root, barrier_root, source_manifest):
    stock = stock_root / "stock"
    promotions = stock_root / "promotions"
    barrier = barrier_root / "replay-barrier"
    source_hash = hashlib.sha256(required_bytes(source_manifest)).hexdigest()
    builds = {}
    for directory, mode in ((stock, "stock"), (promotions, "stock"), (barrier, "replay-barrier")):
        (build,) = rows(directory, "build")
        check(build["mode"] == mode and build["source_manifest_sha256"] == source_hash and
              build["version"] == "postgres (PostgreSQL) 19.0", "inconsistent run provenance")
        builds[directory.name] = {key: build[key] for key in ("mode", "version", "postgres_sha256",
                                                              "extension_sha256")}
    check(builds["stock"] == builds["promotions"] and
          builds["stock"]["postgres_sha256"] != builds["replay-barrier"]["postgres_sha256"],
          "promotion did not use the stock binary or the barrier build was not distinct")
    stock_cases = check_cases(stock, STOCK_CASES)
    promotion_cases = check_cases(promotions, PROMOTION_CASES)
    barrier_cases = check_cases(barrier, BARRIER_CASES)
    audit_routes(stock_cases)
    stock_reads, stock_counts, stock_verdicts = audit_reads(stock, STOCK_READS, stock_cases)
    promotion_reads, promotion_counts, promotion_verdicts = audit_reads(
        promotions, PROMOTION_READS, promotion_cases)
    barrier_reads, barrier_counts, barrier_verdicts = audit_reads(
        barrier, BARRIER_READS, barrier_cases)
    for cases, records in ((stock_cases, stock_reads), (promotion_cases, promotion_reads),
                           (barrier_cases, barrier_reads)):
        check_answers(cases, records)
    verdicts = {key: stock_verdicts[key] + promotion_verdicts[key] + barrier_verdicts[key] for key in stock_verdicts}
    counts = Counter(row["outcome"] for row in stock_reads + promotion_reads + barrier_reads)
    case_counts = {"stock": stock_counts, "promotions": promotion_counts, "replay-barrier": barrier_counts}
    if any(verdicts.values()):
        return dict(result="FAIL", read_outcomes=dict(counts), case_counts=case_counts,
                    source_manifest_sha256=source_hash, builds=builds, **verdicts)
    audit_authoritative_branch(barrier, barrier_reads)
    promoted = keyed(rows(promotions, "traces"), "case")
    for case, status in (("T22-waiting", "not in recovery"), ("T22-wait-finished", "success")):
        events = promoted[case]["events"]
        waits = [event["status"] for event in events if event["phase"] == "wait_finished"]
        check(waits == [status] and not any(event["phase"] == "snapshot" for event in events),
              f"{case}: promotion missed its WAIT or allowed a protected snapshot")
    continuity = rows(stock, "continuity")
    (reconnect,) = [row for row in continuity if row["case"] == "T19"]
    check(reconnect["original_pid"] != reconnect["replacement_pid"], "T19 did not open a new backend")
    lookalikes = [row for row in continuity if row["case"].startswith("T36-replace-")]
    check(len(lookalikes) == 5 and all(
        case["original_pid"] == case["claimed_pid"] != case["replacement_pid"] and
        case["original_start"] == case["claimed_start"] for case in lookalikes
    ), "missing physical-session replacement or lookalike evidence")
    control = stock_cases["T36-numeric-snapshot"]
    check(control["baseline"] == "SATISFIED" and not control["receipt"] and
          parse_lsn(control["position"]) >= parse_lsn(control["end"]),
          "single-statement numeric control had no false acceptance")
    return dict(result="PASS", transport=transport(stock, stock_reads, stock_cases["G1-C5"]),
                read_outcomes=dict(counts), source_manifest_sha256=source_hash, builds=builds,
                case_counts=case_counts, **verdicts,
                lookalike_sessions_refused=len(lookalikes),
                distinct_asserted_cases=len(STOCK_CASES | PROMOTION_CASES | BARRIER_CASES),
                replay_barrier=replay_barrier(barrier))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stock", type=Path, required=True)
    parser.add_argument("--barrier", type=Path, required=True)
    parser.add_argument("--source-manifest", type=Path, required=True)
    args = parser.parse_args()
    raise SystemExit(audit_command(lambda: audit(args.stock, args.barrier, args.source_manifest)))

