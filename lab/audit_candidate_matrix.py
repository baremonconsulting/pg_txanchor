"""Reconcile reference-client outcomes against independent PostgreSQL evidence."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path

from audit_core import read_findings
from audit_direct_protocol import branch_interval, check_replay_prefix
from audit_lineage import (CORE_VIEWS, LOSSY, READ_OUTCOMES, MissingEvidence, audit_command, audit_seed, check,
                           excluded_by_fork, keyed, lsn, read_json, rows)
from lineage import parse_exact_token


WIRE_REFUSALS = {
    "T23": "AUTHORITY_UNKNOWN",
    "T27": "INVALID_TOKEN",
    "T34": "UNSUPPORTED:3F000",
    "T34b": "AUTHORITY_UNKNOWN",
}
# The client adds a reason to some refusals; the audit knows only those that a case expects.
WIRE_OUTCOMES = READ_OUTCOMES | set(WIRE_REFUSALS.values())
# What the client answers before its cycle: the operator does not designate the node, the node belongs to
# another cluster or has no extension, or the token is not exact.
UNDESIGNATED = {"T17c", "T23", "T23-undesignated", "T34b"}
NOT_SERVED = {**dict.fromkeys(UNDESIGNATED, "AUTHORITY_UNKNOWN:DESIGNATION"), "T17a": "CLUSTER_MISMATCH:BACKEND",
              "T27": "INVALID_TOKEN:MALFORMED", "T34": "UNSUPPORTED:3F000"}


def check_release(path, name, response, proof, receipt, oracle, marker, authority, target):
    events = response["trace"]
    order = ("pre_snapshot", "transaction_open", "snapshot", "before_release")
    check(tuple(event["phase"] for event in events if event["phase"] in order) == order,
          f"{path.name}/{name}: missing, duplicate or reordered read phase")
    phases = {event["phase"]: index for index, event in enumerate(events)}
    held = events[phases["snapshot"]]
    opened = events[phases["transaction_open"]]
    anchor = parse_exact_token(response["token"])
    check(held["snapshot"] and held["stamp"] and opened["isolation"] == held["isolation"] == response["isolation"] and
          anchor.request == response["request"] and held["receipts"][response["request"]] == receipt,
          f"{path.name}/{name}: mismatched held snapshot or request")
    observations = [event for event in events if event["phase"] == "replay"]
    check(len(observations) >= 2, f"{path.name}/{name}: incomplete replay observations")
    before = events[phases["pre_snapshot"]]["observation"]
    preliminary = [event for event in events[:phases["pre_snapshot"]] if event["phase"] == "preliminary"]
    covering = [event for event in events[:phases["pre_snapshot"]] if event["phase"] == "replay"]
    check(len(preliminary) == 1 and covering and preliminary[0]["verdict"] == "COVERED" and
          preliminary[0]["observation"] == covering[-1]["observation"] == before,
          f"{path.name}/{name}: missing consistent pre-snapshot replay witness")
    seen = [event["observation"] for event in observations] + [before]
    backends = {row["backend"] for row in seen}
    final = events[-1]
    check(len(backends) == 1 and oracle["backend"] not in backends and
          observations[0]["stage"] == "initial" and observations[0]["local_outcome"] == "COVERED" and
          final["phase"] == "replay" and final["stage"] == "release",
          f"{path.name}/{name}: missing covering validation or physical-backend continuity")
    check(all((row["system"], row["database"], row["endpoint"]) ==
              (authority["system"], authority["database"], target) and row["recovery"] for row in seen),
          f"{path.name}/{name}: inconsistent reader identity")
    history = authority["history"]
    interval = branch_interval(history, anchor.timeline)
    check(interval is not None and interval[0] <= anchor.start < anchor.end <= interval[1],
          f"{path.name}/{name}: COMMIT not in the independently recorded authority")
    check_replay_prefix(before, history, before["completed"], name)
    check(before["completed"]["end"] >= anchor.end,
          f"{path.name}/{name}: missing coverage before the snapshot")
    if marker is None:
        after = final["observation"]
        check_replay_prefix(after, history, after["completed"], name)
        check_replay_prefix(after, history, after["started"], name)
        check(after["completed"]["end"] >= anchor.end, f"{path.name}/{name}: missing coverage at release")
        check(final["local_outcome"] == "COVERED" and response["receipt"] == receipt,
              f"{path.name}/{name}: released a row without local coverage and an exact receipt")
    else:
        check(held["receipts"][marker["request"]] == [marker["request"], *marker["observed_receipt"]] and
              final["observation"]["completed"] == proof["completed"] and
              final["observation"]["started"] == proof["started"] and
              proof["started"]["end"] == lsn(marker["commit"][1]) > proof["completed"]["end"] and
              response["actual"] == "TOPOLOGY_CHANGED" and response["receipt"] is None,
              f"{path.name}/{name}: missing in-flight marker, replay disagreement or improper release")


def check_refusal(path, name, response, observed_reader, target, refused_route):
    events = response["trace"]
    if refused_route or name in NOT_SERVED:
        check(not events, f"{path.name}/{name}: early refusal reached lineage evaluation")
        return
    check(tuple(event["phase"] for event in events) == ("before_history", "replay", "preliminary"),
          f"{path.name}/{name}: incomplete or unexpected refusal trace")
    before, initial, verdict = events
    reader = initial["observation"]
    check(before["stage"] == initial["stage"] == "initial" and
          verdict["verdict"] == response["actual"] and verdict["observation"] == reader and
          reader["backend"] != observed_reader["backend"] and reader["endpoint"] == target and
          (reader["system"], reader["database"], reader["recovery"]) ==
          (observed_reader["system"], observed_reader["database"], observed_reader["recovery"]),
          f"{path.name}/{name}: inconsistent independent refusal witness")


def core_findings(name, observed):
    """How a result differs from what its cycle decided.  The SQL driver of the scenarios captured these
    tokens, and it binds them to no lineage."""
    return read_findings(dict(observed, outcome=observed["actual"], value=observed["receipt"]), observed["trace"],
                         bound=False, early=[NOT_SERVED[name]] if name in NOT_SERVED else ())


def candidate_seed(path, summary):
    identity, = rows(path, "run")
    check(identity["seed"] == summary["seed"] and identity["candidate"] and identity["controls"] and
          identity["verify_records"] and identity["common_minimum"] >= 100,
          f"{path}: invalid run identity")
    evidence_checks = Counter()
    original, mismatches = audit_seed(path, identity, rows(path, "writer")[0], defaultdict(list),
                                      evidence_checks=evidence_checks)
    check(not mismatches and original["false_satisfied"] == original["false_diverged"] ==
          original["eligible_refusals"] == 0,
          f"{path}: independent audit failed")
    views = keyed(rows(path, "observations"), "case")
    candidate = keyed(rows(path, "candidate-observations"), "case")
    wal = keyed(rows(path, "oracle"), "request")
    check(candidate.keys() == views.keys(), f"{path}: unmatched client or oracle case")
    e, = rows(path, "fork-oracle")
    position, = rows(path, "candidate-fork-placement")
    geometry = rows(path, "writer")[0]
    boundary, end = position["boundary"], position["end"]
    delta = end - boundary
    kind = position["case"]
    page, segment = geometry["wal_page_size"], geometry["wal_segment_size"]
    check(lsn(e["fork"]) == end and 0 < position["start"] < end and
          ((kind == "page-end" and delta == 0 and boundary % page == 0 and boundary % segment != 0) or
           (kind == "segment-before" and -1536 <= delta < 0 and boundary % segment == 0) or
           (kind == "segment-after" and 0 < delta <= 2048 and boundary % segment == 0)),
          f"{path}: bad fork geometry")
    commits, = rows(path, "concurrent-writers")
    check(len(commits["commits_during_common_capture"]) == 2 and
          min(commits["commits_during_common_capture"]) > 0, f"{path}: missing concurrent writes")
    storage, = rows(path, "storage")
    check(storage["verified_archive_files"] > 0, f"{path}: missing archive inventory check")
    outcomes = Counter()
    verdicts = Counter(false_satisfied=0, false_diverged=0, eligible_refusals=0, outcome_mismatches=0,
                       core_disagreements=0)
    route_refusals = Counter()
    baselines = Counter()
    case_counts = Counter()
    isolations = Counter()
    for name, old_view in views.items():
        new_view = candidate[name]
        old = keyed(old_view["observations"], "request")
        new = keyed(new_view["observations"], "request")
        check(old.keys() == new.keys() and old_view["target"] == new_view["target"] and
              old_view["before"] == new_view["oracle_before"],
              f"{path}/{name}: different fixture, replay evidence or token cohort")
        if "declared_readers" not in new_view:
            raise MissingEvidence(f"{path.name}/{name}: missing operator reader declaration")
        readers = new_view["declared_readers"]
        check(isinstance(readers, list) and all(isinstance(reader, str) for reader in readers) and
              len(readers) == len(set(readers)), f"{path.name}/{name}: malformed reader declaration")
        refused_route = new_view["target"] not in readers
        check(refused_route == (name in UNDESIGNATED) and new_view["dialed"] == (0 if refused_route else 1),
              f"{path.name}/{name}: unexpected routing outcome")
        case_counts[name] = len(new)
        marker = wal[old_view["marker"]] if old_view["marker"] else None
        if marker:
            check(new_view["gated_oracle"]["started"] == old_view["after"]["started"] and
                  new_view["gated_oracle"]["completed"] == old_view["after"]["completed"],
                  f"{path}/{name}: inconsistent independent gate observations")
        for request, observed in new.items():
            previous = old[request]
            wanted = WIRE_REFUSALS.get(name, previous["expected"])
            exact = [request, *wal[request]["observed_receipt"]]
            expected_receipt = exact if wanted == "SATISFIED" else None
            expected_token = wal[request]["token"]
            if name == "T27":
                expected_token = expected_token.replace("TXA1:v2:exact:", "TXA1:v2:watermark:", 1)
            check(observed["expected"] == wanted and observed["expected_receipt"] == expected_receipt and
                  observed["token"] == expected_token, f"{path.name}/{name}: inconsistent fixture expectation")
            actual, receipt = observed["actual"], observed["receipt"]
            check(actual in WIRE_OUTCOMES, f"{path.name}/{name}: invalid read outcome")
            outcomes[actual] += 1
            verdicts["false_satisfied"] += actual == "SATISFIED" and (wanted != actual or receipt != exact)
            verdicts["false_diverged"] += actual == "DIVERGED" and (
                wanted != actual or receipt is not None or not excluded_by_fork(old_view, wal[request]))
            verdicts["eligible_refusals"] += wanted == "SATISFIED" and actual != wanted
            mismatch = (actual, receipt) != (wanted, expected_receipt)
            verdicts["outcome_mismatches"] += mismatch
            verdicts["core_disagreements"] += bool(core_findings(name, observed))
            if refused_route:
                route_refusals[name] += actual == "AUTHORITY_UNKNOWN" and receipt is None
            if mismatch:
                continue
            if wanted == "SATISFIED" or marker:
                check_release(path, name, observed, new_view["gated_oracle"], exact,
                              old_view["before"], marker, old_view["authority"], new_view["target"])
            else:
                check_refusal(path, name, observed, old_view["before"], new_view["target"], refused_route)
            if name in LOSSY and wanted == "DIVERGED":
                check(previous["baseline"]["numeric"] and previous["receipt"] is None and
                      observed["actual"] == "DIVERGED", f"{path}/{name}: missing lossy counterexample")
                baselines[name] += 1
            if wanted == "SATISFIED":
                isolations[observed["isolation"]] += 1
    check(all(case_counts[c] >= 100 for c in CORE_VIEWS), f"{path.name}: insufficient core attempts")
    verdicts["missing_control_coverage"] = sum(baselines[c] == 0 for c in LOSSY) + (
        set(isolations) != {"read committed", "repeatable read"})
    seed_result, = rows(path, "candidate-result")
    verdicts["reported_summary_mismatches"] = sum(
        (row["seed"] != identity["seed"] or row["result"] != "PASS" or
         row["outcomes"] != dict(outcomes) or row["cases"] != dict(case_counts))
        for row in (summary, seed_result))
    return dict(source=identity["source_manifest_sha256"], system=geometry["system"],
                placement=kind, outcomes=dict(outcomes),
                cases=dict(case_counts), isolations=dict(isolations), numeric_false_accepts=dict(baselines),
                verdicts=dict(verdicts), route_refusals_before_lineage=dict(route_refusals),
                evidence_checks=dict(evidence_checks),
                completed_only_false_accepts=original["completed_only_false_acceptances"],
                target_record_checks={key: count for key, count in original.items() if key.startswith("target_wal_")})


def audit(matrix):
    summary = read_json(matrix / "run-summary.json")
    seeds = [entry["seed"] for entry in summary]
    check(len(set(seeds)) == len(seeds), "duplicate matrix seed")
    if len(seeds) < 20:
        raise MissingEvidence("G1-C2 requires at least twenty distinct consecutive seeds")
    check(sorted(seeds) == list(range(min(seeds), min(seeds) + len(seeds))), "nonconsecutive matrix seeds")
    results = [candidate_seed(matrix / f"s{entry['seed']}", entry) for entry in summary]
    sources = {case["source"] for case in results}
    systems = {case["system"] for case in results}
    check(len(sources) == 1, "matrix mixed source manifests")
    check(len(systems) == len(results), "matrix reused a writer system ID")
    groups = {key: Counter() for key in ("outcomes", "cases", "isolations", "numeric_false_accepts",
                                         "target_record_checks", "verdicts", "route_refusals_before_lineage",
                                         "evidence_checks")}
    for case in results:
        for key, counts in groups.items():
            counts.update(case[key])
    placements = Counter(case["placement"] for case in results)
    check(len(placements) == 3, "missing a fork geometry")
    verdicts = groups.pop("verdicts")
    return dict(result="FAIL" if any(verdicts.values()) else "PASS", seeds=seeds,
                independent_writer_systems=len(systems),
                source_manifest_sha256=sources.pop(), placements=placements,
                observations=sum(groups["outcomes"].values()),
                completed_only_false_accepts=sum(c["completed_only_false_accepts"] for c in results),
                **verdicts, **groups)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("matrix", type=Path)
    args = parser.parse_args()
    return audit_command(lambda: audit(args.matrix))


if __name__ == "__main__":
    raise SystemExit(main())
