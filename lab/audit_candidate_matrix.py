"""Reconcile reference-client outcomes against independent PostgreSQL evidence."""

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path

from audit_lineage import CORE_VIEWS, LOSSY, audit_seed, check, keyed, lsn, rows


WIRE_REFUSALS = {
    "T23": "AUTHORITY_UNKNOWN",
    "T27": "INVALID_TOKEN",
    "T34": "UNSUPPORTED",
    "T34b": "AUTHORITY_UNKNOWN",
}


def check_release(path, name, response, proof, receipt, oracle, marker):
    events = response["trace"]
    phases = {event["phase"]: index for index, event in enumerate(events)}
    check(phases["pre_snapshot"] < phases["transaction_open"] < phases["snapshot"] < phases["before_release"],
          f"{path}/{name}: invalid validation, transaction, snapshot or release order")
    held = events[phases["snapshot"]]
    check(held["snapshot"] and held["stamp"] and held["isolation"] == response["isolation"] and
          held["receipts"][response["request"]] == receipt,
          f"{path}/{name}: mismatched held snapshot")
    observations = [event for event in events if event["phase"] == "replay"]
    backends = {event["observation"]["backend"] for event in observations}
    final = events[-1]
    check(len(backends) == 1 and oracle["backend"] not in backends and
          observations[0]["stage"] == "initial" and observations[0]["local_outcome"] == "COVERED" and
          final["phase"] == "replay" and final["stage"] == "release",
          f"{path}/{name}: missing covering validation or physical-backend continuity")
    if marker is None:
        check(final["local_outcome"] == "COVERED" and response["receipt"] == receipt,
              f"{path}/{name}: released a row without local coverage and an exact receipt")
    else:
        check(held["receipts"][marker["request"]] == [marker["request"], *marker["observed_receipt"]] and
              final["observation"]["completed"] == proof["completed"] and
              final["observation"]["started"] == proof["started"] and
              proof["started"]["end"] == lsn(marker["commit"][1]) > proof["completed"]["end"] and
              response["actual"] == "TOPOLOGY_CHANGED" and response["receipt"] is None,
              f"{path}/{name}: missing in-flight marker, replay disagreement or improper release")


def candidate_seed(path, summary):
    identity, = rows(path, "run")
    check(identity["seed"] == summary["seed"] and identity["candidate"] and identity["controls"] and
          identity["verify_records"] and identity["common_minimum"] >= 100,
          f"{path}: invalid run identity")
    original, mismatches = audit_seed(path, identity, rows(path, "writer")[0], defaultdict(list))
    check(not mismatches and original["false_satisfied"] == original["false_diverged"] == 0,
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
    baselines = Counter()
    case_counts = Counter()
    isolations = Counter()
    declined_routes = {"T17c", "T23", "T23-undesignated", "T34b"}
    for name, old_view in views.items():
        new_view = candidate[name]
        old = keyed(old_view["observations"], "request")
        new = keyed(new_view["observations"], "request")
        check(old.keys() == new.keys() and old_view["target"] == new_view["target"] and
              old_view["before"] == new_view["oracle_before"],
              f"{path}/{name}: different fixture, replay evidence or token cohort")
        check(new_view["dialed"] == (0 if name in declined_routes else 1),
              f"{path}/{name}: unexpected routing outcome")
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
            check(observed["actual"] == observed["expected"] == wanted and
                  observed["receipt"] == observed["expected_receipt"] == expected_receipt and
                  observed["token"] == expected_token, f"{path}/{name}: wrong result for {request}")
            if wanted == "SATISFIED" or marker:
                check_release(path, name, observed, new_view["gated_oracle"], exact,
                              old_view["before"], marker)
            if name in LOSSY and wanted == "DIVERGED":
                check(previous["baseline"]["numeric"] and previous["receipt"] is None and
                      observed["actual"] == "DIVERGED", f"{path}/{name}: missing lossy counterexample")
                baselines[name] += 1
            if wanted == "SATISFIED":
                isolations[observed["isolation"]] += 1
            outcomes[wanted] += 1
    check(all(case_counts[c] >= 100 for c in CORE_VIEWS) and all(baselines[c] > 0 for c in LOSSY),
          f"{path}: insufficient core attempts or numeric counterexamples")
    check(set(isolations) == {"read committed", "repeatable read"}, f"{path}: missing accepted isolation")
    check(dict(outcomes) == summary["outcomes"] and dict(case_counts) == summary["cases"],
          f"{path}: reported totals differ from the evidence")
    return dict(source=identity["source_manifest_sha256"], placement=kind, outcomes=dict(outcomes),
                cases=dict(case_counts), isolations=dict(isolations), numeric_false_accepts=dict(baselines),
                completed_only_false_accepts=original["completed_only_false_acceptances"],
                target_record_checks={key: count for key, count in original.items() if key.startswith("target_wal_")})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("matrix", type=Path)
    args = parser.parse_args()
    summary = json.loads((args.matrix / "run-summary.json").read_text())
    seeds = [entry["seed"] for entry in summary]
    check(len(seeds) >= 20 and sorted(set(seeds)) == list(range(min(seeds), min(seeds) + len(seeds))),
          "G1-C2 requires at least twenty distinct consecutive seeds")
    results = [candidate_seed(args.matrix / f"s{entry['seed']}", entry) for entry in summary]
    sources = {case["source"] for case in results}
    check(len(sources) == 1, "matrix mixed source manifests")
    groups = {key: Counter() for key in ("outcomes", "cases", "isolations", "numeric_false_accepts",
                                         "target_record_checks")}
    for case in results:
        for key, counts in groups.items():
            counts.update(case[key])
    placements = Counter(case["placement"] for case in results)
    check(len(placements) == 3, "missing a fork geometry")
    print(json.dumps(dict(result="PASS", seeds=seeds, source_manifest_sha256=sources.pop(),
                          placements=placements, false_satisfied=0, false_diverged=0,
                          eligible_refusals=0, observations=sum(groups["outcomes"].values()),
                          completed_only_false_accepts=sum(c["completed_only_false_accepts"] for c in results),
                          **groups), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
