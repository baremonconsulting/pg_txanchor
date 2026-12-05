"""Reconcile TXA-03 scenario outcomes with the recorded receipt and WAL evidence."""

import argparse
import csv
import json
from collections import Counter, defaultdict
from hashlib import sha256
from pathlib import Path

from lineage import ancestry_digest, parse_exact_token, wal_commit_time_us
from record_verification import MISMATCH, VERIFIED, WAL_UNKNOWN, expected_records


CORE = ("T10", "T11", "T12", "T13", "T14", "T15", "T27", "T35")
BRANCH = {"T16", "T16a-descendant-only", "T16a-unproved", "T16b", "T16c", "T16d",
          "T17a", "T17b", "T17b-anchor", "T17c", "T23", "T23-undesignated",
          "T23-designated", "T34", "T34b"}
CORE_VIEWS = (set(CORE) - {"T35"}) | {"T35-inside", "T35-race", "T35-stale", "T14-before-switch"}
LOSSY = {"T11", "T12", "T13", "T14", "T15"}
REFUSALS = {
    "T16": "HISTORY_UNKNOWN",
    "T16a-unproved": "HISTORY_UNKNOWN",
    "T16b": "HISTORY_UNKNOWN",
    "T16c": "HISTORY_UNKNOWN",
    "T16d": "HISTORY_UNKNOWN",
    "T17a": "CLUSTER_MISMATCH",
    "T17b": "HISTORY_UNKNOWN",
    "T17b-anchor": "HISTORY_UNKNOWN",
    "T17c": "AUTHORITY_UNKNOWN",
    "T23": "UNSUPPORTED",
    "T23-undesignated": "AUTHORITY_UNKNOWN",
    "T23-designated": "TOPOLOGY_CHANGED",
    "T34": "CLUSTER_MISMATCH",
    "T34b": "UNSUPPORTED",
}


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def rows(path, name):
    with (path / f"{name}.jsonl").open() as stream:
        return [json.loads(line) for line in stream]


def keyed(records, key):
    result = {row[key]: row for row in records}
    check(len(result) == len(records), f"duplicate {key}")
    return result


def lsn(text):
    high, low = text.split("/")
    return (int(high, 16) << 32) + int(low, 16)


def check_original_cohorts(path, writer, captures, wal, cut):
    common = {key for key, row in captures.items() if row["case"] == "common"}
    labelled_lost = {key for key, row in captures.items() if row["case"] in {"lost", "marker"}}
    original = {key for key, row in wal.items()
                if (row["system"], row["database_oid"], row["timeline"]) ==
                (writer["system"], writer["database_oid"], 1)}
    fork = lsn(cut["fork"])
    losing = {key for key in original if lsn(wal[key]["commit"][1]) > fork}
    check(losing == labelled_lost and original - losing == common and
          len(common) == cut["common_tokens"] and len(losing) == cut["lost_tokens"],
          f"{path.name}: capture labels disagree with COMMITs around the recorded fork")
    return common, losing


def excluded_by_fork(view, wal_record):
    authority = view["authority"]
    fork = dict(authority["history"]["forks"]).get(wal_record["timeline"])
    return (fork is not None and lsn(wal_record["commit"][1]) > fork and
            (wal_record["system"], wal_record["database_oid"]) ==
            (authority["system"], authority["database"]))


def audit_seed(path, summary, writer, measurements):
    cases = keyed(rows(path, "cases"), "case")
    views = keyed(rows(path, "observations"), "case")
    captures = keyed(rows(path, "attempts"), "request")
    wal = keyed(rows(path, "oracle"), "request")
    check(set(captures) == set(wal), f"{path.name}: incomplete capture oracle")
    cut, = rows(path, "fork-oracle")
    common, losing = check_original_cohorts(path, writer, captures, wal, cut)
    check(len(common) >= 100 and losing,
          f"{path.name}: incomplete capture oracle")
    check(all(case in cases and cases[case]["result"] == "PASS" for case in CORE),
          f"{path.name}: missing core outcome")
    check(all(cases[case]["count"] >= 100 for case in CORE), f"{path.name}: small cohort")
    required_views = CORE_VIEWS | (BRANCH if summary["controls"] else set())
    check(set(views) == required_views and set(cases) == required_views | {"T35"} and
          all(case["result"] == "PASS" for case in cases.values()),
          f"{path.name}: missing or unexpected scenario results")

    token_timelines = Counter()
    for key, row in wal.items():
        attempt, record = captures[key], row["commit"]
        anchor = parse_exact_token(attempt["token"])
        history = ancestry_digest(row["writer_history"])
        time = wal_commit_time_us(record[6])
        check(anchor.request == key and attempt["token"] == row["token"] and
              attempt["arm"] == "ARMED" and attempt["write"] == "CAPTURED" and
              attempt["second"] == "UNAVAILABLE:NO_TOKEN" and
              record[3:5] == ["Transaction", "COMMIT"] and anchor.xid == attempt["top"] == row["top"] and
              record[2] == attempt["top"] % 2**32 and row["observed_receipt"] ==
              [attempt["operation"], attempt["top"]] and
              anchor.start == lsn(record[0]) < anchor.end == lsn(record[1]) <= lsn(row["flush_before_take"]) and
              anchor.commit_time_us == row["commit_time_us"] == time and
              anchor.ancestry == row["ancestry_digest"] == history and
              (anchor.system, anchor.database, anchor.timeline) ==
              (row["system"], row["database_oid"], row["timeline"]),
              f"{path.name}: unmatched original token {key}")
        token_timelines[anchor.timeline] += 1
    check({1, 2, 3} <= token_timelines.keys(), f"{path.name}: missing timeline 1, 2 or 3 token proof")

    stats = Counter()
    numeric_missing = Counter()
    mismatches = []
    for case, view in views.items():
        check(view["before"]["backend"] == view["after"]["backend"] and
              view["snapshot"] and view["snapshot_time"], f"{path.name}/{case}: missing snapshot affinity")
        seen = keyed(view["observations"], "request")
        check(len(seen) == cases[case]["count"] and seen, f"{path.name}/{case}: wrong case count")
        if case in LOSSY:
            check(common | losing <= set(seen.keys()), f"{path.name}/{case}: missing true positives or lost controls")
        elif case in {"T10", "T35-stale"}:
            check(set(seen) == common | losing, f"{path.name}/{case}: incomplete control cohort")
        elif case in {"T27", "T35-inside", "T35-race", "T14-before-switch"}:
            check(set(seen) == common, f"{path.name}/{case}: incomplete inherited cohort")
        if case == "T27":
            check(len({row["end"] for row in seen.values()}) == len(common),
                  f"{path.name}: non-distinct observed watermarks")
        for request, outcome in seen.items():
            a = captures[request]
            require_receipt = (a["operation"], a["top"])
            receipt = outcome["receipt"]
            exact_receipt = receipt is not None and tuple(receipt) == require_receipt
            numeric_missing[case] += outcome["baseline"]["numeric"] and receipt is None
            want = outcome["expected"]
            if case in LOSSY:
                want = "DIVERGED" if request in losing else "SATISFIED"
                if request in losing:
                    check(outcome["baseline"]["numeric"] and receipt is None,
                          f"{path.name}/{case}: numeric baseline missed the required counterexample")
                    stats["lossy_numeric_false_acceptances"] += 1
            elif case == "T27":
                want = "NOT_COVERED"
                check(exact_receipt and outcome["baseline"]["numeric"], f"{path.name}: T27 lacks sensitivity")
            elif case == "T35-race" or case == "T35-stale":
                want = "TOPOLOGY_CHANGED"
                check(exact_receipt and all(outcome["baseline"][name] for name in
                      ("numeric", "strict_tli", "local_ancestry")), f"{path.name}/{case}: stale baseline insensitive")
                if case == "T35-race":
                    check(outcome["baseline"]["completed_only"], f"{path.name}: T35 completed-only insensitive")
                    stats["completed_only_false_acceptances"] += 1
            elif case in {"T10", "T35-inside", "T14-before-switch", "T16a-descendant-only"}:
                want = "SATISFIED"
            elif case in REFUSALS:
                want = REFUSALS[case]
            actual = outcome["actual"]
            stats["false_satisfied"] += actual == "SATISFIED" and (not exact_receipt or want != "SATISFIED")
            stats["false_diverged"] += actual == "DIVERGED" and (receipt is not None or not excluded_by_fork(view, wal[request]))
            if actual != want or outcome["expected"] != want:
                mismatches.append(f"{path.name}/{case}: wrong outcome for {request}, wanted {want}, saw {actual}")
            if case != "T27":
                record = wal[request]["commit"]
                check((outcome["start"], outcome["end"], outcome["xid"]) ==
                      (lsn(record[0]), lsn(record[1]), a["top"]), f"{path.name}/{case}: anchor drift")
            stats[actual] += 1

    for case, result in cases.items():
        measurements[case].append((result["count"], numeric_missing[case]))

    race = views["T35-race"]
    marker = cut["marker"]
    marker_token = next(row for row in captures.values() if row["case"] == "marker")
    check(race["marker"] == marker_token["request"] and
          race["marker_receipt"] == [marker_token["operation"], marker_token["top"]] and
          race["after"]["completed"] == {"end": lsn(cut["fork"]), "tli": 1} and
          race["after"]["started"] == {"end": lsn(marker[1]), "tli": 1} and
          race["replay_oracle"]["started"] == race["after"]["started"] and
          race["replay_oracle"]["completed"] == race["after"]["completed"] and
          race["replay_oracle"]["backend"] != race["after"]["backend"] and
          views["T35-stale"]["after"]["completed"]["end"] > lsn(cut["fork"]),
          f"{path.name}: incomplete T35 independent barrier")
    cascade = views["T14-before-switch"]["after"]
    check(cascade["receiver_tli"] == 2 and cascade["started"]["tli"] == cascade["completed"]["tli"] == 1,
          f"{path.name}: T14 receiver and replay witness missing")
    check(views["T13"]["after"]["completed"]["tli"] == 3 and
          views["T15"]["after"]["receiver_tli"] is None, f"{path.name}: multi-hop or archive-only evidence missing")
    if summary["controls"]:
        stats["known_limitation_witnesses"] = check_branch_controls(path, views, wal, cut)
    if summary.get("verify_records"):
        stats.update(check_record_proof(path, views, wal))
    stats["source_anchors"] = len(captures)
    stats["source_anchors_timeline_2"] = token_timelines[2]
    stats["source_anchors_timeline_3"] = token_timelines[3]
    return stats, mismatches


def check_record_proof(path, views, wal):
    rows_by_case = rows(path, "record-verification")
    observed = {(row["case"], row["request"]): row for row in rows_by_case}
    expected = {}
    for case, view in views.items():
        outcomes = view["observations"]
        wants = expected_records(case, outcomes)
        if wants:
            for outcome, want in zip(outcomes, wants, strict=True):
                if want is not None:
                    expected[case, outcome["request"]] = (want, outcome["actual"])
    check(len(observed) == len(rows_by_case) and observed.keys() == expected.keys(),
          f"{path.name}: incomplete optional record checks")

    counts = Counter()
    for (case, request), row in observed.items():
        want, baseline = expected[case, request]
        result = row["record_verified"]
        verdict = result["outcome"]
        check(row["token"] == wal[request]["token"] and row["baseline"] == baseline and
              row["expected"] == ("verified" if want else "refused"),
              f"{path.name}/{case}: record proof does not match the observed token")
        allowed = (VERIFIED,) if want else (MISMATCH, WAL_UNKNOWN)
        check(verdict in allowed, f"{path.name}/{case}: unexpected WAL verdict {verdict}")
        if verdict in (VERIFIED, MISMATCH):
            anchor = parse_exact_token(row["token"])
            actual = result["observed"]
            header = dict(start=anchor.start, end=anchor.end, xid=anchor.xid % 2**32,
                          manager="Transaction", kind="COMMIT")
            if (actual["manager"], actual["kind"]) == ("Transaction", "COMMIT"):
                header["commit_time_us"] = anchor.commit_time_us
            differences = [field for field in header if actual[field] != header[field]]
            check(differences == result["differences"] and bool(differences) == (verdict == MISMATCH),
                  f"{path.name}/{case}: decoded record comparison disagrees")
        gated = verdict if baseline == "SATISFIED" and verdict != VERIFIED else baseline
        check(row["gated"] == gated, f"{path.name}/{case}: optional gate changed a baseline refusal")
        counts["target_wal_" + verdict.lower()] += 1
    return counts


def check_foreign_anchor(views, wal, conflict):
    view = views["T17b-anchor"]
    witness, = view["observations"]
    origin = wal[witness["request"]]
    token = parse_exact_token(origin["token"])
    start, end = map(lsn, origin["commit"][:2])
    authority = view["authority"]["history"]
    check(conflict["request"] == witness["request"] and
          authority["tli"] == origin["timeline"] == 2 and
          conflict["authority"] == authority["forks"] and
          origin["writer_history"] == views["T10"]["authority"]["history"]["forks"] and
          token.ancestry == conflict["clone_digest"] == ancestry_digest(origin["writer_history"]) and
          token.ancestry != ancestry_digest(authority["forks"]) and
          authority["forks"][-1][1] <= start < end,
          "T17b-anchor lacks a foreign record inside the authoritative timeline interval")
    check(all(view[phase]["completed"]["tli"] == 2 and view[phase]["completed"]["end"] >= end and
              view[phase]["endpoint"] in view["authority"]["endpoints"]
              for phase in ("before", "after")) and
          witness["actual"] == "HISTORY_UNKNOWN" and witness["receipt"] is None and
          witness["baseline"]["token_fields_only"] == "SATISFIED",
          "T17b-anchor lacks an eligible, caught-up target and a missing receipt")


def check_rejoin(path, views, cut):
    evidence, = rows(path, "rejoin")
    check(evidence["startup"] in {"started", "rejected"} and evidence["case"] == "T23",
          "T23 lacks the startup outcome")
    log = path / "rejoin-control.log"
    witness = evidence["witness"]
    check(evidence["startup_log"] == log.name and len(evidence["startup_log_sha256"]) == 64,
          "T23 lacks the recorded startup log identity")
    if log.is_file():
        raw = log.read_bytes()
        check(sha256(raw).hexdigest() == evidence["startup_log_sha256"] and
              witness in raw.decode().splitlines(), "T23 startup log witness changed")
    if evidence["startup"] == "rejected":
        check(evidence["target"] == "rejoin-offline" and
              any(text in witness for text in ("not a child of this server's history",
                                               "requested timeline", "unexpected timeline ID")),
              "T23 startup refusal was not tied to conflicting timelines")
    else:
        check(evidence["target"] == "rejoin-control" and "is ready to accept read-only connections" in witness,
              "T23 lacks a live rejoin observation")
    for label, declared, designated in (
        ("T23", True, False), ("T23-undesignated", False, False), ("T23-designated", False, True),
    ):
        view = views[label]
        check(view["target"] == evidence["target"] and (evidence["endpoint"] in
              view["authority"]["endpoints"]) == designated, f"{label} changed the target or membership")
        for phase in ("before", "after"):
            observed = view[phase]
            check(observed["unsupported"] == declared and observed["endpoint"] == evidence["endpoint"] and
                  observed["completed"]["tli"] == 1 and observed["completed"]["end"] > lsn(cut["fork"]),
                  f"{label} lacks the same divergent replay evidence")


def check_limitations(path, views, wal):
    witnesses = rows(path, "limitations")
    indexed = {(row["case"], row["request"]): row for row in witnesses}
    expected = {(case, row["request"]) for case in ("T17c", "T34b")
                for row in views[case]["observations"]}
    check(set(indexed) == expected and len(witnesses) == len(expected) == 4,
          "Missing, duplicate or unexpected known limitation witnesses")
    for case in ("T17c", "T34b"):
        missing, shared = views[case]["observations"]
        check(missing["receipt"] is None and
              shared["receipt"] == wal[shared["request"]]["observed_receipt"], f"{case} lacks the receipt contrast")
        for outcome in (missing, shared):
            witness = indexed[case, outcome["request"]]
            check(witness["verdict"] == "SATISFIED" and witness["receipt"] == outcome["receipt"],
                  f"{case}: declared-endpoint witness did not preserve the observed receipt and verdict")
    return len(witnesses)


def check_branch_controls(path, views, wal, cut):
    history = keyed(rows(path, "history-controls"), "case")
    check(history["T16a-descendant-only"]["files"] == ["00000003.history"] and
          not history["T16"]["files"], "T16 missing-history controls not isolated")
    conflicts = keyed(rows(path, "history-conflict"), "case")
    identical, = rows(path, "identical-history")
    check(set(conflicts) == {"T17b", "T17b-anchor"}, "T17b collision directions are incomplete")
    conflict = conflicts["T17b"]
    check(conflict["authority"] != conflict["clone"] and
          len(identical["sha256"]) == 64 and identical["history"], "incomplete reused-timeline witnesses")
    for label in ("T17b", "T17b-anchor", "T17c", "T34b"):
        witness = views[label]["observations"][0]
        check(witness["baseline"]["numeric"] and witness["baseline"]["strict_tli"] and
              witness["receipt"] is None, f"{label} lacks numeric and strict-timeline sensitivity")
    check_foreign_anchor(views, wal, conflicts["T17b-anchor"])
    t34 = views["T34"]
    old = wal[t34["observations"][0]["request"]]
    check(t34["after"]["system"] == old["system"] and t34["after"]["database"] != old["database_oid"],
          "T34 did not replace the database within the same system")
    check_rejoin(path, views, cut)
    return check_limitations(path, views, wal)


def write_case_counts(path, measurements):
    with path.open("w", encoding="utf-8", newline="") as stream:
        table = csv.writer(stream, delimiter="\t", lineterminator="\n")
        table.writerow(("scenario", "runs", "min_tracked", "max_tracked", "numeric_false_accepts_missing"))
        for case, values in sorted(measurements.items()):
            cohort, numeric_missing = zip(*values, strict=True)
            table.writerow((case, len(values), min(cohort), max(cohort), sum(numeric_missing)))


def audit(root, *, case_counts=None):
    with (root / "run-summary.json").open() as stream:
        results = json.load(stream)
    check(len(results) >= 20, "G1-C2 requires 20 independent seeded runs per scenario")
    seeds = set()
    aggregate = Counter()
    measurements = defaultdict(list)
    mismatches = []
    controls = 0
    systems = set()
    for result in results:
        seed = result["seed"]
        check(seed not in seeds and result["result"] == "PASS", "duplicate or failed seed")
        path = root / f"s{seed}"
        identity, = rows(path, "run")
        check(identity["seed"] == seed, f"{path.name}: wrong seed identity")
        writer = rows(path, "writer")[0]
        system = writer["system"]
        check(system not in systems, f"{path.name}: writer system ID reused")
        seeds.add(seed)
        systems.add(system)
        controls += identity["controls"]
        statistics, errors = audit_seed(path, identity, writer, measurements)
        aggregate.update(statistics)
        mismatches.extend(errors)
    check(controls >= 5, "G1-C3 requires controlled negative and positive evidence in at least five seeds")
    false_satisfied = aggregate.pop("false_satisfied", 0)
    false_diverged = aggregate.pop("false_diverged", 0)
    known_limitation_witnesses = aggregate.pop("known_limitation_witnesses")
    check(false_satisfied == false_diverged == 0,
          f"Incorrect candidate outcomes: false SATISFIED={false_satisfied}, false DIVERGED={false_diverged}")
    check(not mismatches, next(iter(mismatches), ""))
    if case_counts is not None:
        write_case_counts(case_counts, measurements)
    return dict(result="PASS", seeds=sorted(seeds), independent_writer_systems=len(systems),
                runs_per_core_case=len(seeds), controls_runs=controls, outcomes=dict(aggregate),
                false_satisfied=false_satisfied, false_diverged=false_diverged,
                known_limitation_witnesses=known_limitation_witnesses)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--case-counts", type=Path)
    args = parser.parse_args()
    print(json.dumps(audit(args.root, case_counts=args.case_counts), sort_keys=True, indent=2))
