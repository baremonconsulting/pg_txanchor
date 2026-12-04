"""Reconcile TXA-03 scenario outcomes with the recorded receipt and WAL evidence."""

import argparse
import json
from collections import Counter
from pathlib import Path


CORE = ("T10", "T11", "T12", "T13", "T14", "T15", "T27", "T35")
BRANCH = {"T16", "T16a-descendant-only", "T16a-unproved", "T16b", "T16c", "T16d",
          "T17a", "T17b", "T17c", "T23", "T34", "T34b"}
LOSSY = {"T11", "T12", "T13", "T14", "T15"}
REFUSALS = {
    "T16": "HISTORY_UNKNOWN",
    "T16a-unproved": "HISTORY_UNKNOWN",
    "T16b": "HISTORY_UNKNOWN",
    "T16c": "HISTORY_UNKNOWN",
    "T16d": "HISTORY_UNKNOWN",
    "T17a": "CLUSTER_MISMATCH",
    "T17b": "HISTORY_UNKNOWN",
    "T17c": "AUTHORITY_UNKNOWN",
    "T23": "UNSUPPORTED",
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


def audit_seed(path, summary):
    cases = keyed(rows(path, "cases"), "case")
    views = keyed(rows(path, "observations"), "case")
    captures = keyed(rows(path, "attempts"), "request")
    wal = keyed(rows(path, "oracle"), "request")
    losing = {k for k, row in captures.items() if row["case"] in {"lost", "marker"}}
    common = {k for k, row in captures.items() if row["case"] == "common"}
    check(len(common) >= 100 and losing and set(captures) == set(wal),
          f"{path.name}: incomplete capture oracle")
    check(all(case in cases and cases[case]["result"] == "PASS" for case in CORE),
          f"{path.name}: missing core outcome")
    check(all(cases[case]["count"] >= 100 for case in CORE), f"{path.name}: small cohort")
    if summary["controls"]:
        check(BRANCH <= set(cases) and all(cases[c]["result"] == "PASS" for c in BRANCH),
              f"{path.name}: incomplete G1-C3 controls")

    for key, row in wal.items():
        anchor, record = captures[key], row["commit"]
        prefix, version, kind, system, database, timeline, xid, end, request = anchor["token"].split(":")
        check((prefix, version, kind, request) == ("TXA1", "v1", "exact", key) and
              anchor["arm"] == "ARMED" and anchor["write"] == "CAPTURED" and
              anchor["second"] == "UNAVAILABLE:NO_TOKEN" and
              record[3:5] == ["Transaction", "COMMIT"] and int(xid) == anchor["top"] == row["top"] and
              record[2] == anchor["top"] % 2**32 and row["observed_receipt"] ==
              [anchor["operation"], anchor["top"]] and
              lsn(record[0]) < lsn(end) == lsn(record[1]) <= lsn(row["flush_before_take"]) and
              (int(system), int(database), int(timeline)) ==
              (row["system"], row["database_oid"], row["timeline"]),
              f"{path.name}: unmatched original token {key}")

    stats = Counter()
    for case, view in views.items():
        check(view["before"]["backend"] == view["after"]["backend"] and
              view["snapshot"] and view["snapshot_time"], f"{path.name}/{case}: missing snapshot affinity")
        seen = keyed(view["observations"], "request")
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
            check(outcome["actual"] == want == outcome["expected"] and
                  (outcome["actual"] != "SATISFIED" or exact_receipt), f"{path.name}/{case}: wrong outcome for {request}")
            if case != "T27":
                record = wal[request]["commit"]
                check((outcome["start"], outcome["end"], outcome["xid"]) ==
                      (lsn(record[0]), lsn(record[1]), a["top"]), f"{path.name}/{case}: anchor drift")
            stats[outcome["actual"]] += 1

    cut, = rows(path, "fork-oracle")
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
        check_branch_controls(path, views, wal)
    stats["source_anchors"] = len(captures)
    return stats


def check_branch_controls(path, views, wal):
    history = keyed(rows(path, "history-controls"), "case")
    check(history["T16a-descendant-only"]["files"] == ["00000003.history"] and
          not history["T16"]["files"], "T16 missing-history controls not isolated")
    conflict, = rows(path, "history-conflict")
    identical, = rows(path, "identical-history")
    check(conflict["authority"] != conflict["clone"] and
          len(identical["sha256"]) == 64 and identical["history"], "incomplete reused-timeline witnesses")
    for label in ("T17b", "T17c", "T34b"):
        witness = views[label]["observations"][0]
        check(witness["baseline"]["numeric"] and witness["baseline"]["strict_tli"] and
              witness["receipt"] is None, f"{label} lacks numeric and strict-timeline sensitivity")
    for label in ("T17c", "T34b"):
        check(views[label]["observations"][1]["receipt"] is not None, f"{label} lacks the shared receipt")
    t34 = views["T34"]
    old = wal[t34["observations"][0]["request"]]
    check(t34["after"]["system"] == old["system"] and t34["after"]["database"] != old["database_oid"],
          "T34 did not replace the database within the same system")
    if "T23" not in views:
        check("requested timeline" in (path / "rejoin-control.log").read_text(),
              "T23 startup refusal was not tied to conflicting timelines")


def audit(root):
    with (root / "run-summary.json").open() as stream:
        results = json.load(stream)
    check(len(results) >= 20, "G1-C2 requires 20 independent seeded runs per scenario")
    seeds = set()
    aggregate = Counter()
    controls = 0
    systems = set()
    for result in results:
        seed = result["seed"]
        check(seed not in seeds and result["result"] == "PASS", "duplicate or failed seed")
        path = root / f"s{seed}"
        identity, = rows(path, "run")
        check(identity["seed"] == seed, f"{path.name}: wrong seed identity")
        system = rows(path, "writer")[0]["system"]
        check(system not in systems, f"{path.name}: writer system ID reused")
        seeds.add(seed)
        systems.add(system)
        controls += identity["controls"]
        aggregate.update(audit_seed(path, identity))
    check(controls >= 1, "G1-C3 requires controlled negative and positive evidence")
    return dict(result="PASS", seeds=sorted(seeds), independent_writer_systems=len(systems),
                runs_per_core_case=len(seeds), controls_runs=controls, outcomes=dict(aggregate),
                false_satisfied=0, false_diverged=0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    print(json.dumps(audit(parser.parse_args().root), sort_keys=True, indent=2))
