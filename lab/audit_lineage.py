"""Reconcile TXA-03 scenario outcomes with the recorded receipt and WAL evidence."""

import argparse
import csv
import gzip
import json
import re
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
READ_OUTCOMES = {"SATISFIED", "BEHIND", "DIVERGED", "HISTORY_UNKNOWN", "AUTHORITY_UNKNOWN", "CLUSTER_MISMATCH",
                 "UNSUPPORTED", "TOPOLOGY_CHANGED", "INVALID_TOKEN", "NOT_COVERED", "TIMEOUT", "CANCELLED"}


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


class MissingEvidence(RuntimeError):
    """The observation required for a verdict was not retained."""


def required_bytes(path):
    try:
        raw = path.read_bytes()
    except FileNotFoundError as error:
        raise MissingEvidence(f"{path.parent.name}: missing {path.name}") from error
    if not raw:
        raise MissingEvidence(f"{path.parent.name}: empty {path.name}")
    return raw


def read_json(path):
    return json.loads(required_bytes(path))


def rows(path, name):
    records = [json.loads(line) for line in required_bytes(path / f"{name}.jsonl").splitlines()]
    check(all(isinstance(record, dict) for record in records), f"{name}: expected object records")
    return records


def audit_command(action):
    """Always distinguish an incomplete observation from an inconsistent one."""
    try:
        result = action()
    except (MissingEvidence, FileNotFoundError, KeyError) as error:
        result = dict(result="BLOCKED", reason=str(error))
    except Exception as error:
        result = dict(result="FAIL", reason=str(error), error_type=type(error).__name__)
    print(json.dumps(result, sort_keys=True, indent=2))
    return {"PASS": 0, "FAIL": 1, "BLOCKED": 2}[result["result"]]


def public_summary(report):
    """Export only the defined public counters; raw evidence stays private."""
    result = report["result"]
    check(result in {"PASS", "FAIL", "BLOCKED"}, "invalid audit status")
    summary = {"result": result}
    if "seeds" not in report:
        check(result != "PASS", "successful audit has no counters")
        return summary
    seeds = report["seeds"]
    check(isinstance(seeds, list) and all(type(seed) is int and seed >= 0 for seed in seeds), "invalid seeds")
    summary["seeds"] = seeds
    for key in ("independent_writer_systems", "runs_per_core_case", "controls_runs", "false_satisfied",
                "false_diverged", "eligible_refusals", "outcome_mismatches", "known_limitation_witnesses"):
        count = report[key]
        check(type(count) is int and count >= 0, "invalid public audit count")
        summary[key] = count
    allowed = {
        "outcomes": READ_OUTCOMES | {"lossy_numeric_false_acceptances", "completed_only_false_acceptances",
                                     "source_anchors", "source_anchors_timeline_2", "source_anchors_timeline_3",
                                     "target_wal_verified", "target_wal_record_mismatch", "target_wal_wal_unknown"},
        "evidence_checks": {"T11_reads", "T12_reads", "T12_wal_proofs", "T14_debugger_logs",
                            "T35_debugger_logs", "T23_startup_logs"} |
                           {f"operator_declaration_refusals_{case}" for case in BRANCH},
    }
    for name, keys in allowed.items():
        counts = report[name]
        check(isinstance(counts, dict) and set(counts) <= keys and
              all(type(count) is int and count >= 0 for count in counts.values()), "invalid public audit counters")
        summary[name] = counts
    return summary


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


def wal_segment_name(timeline, position, size):
    log, segment = divmod(position // size, 2**32 // size)
    return f"{timeline:08X}{log:08X}{segment:08X}"


def read_wal_proof(path, role, size):
    file = path / "private-wal" / f"{role}.wal.gz"
    if not file.is_file():
        raise MissingEvidence(f"{path.name}: missing T12 {role} WAL segment")
    check(not file.is_symlink() and not file.parent.is_symlink(), "T12 proof must be a retained file")
    with gzip.open(file, "rb") as stream:
        raw = stream.read(size + 1)
    check(len(raw) == size, f"T12 {role}: wrong segment size")
    return raw


def check_fork_provenance(path, views, wal, common, cut, writer):
    """Match T12's inherited COMMIT to each separately retained archive segment."""
    proof, = rows(path, "fork-bytes")
    end = lsn(cut["fork"])
    records = [wal[key] for key in common if lsn(wal[key]["commit"][1]) == end]
    check(len(records) == 1, "T12 lacks one independently decoded fork COMMIT")
    record = records[0]
    start = lsn(record["commit"][0])
    size = writer["wal_segment_size"]
    check(size == 1 << 20 and start < end and start // size == (end - 1) // size and end % size,
          "T12 fork COMMIT does not fit the fixture's segment")
    origin = wal_segment_name(1, start, size)
    child = wal_segment_name(2, start, size)
    check((lsn(proof["start"]), lsn(proof["end"]), proof["origin_segment"], proof["child_segment"]) ==
          (start, end, origin, child), "T12 recorded segment does not match the independent WAL oracle")
    inventory = rows(path, "wal-copies")
    if "segments" not in proof:
        raise MissingEvidence(f"{path.name}: T12 archived segment proof was not retained")
    segments = proof["segments"]
    references = {"origin": ("old-wal", 1, origin), "prefix": ("parent-prefix", 1, origin),
                  "child": ("authority-archive", 2, child)}
    check(set(segments) <= set(references), "T12 unexpected segment role")
    if set(segments) != set(references):
        raise MissingEvidence("T12 missing segment role")
    t11, t12 = views["T11"], views["T12"]
    check(t11["target"] == t12["target"] and t11["authority"] == t12["authority"] and
          t11["snapshot_time"] != t12["snapshot_time"], "T11 and T12 must be separately recorded reads")
    authority = t12["authority"]
    authorities = [row for row in rows(path, "authority")
                   if (row["system"], row["database"], row["timeline"], row["forks"], row["eligible"]) ==
                   (authority["system"], authority["database"], authority["history"]["tli"],
                    authority["history"]["forks"], authority["endpoints"])]
    if not authorities:
        raise MissingEvidence("T12 authority witness was not retained")
    check(len(authorities) == 1 and authorities[0]["writer"] == proof["authority"],
          "T12 archive writer disagrees with the observed authority")
    child_end = lsn(segments["child"]["through"])
    check(end < child_end <= t12["before"]["completed"]["end"], "T12 child archive cutoff disagreed")
    cutoffs = {"origin": lsn(cut["last_watermark"]), "prefix": end, "child": child_end}
    check(cutoffs["origin"] > end, "T12 original archive lacks the post-fork extent")
    actual = {}
    for role, (archive, timeline, name) in references.items():
        entry = segments[role]
        check(entry["archive"] == archive and entry["segment"] == name and
              lsn(entry["through"]) == cutoffs[role],
              f"T12 {role}: archive provenance disagreed")
        raw = read_wal_proof(path, role, size)
        digest = sha256(raw).hexdigest()
        node = proof["authority"] if role == "child" else "old-writer"
        seals = [row for row in inventory if Path(row["archive"]).name == archive and
                 row["timeline"] == timeline and lsn(row["through"]) == cutoffs[role]]
        if not seals:
            raise MissingEvidence(f"T12 {role}: missing archive seal receipt")
        check(len(seals) == 1 and seals[0]["node"] == node,
              f"T12 {role}: conflicting archive seal receipts")
        files = {item[0]: item[1] for item in seals[0]["files"]}
        check(len(files) == len(seals[0]["files"]), f"T12 {role}: duplicate archive inventory entry")
        if name not in files:
            raise MissingEvidence(f"T12 {role}: missing archive inventory entry")
        check(digest == entry["sha256"] == files[name],
              f"T12 {role}: archived segment differs from its seal receipt")
        actual[role] = raw
    first, last = start % size, end % size
    inherited = actual["origin"][first:last]
    check(inherited == actual["prefix"][first:last] == actual["child"][first:last] and
          sha256(inherited).hexdigest() == proof["bytes_sha256"], "T12 inherited COMMIT bytes disagree")
    check(not any(actual["prefix"][last:]) and actual["origin"][last:] != actual["prefix"][last:],
          "T12 bounded prefix did not preserve the distinct post-fork extent")
    decoded = []
    for timeline in (1, 2):
        text = required_bytes(path / f"T12-waldump-tli{timeline}.log").decode()
        matches = re.findall(r"^rmgr: Transaction .*?\btx:\s*(\d+),\s*lsn:\s*([0-9A-Fa-f]+/[0-9A-Fa-f]+),.*?\bdesc: (COMMIT\b[^\n]*)$",
                             text, re.M)
        check(len(matches) == 1, f"T12 timeline {timeline}: missing decoded COMMIT witness")
        xid, location, description = matches[0]
        commit_time = description.removeprefix("COMMIT ").replace(" UTC", "+00")
        check(int(xid) == record["top"] % 2**32 and lsn(location) == start and
              wal_commit_time_us(commit_time) == record["commit_time_us"],
              f"T12 timeline {timeline}: decoded COMMIT disagrees with writer oracle")
        decoded.append(description)
    check(decoded[0] == decoded[1], "T12 independently decoded COMMIT descriptions disagree")


def check_debugger_logs(path, views, cut):
    attached = keyed(rows(path, "debugger"), "label")
    finished = keyed(rows(path, "debugger-result"), "label")
    required = {"T14", "T35"}
    check(set(attached) <= required and set(finished) <= required, "unexpected debugger gate")
    if set(attached) != required or set(finished) != required:
        raise MissingEvidence("missing debugger gate")
    for label, record in attached.items():
        result = finished[label]
        log = required_bytes(path / f"gdb-{label}.log")
        text = log.decode()
        check(result["pid"] == record["pid"] and result["exit_code"] == 0 and result["reached"] and
              result["log_sha256"] == sha256(log).hexdigest() and
              text.count("Reached approved replay breakpoint") == 1 and
              re.search(rf"\bprocess {record['pid']}\) detached\]", text) and
              re.search(rf"\bxlogrecovery\.c:{record['line']}\b", text),
              f"{label}: debugger did not establish the recorded gate")
        if label == "T35":
            race = views["T35-race"]
            gate, = rows(path, "T35-gate")
            check(record["field"] == "replayEndRecPtr" and record["node"] == race["target"] and
                  lsn(record["end"]) == race["after"]["started"]["end"] and
                  lsn(record["pointer"]) == lsn(cut["marker"][1]), "T35 debugger witness disagreed with replay")
            check(lsn(gate["fork"]) == lsn(cut["fork"]) and gate["marker"] == race["marker"] and
                  (gate["completed_tli"], lsn(gate["completed"])) ==
                  (race["after"]["completed"]["tli"], race["after"]["completed"]["end"]) and
                  (gate["started_tli"], lsn(gate["started"])) ==
                  (race["after"]["started"]["tli"], race["after"]["started"]["end"]),
                  "T35 recorded gate differs from independent replay evidence")
        else:
            gate, = rows(path, "T14-gate")
            cascade = views["T14-before-switch"]
            after = cascade["after"]
            relay = [row for row in rows(path, "nodes")
                     if row["role"] == "standby" and row["target"] == views["T11"]["target"]]
            if not relay:
                raise MissingEvidence("T14 relay identity was not retained")
            check(record["field"] == "lastReplayedEndRecPtr" and
                  record["node"] == cascade["target"] and
                  lsn(record["end"]) == lsn(gate["switch_end"]) and
                  lsn(record["pointer"]) == lsn(cut["fork"]) <= lsn(gate["switch_start"]) < lsn(gate["switch_end"]) and
                  gate["kind"] in ("END_OF_RECOVERY", "CHECKPOINT_SHUTDOWN") and len(relay) == 1 and
                  gate["sender_port"] == relay[0]["port"] == views["T11"]["after"]["endpoint"] and
                  (gate["completed"], gate["started"], gate["received"]) ==
                  (after["completed"]["tli"], after["started"]["tli"], after["receiver_tli"]),
                  "T14 debugger witness disagreed with the observed boundary")


def lossy_cohort(view, wal, common, losing, case):
    expected = common | losing
    timelines = {"T14": (2,), "T13": (2, 3), "T15": (2, 3)}.get(case, ())
    authority = view["authority"]
    history = authority["history"]
    for timeline in timelines:
        ancestors = [row for row in history["forks"] if row[0] < timeline]
        start = ancestors[-1][1] if ancestors else 0
        end = dict(history["forks"]).get(timeline, view["before"]["completed"]["end"])
        children = {request for request, row in wal.items()
                    if (row["system"], row["database_oid"], row["timeline"]) ==
                    (authority["system"], authority["database"], timeline) and
                    row["writer_history"] == ancestors and start <= lsn(row["commit"][0]) < lsn(row["commit"][1]) <= end}
        if not children:
            raise MissingEvidence(f"{case}: no independently recorded COMMIT on timeline {timeline}")
        expected |= children
    return expected


def audit_seed(path, summary, writer, measurements, *, evidence_checks=None):
    if evidence_checks is None:
        evidence_checks = Counter()
    cases = keyed(rows(path, "cases"), "case")
    views = keyed(rows(path, "observations"), "case")
    captures = keyed(rows(path, "attempts"), "request")
    wal = keyed(rows(path, "oracle"), "request")
    check(set(captures) == set(wal), f"{path.name}: incomplete capture oracle")
    cut, = rows(path, "fork-oracle")
    common, losing = check_original_cohorts(path, writer, captures, wal, cut)
    if len(common) < 100 or not losing:
        raise MissingEvidence(f"{path.name}: incomplete capture oracle")
    required_views = CORE_VIEWS | (BRANCH if summary["controls"] else set())
    required_cases = required_views | {"T35"}
    check(set(views) <= required_views and set(cases) <= required_cases and
          all(case["result"] == "PASS" for case in cases.values()), f"{path.name}: unexpected or failed scenario results")
    if set(views) != required_views or set(cases) != required_cases or any(cases[case]["count"] < 100 for case in CORE):
        raise MissingEvidence(f"{path.name}: incomplete scenario coverage")
    check_fork_provenance(path, views, wal, common, cut, writer)
    check_debugger_logs(path, views, cut)
    evidence_checks.update(T12_wal_proofs=1, T14_debugger_logs=1, T35_debugger_logs=1)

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
            check(set(seen) == lossy_cohort(view, wal, common, losing, case),
                  f"{path.name}/{case}: incomplete or unexpected COMMIT cohort")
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
            check(actual in READ_OUTCOMES, f"{path.name}/{case}: invalid read outcome")
            stats["false_satisfied"] += actual == "SATISFIED" and (not exact_receipt or want != "SATISFIED")
            stats["false_diverged"] += actual == "DIVERGED" and (
                want != actual or receipt is not None or not excluded_by_fork(view, wal[request]))
            stats["eligible_refusals"] += want == "SATISFIED" and actual != "SATISFIED"
            if actual == want and ((want == "UNSUPPORTED" and view["before"]["unsupported"]) or
                                   (want == "AUTHORITY_UNKNOWN" and view["before"]["endpoint"] not in
                                    view["authority"]["endpoints"])):
                evidence_checks[f"operator_declaration_refusals_{case}"] += 1
            if actual != want or outcome["expected"] != want:
                mismatches.append(f"{path.name}/{case}: wrong outcome for {request}, wanted {want}, saw {actual}")
            if case != "T27":
                record = wal[request]["commit"]
                check((outcome["start"], outcome["end"], outcome["xid"]) ==
                      (lsn(record[0]), lsn(record[1]), a["top"]), f"{path.name}/{case}: anchor drift")
            stats[actual] += 1

    negative = keyed(rows(path, "negative-baseline"), "case")
    check(negative.keys() == LOSSY and all(negative[name]["accepts_missing"] == numeric_missing[name]
                                          for name in LOSSY), "lossy baseline counts differ from the observations")
    evidence_checks.update(T11_reads=len(views["T11"]["observations"]),
                           T12_reads=len(views["T12"]["observations"]))

    for case, result in cases.items():
        measurements[case].append((result["count"], numeric_missing[case]))

    race = views["T35-race"]
    check(cases["T35"]["count"] == len(race["observations"]) and
          cases["T35"]["stale_count"] == len(views["T35-stale"]["observations"]) and
          cases["T35"]["false_completed_only"] == stats["completed_only_false_acceptances"],
          "T35 summary differs from the observed counts")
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
        evidence_checks["T23_startup_logs"] += 1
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
    raw = required_bytes(log)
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
    results = read_json(root / "run-summary.json")
    seed_ids = [result["seed"] for result in results]
    check(len(set(seed_ids)) == len(seed_ids), "duplicate seed")
    check(all(result["result"] == "PASS" for result in results), "failed seed")
    if len(results) < 20:
        raise MissingEvidence("G1-C2 requires 20 independent seeded runs per scenario")
    seeds = set()
    aggregate = Counter()
    evidence_checks = Counter()
    measurements = defaultdict(list)
    mismatches = []
    controls = 0
    systems = set()
    for result in results:
        seed = result["seed"]
        path = root / f"s{seed}"
        identity, = rows(path, "run")
        check(identity["seed"] == seed, f"{path.name}: wrong seed identity")
        writer = rows(path, "writer")[0]
        system = writer["system"]
        check(system not in systems, f"{path.name}: writer system ID reused")
        seeds.add(seed)
        systems.add(system)
        controls += identity["controls"]
        statistics, errors = audit_seed(path, identity, writer, measurements, evidence_checks=evidence_checks)
        aggregate.update(statistics)
        mismatches.extend(errors)
    if controls < 5:
        raise MissingEvidence("G1-C3 requires controlled negative and positive evidence in at least five seeds")
    false_satisfied = aggregate.pop("false_satisfied", 0)
    false_diverged = aggregate.pop("false_diverged", 0)
    eligible_refusals = aggregate.pop("eligible_refusals", 0)
    known_limitation_witnesses = aggregate.pop("known_limitation_witnesses")
    success = not (false_satisfied or false_diverged or eligible_refusals or mismatches)
    if case_counts is not None:
        write_case_counts(case_counts, measurements)
    return dict(result="PASS" if success else "FAIL", seeds=sorted(seeds), independent_writer_systems=len(systems),
                runs_per_core_case=len(seeds), controls_runs=controls, outcomes=dict(aggregate),
                false_satisfied=false_satisfied, false_diverged=false_diverged,
                eligible_refusals=eligible_refusals, outcome_mismatches=len(mismatches),
                evidence_checks=dict(evidence_checks), known_limitation_witnesses=known_limitation_witnesses)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--case-counts", type=Path)
    args = parser.parse_args()
    raise SystemExit(audit_command(lambda: audit(args.root, case_counts=args.case_counts)))
