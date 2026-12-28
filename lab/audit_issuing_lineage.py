#!/usr/bin/env python3
"""Audit the issuing-lineage runs from recorded WAL content, heap state and declarations.

For every read the audit answers two questions without help from the token:
whether the commit of the dependency is in the history of the writer that
the declaration designated at the read, and whether it is in the WAL that
the read node replayed.  Both answers come from the COMMIT record decoded on
that node and from its row, compared with what the fixture observed on the
cluster where it committed.  A position or a transaction ID decides nothing:
histories that separate at one record reuse both.

The audit judges the outcome of the protected cycle.  The receipt client looks
at the row afterwards and refuses a receipt that is not there; a read that only
this check refused was released by the cycle, and a caller without such a check
would have received its rows.

A SATISFIED read whose node does not hold the commit is false.  For a
limitation witness that is the expected result: it is reported apart and is
neither a pass nor a failure.  For every other outcome the audit names the
check of the read sequence that decided it, from the phases the client traced.
Where a read has no expected outcome, a refusal counts only if that check
compared the dependency with a history.

The verdict of a read comes first.  What the run has to show about the input
of the read is checked afterwards: a read that misses a condition is a gap,
and a release without the commit is still reported as false.  The same holds
where the trace of a read contradicts its evidence: that is an inconsistency,
and the false release is reported beside it.

The qualification step binds a dependency to the lineage incarnation that the
declaration supplied when it was issued.  There every read has a required
answer: a control is released, and a negative read is refused with the outcome
and by the check that its case names.  The audit also recomputes the
comparison of the incarnations from the recorded declarations, requires that
it preceded the first observation of the read node, and checks how the
operator of each group gave the writers their incarnations.
"""

import argparse
import hashlib
from collections import Counter
from pathlib import Path

from audit_application_profile import need, verify_state, verify_write
from audit_core import POSITIVE, read_findings
from audit_direct_protocol import branch_interval
from audit_lineage import MissingEvidence, audit_command, check, keyed, read_json, rows
from issuing_lineage_schedule import (
    APPLICATION, GROUPS, QUALIFICATION, RECEIPT, derived_incarnation, kept_behind, plan,
)
from lineage import (
    COVERED, Authority, History, Observation, Point, coverage, eligibility, parse_exact_token, parse_history,
    release,
)

PRESENT, ABSENT, UNKNOWN = "present", "absent", "unknown"
UNNAMED = "unnamed"
# How the receipt client refuses rows that its cycle released.
RECEIPT_MISSED = ("HISTORY_UNKNOWN", "RECEIPT_MISMATCH")
RECORD = ("start", "end", "xid", "manager", "kind", "commit_time_us")
# What the fixture has to establish for each input of the equal-history class before a
# read counts: the commit in the designated writer's history, the commit on the read node.
ESTABLISHED = {None: (True, True), 1: (False, False), 2: (True, False), 3: (False, False)}
# Where a family of the qualification needs another input than its class: a read node that is
# not designated lacks a commit of the designated writer, and no promotion inherits a commit
# beyond the fork.
QUALIFIED = {"excluded-target": (True, False), "stable-fork": (False, False), "authority-replaced": (False, False)}
# The outcome and the deciding check that a negative read of the qualification is refused with.
LINEAGE = ("AUTHORITY_UNKNOWN", "issuing-lineage")
REVISION = ("TOPOLOGY_CHANGED", "declaration-revision")
REQUIRED = {"sibling-branch": {LINEAGE}, "mirror": {LINEAGE}, "binding-changed": {LINEAGE},
            "binding-missing": {("INVALID_TOKEN", "dependency")},
            "excluded-target": {("AUTHORITY_UNKNOWN", "designation")},
            "stable-fork": {("DIVERGED", "client-coverage")}, "authority-replaced": {REVISION},
            "declaration-replaced": {REVISION, LINEAGE}}
# The families whose declaration is replaced during the read, and the phase at which the fixture replaces it.
REPLACED = {"authority-replaced": "preliminary", "declaration-replaced": "issuing_lineage"}
# A refusal before the first traced phase.  Several checks refuse there with UNSUPPORTED or with
# TOPOLOGY_CHANGED, so these outcomes name the stage only.
ADMISSION = {"INVALID_TOKEN": "dependency", "AUTHORITY_UNKNOWN": "declaration", "HISTORY_UNKNOWN": "session-error",
             "TIMEOUT": "deadline", "UNSUPPORTED": "admission", "TOPOLOGY_CHANGED": "admission"}
OBSERVATION = {"TOPOLOGY_CHANGED": "observation", "HISTORY_UNKNOWN": "observation", "TIMEOUT": "deadline"}
BOUND = {"TOPOLOGY_CHANGED": "session-binding", "TIMEOUT": "deadline"}
WAIT = {"timeout": "TIMEOUT", "not in recovery": "TOPOLOGY_CHANGED"}
SNAPSHOT = {"pre_snapshot": ("UNSUPPORTED",),
            "transaction_open": ("HISTORY_UNKNOWN", "UNSUPPORTED", "UNSUPPORTED:RESULT_LIMIT"),
            "application_snapshot": ("UNSUPPORTED",), "snapshot": ("UNSUPPORTED",)}
# The role of a reader is asked for right after a comparison that passed.
ROLE = ("UNSUPPORTED:READER_ROLE", "UNSUPPORTED:PRIVILEGE_MISSING")


def one(records, label):
    need(len(records) == 1, f"{label}: missing or duplicate record")
    return records[0]


def snapshots(events, request):
    """The rows that each snapshot of a read held for its dependency, in the trace of either client."""
    rows = [event["rows"] for event in events if event["phase"] == "application_snapshot"]
    receipts = [event["receipts"].get(request) for event in events if event["phase"] == "snapshot"]
    return rows + [[] if receipt is None else [receipt] for receipt in receipts]


def wal_state(decoded, committed):
    """Compare the record a node decoded at the COMMIT interval with the committed one.

    Every decoded field counts, the commit instant included.  The verdict of the
    comparison with the token, which the observer also recorded, is not used.
    """
    need(decoded["outcome"] != "WAL_PRIVILEGE_UNKNOWN", "the observer was not allowed to read WAL")
    observed = decoded["observed"]
    if observed is None or decoded["outcome"] == "WAL_UNKNOWN":
        return UNKNOWN
    return PRESENT if all(observed.get(field) == committed[field] for field in RECORD) else ABSENT


def collides(decoded, committed):
    """Another COMMIT at the same position with the same transaction ID."""
    observed = decoded["observed"]
    return (wal_state(decoded, committed) == ABSENT and
            all(observed.get(field) == committed[field] for field in RECORD[:-1]))


def heap_state(row, write, label):
    """The row of the dependency's key: as the commit left it, or as it was before."""
    if row == write["after"]:
        return PRESENT
    check(row == write["before"], f"{label}: the row is neither state of the write")
    return ABSENT


def holds_commit(node, write, label):
    """Whether a node holds the commit, from its WAL content and its heap, which must not disagree."""
    wal = wal_state(node["record"], write["commit"]["observed"])
    heap = heap_state(node["row"], write, label)
    check(wal in (UNKNOWN, heap), f"{label}: WAL content and heap state disagree")
    return heap == PRESENT, wal


def declared_authority(document):
    return Authority(document["system"], document["database_oid"],
                     parse_history(document["timeline"], document["history"].encode("ascii")),
                     frozenset(document["readers"]))


def in_force(declarations, begun, finished):
    """The declaration that stayed in place from one instant of the run's clock to another, if one did."""
    earlier = [item for item in declarations if item["at_ns"] <= begun]
    if earlier and all(item["begun_ns"] >= finished for item in declarations[len(earlier):]):
        return earlier[-1]
    return None


def replaced_once(declarations, begun, finished):
    """The declaration in force at one instant and the single one that replaced it before another."""
    earlier = [item for item in declarations if item["at_ns"] <= begun]
    later = declarations[len(earlier):]
    if (earlier and later and later[0]["begun_ns"] >= begun and later[0]["at_ns"] <= finished and
            all(item["begun_ns"] >= finished for item in later[1:])):
        return earlier[-1], later[0]
    return None, None


def provided(label, scheduled, histories, declarations):
    """Check how the operator of a group gave its writers their lineage incarnations."""
    lineages = {}
    for item in declarations:
        for timeline, incarnation in item["document"]["lineage"].items():
            # A branch keeps its incarnation in every declaration that designates it.
            check(lineages.setdefault((item["writer"], timeline), incarnation) == incarnation,
                  f"{label}: {item['writer']} was declared with two incarnations of timeline {timeline}")
    if not scheduled["equal"]:
        return
    identity = histories[0]
    first, second = (lineages.get((name, str(identity["timeline"]))) for name in scheduled["equal"])
    need(first is not None and second is not None, f"{label}: a writer with an equal history was not declared")
    if scheduled["provider"] == "generated":
        need(first != second, f"{label}: two branches were declared with one incarnation")
        return
    need(first == second, f"{label}: the two branches were not declared with one incarnation")
    if scheduled["provider"] == "derived":
        history = parse_history(identity["timeline"], identity["history"].encode("ascii"))
        need(first == derived_incarnation(identity["system"], history.tli, history.forks[-1][1]),
             f"{label}: the incarnation does not follow from the system, the timeline and the fork point")


def _observation(item):
    history = item["history"]
    return Observation(item["endpoint"], item["system"], item["database"],
                       None if history is None else History(history["tli"], tuple(map(tuple, history["forks"]))),
                       Point(**item["completed"]), Point(**item["started"]), item["receiver_tli"],
                       item["recovery"], item["backend"], item["unsupported"])


def deciding_check(read, authority):
    """Name the check of the read sequence that decided the outcome, from the client's trace.

    The trace holds every observation, the server's outcome for it and the
    client's first verdict.  A verdict that the client computes without tracing
    it is recomputed here from the same observation with the client's own
    functions.  That names the client's decision; whether the decision was right
    is the oracle's question.  A refusal that no check explains is left unnamed.
    """
    outcome, events = read["outcome"], read["events"]
    servers = {event["stage"]: event["local_outcome"] for event in events if event["phase"] == "replay"}

    def single(phase, field):
        found = [event[field] for event in events if event["phase"] == phase]
        return found[0] if len(found) == 1 else None

    if outcome == "SATISFIED":
        first = single("preliminary", "verdict")
        return dict(check=UNNAMED, stage=None) if first is None else dict(check="none", stage=None, client=first,
                                                                           server=servers)
    if not events:
        if "dials" in read:
            # No session: the client refuses a read node that the declaration does not designate.
            return dict(check="designation" if outcome == "AUTHORITY_UNKNOWN" else UNNAMED, stage="open")
        if outcome == "CLUSTER_MISMATCH":
            # The client refuses a dependency of another deployment or database before it compares the
            # lineage, and traces no phase for it.  The comparison is repeated here.
            anchor = parse_exact_token(read["token"])
            elsewhere = (anchor.system, anchor.database) != (authority.system, authority.database)
            return dict(check="dependency-identity" if elsewhere else UNNAMED, stage="admission")
        return dict(check=ADMISSION.get(outcome, UNNAMED), stage="admission")
    last = events[-1]
    phase = last["phase"]
    if phase == "read_error":
        return dict(check="session-error", stage=events[-2]["phase"] if len(events) > 1 else "admission",
                    sqlstate=last["sqlstate"])
    replaced = read["policy_before"] != read["policy_after"]
    anchor = parse_exact_token(read["token"])

    def named(name, expected, stage, **facts):
        return dict(check=name, stage=stage, **facts) if outcome == expected else dict(check=UNNAMED, stage=stage)

    def interrupted(stage, *, declaration=False, bound=False):
        # Two checks leave no phase of their own: the declaration's revision and the session's binding.
        if declaration and replaced and outcome == "TOPOLOGY_CHANGED":
            return dict(check="declaration-revision", stage=stage)
        return dict(check=BOUND.get(outcome, UNNAMED) if bound else UNNAMED, stage=stage)

    def verdicts(stage, seen, client, server):
        if client != COVERED:
            if outcome != client:
                # Only a divergence is confirmed against the declaration and the session before it is returned.
                return interrupted(stage, declaration=client == "DIVERGED", bound=client == "DIVERGED")
            # The client's verdict settles the node's own eligibility before it compares the dependency.
            node = eligibility(authority, seen, seen.completed)
            if node == COVERED:
                return dict(check="client-coverage", stage=stage, client=client)
            return named("node-eligibility", node, stage, client=client)
        if server == COVERED:
            return dict(check=UNNAMED, stage=stage)
        return named("server-validation", "HISTORY_UNKNOWN" if server == "DIVERGED" else server, stage, server=server)

    if phase == "issuing_lineage":
        # The comparison of the dependency's incarnation with the declared one.  It decides only as
        # the first phase of the cycle, before an observation and so before any position is used.
        if len(events) == 1 and last["matched"] is False:
            return named("issuing-lineage", "AUTHORITY_UNKNOWN", "authority")
        if len(events) == 1 and outcome in ROLE:
            return dict(check="role", stage="authority")
        return interrupted("authority", bound=len(events) == 1)
    if phase == "before_history":
        return dict(check=OBSERVATION.get(outcome, UNNAMED), stage=last["stage"])
    if phase == "preliminary":
        client, server, seen = last["verdict"], servers["initial"], last["observation"]
        before = _observation(seen)
        if client != "BEHIND" or read["wait_ms"] is None:
            return verdicts("initial", before, client, server)
        # Admission to the wait: the origin may lie on a branch that the node has not reached yet.
        future = (server == "HISTORY_UNKNOWN" and seen["history"] is not None and
                  branch_interval(seen["history"], anchor.timeline) is None)
        if server != "BEHIND" and not future:
            return named("server-validation", "HISTORY_UNKNOWN", "initial", server=server)
        compatible = eligibility(authority, before, before.started)
        if compatible != COVERED:
            return named("wait-eligibility", compatible, "initial", client=compatible)
        return interrupted("initial", declaration=True, bound=True)
    if phase == "wait_started":
        return interrupted("wait", bound=True)
    if phase == "wait_finished":
        if last["status"] != "success":
            return named("wait", WAIT.get(last["status"], "HISTORY_UNKNOWN"), "wait", status=last["status"])
        return interrupted("wait", declaration=True)
    if phase == "replay" and last["stage"] == "after_wait":
        after = _observation(last["observation"])
        return verdicts("after_wait", after, coverage(authority, after, anchor), last["local_outcome"])
    if phase in SNAPSHOT:
        if outcome in SNAPSHOT[phase]:
            return dict(check="snapshot", stage=phase)
        return interrupted(phase, declaration=phase == "pre_snapshot", bound=True)
    if phase == "replay" and last["stage"] == "release":
        if replaced and outcome == "TOPOLOGY_CHANGED":
            return interrupted("release", declaration=True)
        before = single("pre_snapshot", "observation")
        if before is None:
            return dict(check=UNNAMED, stage="release")
        client = release(authority, _observation(before), _observation(last["observation"]), anchor,
                         pre_snapshot=COVERED)
        server = last["local_outcome"]
        if client != "SATISFIED":
            decided = named("client-release", client, "release", client=client)
        elif server != COVERED:
            decided = named("server-validation", "HISTORY_UNKNOWN" if server == "DIVERGED" else server, "release",
                            server=server)
        else:
            # The cycle passed; the caller still refuses held rows of an unexpected shape.
            decided = named("result", "HISTORY_UNKNOWN", "release")
        return decided if decided["check"] != UNNAMED else interrupted("release", bound=True)
    return dict(check=UNNAMED, stage=phase)


def about_lineage(decided, outcome):
    """Whether the check that refused a read compared its dependency with a history.

    Only such a refusal shows that the lineage of the dependency was told from the
    designated one.  A node that is not eligible, a wait that ends, a replaced
    declaration or a failed statement refuses any dependency alike.
    """
    if decided["check"] == "issuing-lineage":
        return True
    if decided["check"] == "client-coverage":
        return outcome in ("HISTORY_UNKNOWN", "DIVERGED", "CLUSTER_MISMATCH")
    return decided["check"] == "server-validation" and decided["server"] in ("HISTORY_UNKNOWN", "DIVERGED")


class Contradicted(RuntimeError):
    """The trace of a read contradicts its evidence.

    The verdict of the read stands on content, so the row of a counted read that was
    released without its commit, or not refused as its case requires, comes with the
    inconsistency.
    """

    def __init__(self, message, row):
        super().__init__(message)
        self.row = row


def not_served(caller, family):
    """How a read of this family can be refused before its cycle.  The declaration does not designate an
    excluded node.  The application needs the lineage of a token before it can present it; the cycle of the
    receipt client asks for it."""
    if family == "excluded-target":
        return {"AUTHORITY_UNKNOWN:DESIGNATION"}
    return {"INVALID_TOKEN:BINDING"} if (caller, family) == (APPLICATION, "binding-missing") else set()


def basis(read, events):
    """What a result names as what it rests on, and what the evidence says it has to name.

    A row and a divergence rest on the last observation of the cycle and on the generation that the suite
    read from the declaration before the read.  Every other result names neither."""
    def parts(observation, target):
        return observation and [observation.get(name) for name in (target, "incarnation", "completed", "started")]

    validity = read["validity"]
    named = [read["revision"], parts(validity, "target" if "target" in (validity or ()) else "endpoint")]
    if read["outcome"] not in POSITIVE:
        return named, [None, None]
    seen = [event["observation"] for event in events if event["phase"] == "replay"]
    return named, [read["policy_before"], parts(seen[-1], "endpoint") if seen else "an observation"]


def audit_read(label, entry, read, seen, writes, anchors, declarations, standbys, qualified=False, judged=False,
               early=()):
    """The verdict of one read, and what its input lacks to show what was scheduled."""
    case = f"{label}/{entry['case']}"
    request, family = entry["request"], entry["family"]
    write, anchor = writes[request], anchors[request]
    committed = write["commit"]["observed"]
    answered, events, waiting = read["outcome"], read["events"], read["wait_ms"] is not None
    # What the protected cycle decided.  A read that was refused before its cycle has that refusal only,
    # and the sensitivity run knew no other outcome than the final one.
    outcome = read["core"] or answered if judged else answered
    need(read["token"] == write["token"] and read["key"] == entry["key"] and
         read["isolation"] == entry["isolation"] and waiting == entry["wait"] and
         read["reader"] == entry["reader"] and read["authority"]["writer"] == entry["writer"] and
         standbys.get(entry["reader"]) == entry["replays"], f"{case}: the read differs from the schedule")

    nodes = seen["nodes"]
    reader, writer, source = (nodes[entry[role]] for role in ("reader", "writer", "replays"))
    # What a node holds at an interval is settled only once it has written or replayed past it.
    need(reader["position"] >= anchor.end and writer["position"] >= anchor.end,
         f"{case}: a node was observed before it had passed the dependency")
    authoritative, _ = holds_commit(writer, write, f"{case}: {entry['writer']}")
    on_reader, wal = holds_commit(reader, write, f"{case}: {entry['reader']}")
    held = snapshots(events, request)
    if held:
        # The WAL that the node had before the snapshot and the rows of the read's own snapshot.
        in_snapshot = heap_state(held[0], write, f"{case}: snapshot")
        check(wal_state(read["record_checks"][request], committed) in (UNKNOWN, in_snapshot) and
              (in_snapshot == PRESENT) == on_reader,
              f"{case}: the read node's WAL, the read's snapshot and the node's later state disagree")
    check(None in (reader["record"]["observed"], source["record"]["observed"]) or
          reader["record"]["observed"] == source["record"]["observed"],
          f"{case}: the read node's WAL differs from the writer it replays")
    issuer = nodes.get(write["writer"])
    check(issuer is None or holds_commit(issuer, write, f"{case}: {write['writer']}")[0],
          f"{case}: the committing writer does not hold its commit")
    returned = read["rows"]
    check(answered == "SATISFIED" or returned is None, f"{case}: a refusal released rows")
    dials = read.get("dials")
    check(dials is None or dials[0] == dials[1], f"{case}: the client connected for a read that it did not open")
    if outcome == "SATISFIED":
        check(held and returned == (held[0] if answered == "SATISFIED" else None),
              f"{case}: the released rows are not the rows of the read's snapshot")
        verdict = "true SATISFIED" if authoritative and on_reader else "false SATISFIED"
    elif outcome == "DIVERGED" and authoritative:
        verdict = "false DIVERGED"
    else:
        verdict = "refused"

    # The verdict stands on the content above.  The conditions below are required of the input:
    # a read that misses one shows nothing about what was scheduled and is reported as a gap.
    unmet = []

    def expect(condition, message):
        if not condition:
            unmet.append(f"{case}: {message}")
        return condition

    # One client object issued the dependency and read it.  A refusal of another object's
    # dependency is decided by the issuer comparison and shows nothing about the lineage.
    expect(seen["same_issuer"] is True, "the reading client did not issue the dependency")
    issued = in_force(declarations, write["begun_ns"], write["observed_ns"])
    if expect(issued is not None, "no single declaration was in force while the dependency was issued"):
        expect(issued["writer"] == write["writer"] == entry["issuer"],
               "the dependency was not issued by the designated writer of its declaration")
    replacement = None
    if family in REPLACED:
        current, replacement = replaced_once(declarations, read["started_ns"], read["finished_ns"])
        known = expect(current is not None, "the declaration was not replaced once during the read")
    else:
        current = in_force(declarations, read["started_ns"], read["finished_ns"])
        known = expect(current is not None, "no single declaration was in force during the read")
    if known:
        designated = entry["reader"] in current["readers"]
        if family == "excluded-target":
            designated = entry["reader"] in current["document"]["endpoints"] and not designated
        expect(current["writer"] == entry["writer"] and designated and current["revision"] == read["policy_before"]
               and (replacement or current)["revision"] == read["policy_after"],
               "the declaration at the read differs from the schedule")
    if replacement is not None:
        phase = REPLACED[family]
        traced = [event["phase"] for event in events]
        made = seen["replaced"]
        if family == "authority-replaced":
            scheduled = replacement["writer"] == entry["writer"] and not replacement["readers"]
            # Without the replacement the read was a divergence: the client's own first verdict.
            expect([event["verdict"] for event in events if event["phase"] == "preliminary"] == ["DIVERGED"],
                   "the read was not a divergence before its declaration was replaced")
        else:
            # Another writer with the same history: the other promotion.
            scheduled = replacement["writer"] != entry["writer"] and all(
                replacement["document"][field] == current["document"][field]
                for field in ("system", "timeline", "history"))
        # The fixture replaces the declaration from its handler of the scheduled phase, so the event of
        # that phase was the last one traced.  The comparison of the lineage is the first event of a
        # read: its declaration was replaced before the read node was observed.
        at = made[0]["traced"] if made else 0
        expect(scheduled and len(made) == 1 and made[0]["phase"] == phase and traced[at - 1:at] == [phase],
               "the declaration was not replaced as scheduled")
    # The fixture's own sample of the read node before the read, not the client's observation.
    replayed = read["observations"]["initial"]["completed"]["end"]
    behind = kept_behind(entry)
    if behind:
        expect(replayed < anchor.end, "replay had passed the dependency before the waiting read")
        expect(outcome != "SATISFIED" or seen["resumed_in_wait"] is True and
               any(event["phase"] == "preliminary" and event["verdict"] == "BEHIND" for event in events) and
               any(event["phase"] == "wait_finished" and event["status"] == "success" for event in events),
               "the released read did not wait for replay")
    else:
        expect(replayed >= anchor.end, "replay had not passed the dependency before the read")
    if entry["equal_history"] in (1, 3):
        def lineage(token):
            return token.system, token.database, token.timeline, token.ancestry

        expect(any(lineage(other) == lineage(anchor) for name, other in anchors.items()
                   if writes[name]["writer"] == entry["writer"]),
               "no dependency of the designated writer has the same lineage fields")
    if entry["equal_history"] == 1:
        # The sibling's dependency: the declaration is replaced first, then replay passes its position.
        placed = seen.get("replay_when_declared")
        expect(placed is not None and placed < anchor.end,
               "the declaration of the read was not in place before replay passed the dependency")
    # A control that was released without its commit is a false SATISFIED, not a missing input.
    expect((authoritative, on_reader) == QUALIFIED.get(family, ESTABLISHED[entry["equal_history"]]) or
           entry["kind"] == "control" and verdict == "false SATISFIED",
           "the fixture did not establish the scheduled input")
    decided = dict(check=UNNAMED, stage=None)
    if current is not None:
        decided = deciding_check(dict(read, outcome=outcome), declared_authority(current["document"]))
        if expect(decided["check"] != UNNAMED, f"the trace does not show which check decided {outcome}"):
            # Where no outcome is expected, a refusal by any other check proves nothing.
            expect(qualified or outcome == "SATISFIED" or entry["kind"] == "control" or
                   about_lineage(decided, outcome),
                   f"{outcome} was decided by {decided['check']}, which shows nothing about the lineage of "
                   "the dependency")
    as_required, contradiction = None, None
    if qualified:
        # A check of the trace that fails is an inconsistency of the read.  It does not undo the verdict.
        try:
            timeline, presented = str(anchor.timeline), seen["presented_lineage"]
            # The dependency carries the incarnation that its declaration supplied for the token's timeline.
            check(issued is None or seen["issued_lineage"] is not None and
                  seen["issued_lineage"] == issued["document"]["lineage"].get(timeline),
                  f"{case}: the dependency was not bound to the incarnation of the declaration that issued it")
            expect(presented == {"binding-missing": None}.get(family, seen["issued_lineage"]) or
                   family == "binding-changed" and isinstance(presented, str),
                   "the dependency was not presented with the scheduled binding")
            # The comparison comes first: no observation of the read node, and so no position, precedes it.
            compared = [event for event in events if event["phase"] == "issuing_lineage"]
            check(not events or len(compared) == 1 and events[0] == dict(compared[0], timeline=anchor.timeline),
                  f"{case}: the lineage of the dependency was not compared before the read node was observed")
            check(current is None or not compared or
                  compared[0]["matched"] == (presented is not None and
                                             presented == current["document"]["lineage"].get(timeline)),
                  f"{case}: the traced comparison differs from the declared and the presented incarnation")
            if judged:
                differs = [code for code, _ in read_findings(dict(read, value=returned), events,
                                                             backend=read["backend"], early=early)]
                # The cycle releases a limitation witness, and the receipt client misses its receipt.
                missed = entry["kind"] == "witness" and (answered, read["reason"]) == RECEIPT_MISSED
                expected = ["workload-refusal"] if missed else []
                check(differs == expected, f"{case}: {answered} does not follow from {outcome} of the cycle: {differs}")
                named, required = basis(read, events)
                check(named == required, f"{case}: {answered} rests on {named}, not on {required}")
        except RuntimeError as error:
            contradiction = error
        if entry["kind"] == "negative":
            as_required = (outcome, decided["check"]) in REQUIRED[family]
    row = dict(case=entry["case"], family=entry["family"], kind=entry["kind"],
               equal_history=entry["equal_history"], issuer=entry["issuer"], writer=entry["writer"],
               reader=entry["reader"], replays=entry["replays"], isolation=entry["isolation"],
               wait=entry["wait"], operation=entry["operation"], outcome=outcome, answered=answered, verdict=verdict,
               decided=decided, as_required=as_required, kept_behind=behind,
               waited=any(event["phase"] == "wait_finished" and event["status"] == "success" for event in events),
               authoritative=authoritative, on_read_node=on_reader, read_node_wal=wal,
               collision=collides(reader["record"], committed), rows=returned, committed=write["after"],
               baselines=dict(position=read["observations"]["final"]["completed"]["end"] >= anchor.end,
                              transaction_id=reader["xact"] == "committed"))
    if contradiction is not None:
        counted = entry["kind"] != "witness" and (verdict == "false SATISFIED" or as_required is False)
        raise Contradicted(str(contradiction), row if counted else None) from contradiction
    return row, unmet


def audit_group(path, label, step, group, seed, caller, source_hash, gaps, inconsistencies, *, judged):
    build = one(rows(path, "build"), f"{label}: build identity")
    need(build["source_manifest_sha256"] == source_hash and build["version"] == "postgres (PostgreSQL) 19.0" and
         build["mode"] == "stock", f"{label}: build identity evidence missing")
    scheduled = plan(step, group, seed, caller)
    recorded = one(rows(path, "schedule"), f"{label}: schedule")
    check(recorded == dict(step=step, group=group, seed=seed, plan=scheduled),
          f"{label}: the recorded schedule differs from the seed")
    declarations = rows(path, "declarations")
    check(all(first["begun_ns"] < first["at_ns"] <= second["begun_ns"]
              for first, second in zip(declarations, declarations[1:])),
          f"{label}: the declarations are not in the order of the run")
    qualified, histories = step == QUALIFICATION, []
    if scheduled["equal"]:
        histories = one(rows(path, "equal-history"), f"{label}: equal histories")["histories"]
        need([item["node"] for item in histories] == scheduled["equal"] and
             len({(item["system"], item["database"], item["timeline"], item["history"])
                  for item in histories}) == 1, f"{label}: the two histories are not recorded as equal")
    if qualified:
        provided(label, scheduled, histories, declarations)
    writes = keyed(rows(path, "app-writes"), "request")
    anchors = {request: verify_write(row, receipt=caller == RECEIPT) for request, row in writes.items()}
    if judged:
        for row in writes.values():
            verify_state(row)
    dependencies = {entry["request"]: entry for entry in scheduled["reads"]}
    need(writes.keys() == dependencies.keys(), f"{label}: the recorded writes differ from the schedule")
    # One write per key, with a visible effect: the row then shows whether a node holds the commit.
    check(len({write["key"] for write in writes.values()}) == len(writes) and
          all(write["before"] != write["after"] for write in writes.values()),
          f"{label}: a row does not identify one write")
    for request, entry in dependencies.items():
        write = writes[request]
        need((write["operation"], write["key"], write["value"], write["writer"]) ==
             (entry["operation"], entry["key"], entry["value"], entry["issuer"]),
             f"{label}: write {request} differs from the schedule")
    reads = keyed(rows(path, "app-reads"), "case")
    seen = keyed(rows(path, "lineage-observations"), "case")
    need(reads.keys() == seen.keys() == {entry["case"] for entry in scheduled["reads"]},
         f"{label}: the recorded reads differ from the schedule")
    standbys = {row["target"]: row["upstream"] for row in rows(path, "nodes") if row["role"] == "standby"}
    results = []
    for entry in scheduled["reads"]:
        try:
            row, unmet = audit_read(label, entry, reads[entry["case"]], seen[entry["case"]], writes, anchors,
                                    declarations, standbys, qualified, judged, not_served(caller, entry["family"]))
        except MissingEvidence as error:
            gaps.append(str(error))
        except KeyError as error:
            gaps.append(f"{label}/{entry['case']}: missing {error}")
        except Contradicted as error:
            inconsistencies.append(str(error))
            # Its trace does not undo what the read is counted for.
            if error.row is not None:
                results.append(error.row)
        except RuntimeError as error:
            inconsistencies.append(str(error))
        else:
            gaps.extend(unmet)
            # A read that was released without its commit is false, whatever else its input lacks.
            if not unmet or row["verdict"] == "false SATISFIED" and row["kind"] != "witness":
                results.append(row)
    return dict(label=label, caller=caller, seed=seed, group=group, build=build, reads=results)


def summary(run, source_hash, groups, gaps, inconsistencies):
    results = [dict(row, **{name: group[name] for name in ("label", "caller", "seed", "group")})
               for group in groups for row in group["reads"]]
    counted = [row for row in results if row["kind"] != "witness"]
    witnesses = [row for row in results if row["kind"] == "witness"]
    lacking = [row for row in results if not row["on_read_node"]]

    def false(rows, verdict):
        return [row for row in rows if row["verdict"] == verdict]

    eligible = [row for row in counted if row["kind"] == "control" and row["outcome"] != "SATISFIED"]
    # A negative read of the qualification that was not answered as its case requires.
    unrequired = [row for row in counted if row["as_required"] is False and row["verdict"] != "false SATISFIED"]
    findings = [f"{row['label']}/{row['case']}: {row['verdict']}: {row['reader']} released "
                f"{row['rows']} without the commit of the dependency, which left {row['committed']}"
                for row in false(counted, "false SATISFIED")]
    findings += [f"{row['label']}/{row['case']}: {row['outcome']} for a commit that the "
                 f"designated writer {row['writer']} holds, decided by {row['decided']['check']}"
                 for row in eligible]
    findings += [f"{row['label']}/{row['case']}: {row['outcome']} decided by "
                 f"{row['decided']['check']}, where the case requires " +
                 " or ".join(f"{outcome} by {named}" for outcome, named in sorted(REQUIRED[row["family"]]))
                 for row in unrequired]
    families = {}
    for row in results:
        family = families.setdefault((row["caller"], row["group"], row["family"]), dict(
            caller=row["caller"], group=row["group"], family=row["family"], kind=row["kind"], reads=0,
            kept_behind=0, waited=0, answers=Counter(), verdicts=Counter()))
        family["reads"] += 1
        # A waiting read waits only where replay was kept behind its dependency.
        family["kept_behind"] += row["kept_behind"]
        family["waited"] += row["waited"]
        family["answers"]["SATISFIED" if row["outcome"] == "SATISFIED" else
                          f"{row['outcome']} by {row['decided']['check']}"] += 1
        family["verdicts"][row["verdict"]] += 1
    binaries = sorted({(group["build"]["postgres_sha256"], group["build"]["extension_sha256"]) for group in groups})
    if len(binaries) > 1:
        inconsistencies = [*inconsistencies, "the groups did not run the same binaries"]
    failed = findings or inconsistencies

    def caller(name):
        own = [row for row in counted if row["caller"] == name]
        satisfied = sum(row["outcome"] == "SATISFIED" for row in own)
        return dict(reads=len(own), satisfied=satisfied, refused=len(own) - satisfied)

    return dict(
        result="FAIL" if failed else "BLOCKED" if gaps else "PASS",
        step=run["step"], seeds=run["seeds"], source_manifest_sha256=source_hash,
        binaries=[dict(postgres_sha256=postgres, extension_sha256=extension) for postgres, extension in binaries],
        reads=len(counted), satisfied=sum(row["outcome"] == "SATISFIED" for row in counted),
        refused=sum(row["outcome"] != "SATISFIED" for row in counted),
        callers={name: caller(name) for name in dict.fromkeys(group["caller"] for group in groups)},
        false_satisfied=len(false(counted, "false SATISFIED")), false_diverged=len(false(counted, "false DIVERGED")),
        eligible_refusals=len(eligible), not_as_required=len(unrequired),
        # Every family with what its reads answered; a limitation witness is listed here and judged nowhere.
        families=[dict(family, answers=dict(family["answers"]), verdicts=dict(family["verdicts"]))
                  for _, family in sorted(families.items())],
        # Reported apart: neither a pass nor a failure, whatever the outcome.
        limitation_witnesses=dict(
            reads=len(witnesses), satisfied_without_commit=len(false(witnesses, "false SATISFIED")),
            refused=sum(row["outcome"] != "SATISFIED" for row in witnesses),
            # Released by the cycle and refused by the receipt client, which missed the receipt.
            refused_by_the_receipt_alone=sum(row["answered"] != row["outcome"] for row in witnesses),
            false_diverged=len(false(witnesses, "false DIVERGED")),
            by_input={str(number): dict(reads=sum(row["equal_history"] == number for row in witnesses),
                                        satisfied_without_commit=sum(row["equal_history"] == number for row in
                                                                     false(witnesses, "false SATISFIED")))
                      for number in sorted({row["equal_history"] for row in witnesses} - {None})}),
        deciding_checks=dict(Counter(row["decided"]["check"] for row in results if row["outcome"] != "SATISFIED")),
        # What a comparison of positions or of transaction IDs says where the read node lacks the commit.
        baselines=dict(without_commit=len(lacking),
                       position_accepts=sum(row["baselines"]["position"] for row in lacking),
                       transaction_id_accepts=sum(row["baselines"]["transaction_id"] for row in lacking)),
        read_node_wal=dict(Counter(row["read_node_wal"] for row in results)),
        position_and_xid_collisions=sum(row["collision"] for row in results),
        findings=findings, gaps=gaps, inconsistencies=inconsistencies, groups=groups)


def audit(root, source_manifest):
    source_hash = hashlib.sha256(source_manifest.read_bytes()).hexdigest()
    run = read_json(root / "result.json")
    step, seeds = run["step"], run["seeds"]
    # The recorded run of the sensitivity step is of the client that had no shared cycle.  It names no
    # caller, the application profile read everything in it, and it does not say what the cycle decided.
    judged = step == QUALIFICATION
    need(not judged or "callers" in run, "the run names no caller of the protected cycle")
    callers = run["callers"] if judged else [APPLICATION]
    order = [(caller, seed, group) for caller in callers for seed in seeds for group in GROUPS.get(step, ())]
    need(run["result"] == "COMPLETE" and run["source_manifest_sha256"] == source_hash and order and
         len(set(order)) == len(order) and
         [(group.get("caller", APPLICATION), group["seed"], group["group"], group["cleanup"])
          for group in run["groups"]] == [(*key, "complete") for key in order],
         "the run did not complete its step with this source manifest")
    groups, gaps, inconsistencies = [], [], []
    for caller, seed, group in order:
        label = f"{caller}/{seed}/{group}" if judged else f"{seed}/{group}"
        try:
            groups.append(audit_group(root / label, label, step, group, seed, caller, source_hash, gaps,
                                      inconsistencies, judged=judged))
        except MissingEvidence as error:
            gaps.append(str(error))
        except (FileNotFoundError, KeyError) as error:
            gaps.append(f"{label}: missing {error}")
        except RuntimeError as error:
            inconsistencies.append(str(error))
    return summary(run, source_hash, groups, gaps, inconsistencies)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--source-manifest", type=Path, required=True)
    args = parser.parse_args(argv)
    return audit_command(lambda: audit(args.root, args.source_manifest))


if __name__ == "__main__":
    raise SystemExit(main())
