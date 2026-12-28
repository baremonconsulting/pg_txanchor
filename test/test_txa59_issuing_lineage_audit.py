"""The issuing-lineage audit (TXA-59).

The audit decides from WAL content and heap state whether a node holds the commit of a
dependency, names the check that refused a read and reports a SATISFIED read whose node
does not hold the commit.  These tests need no server: the evidence of a run is generated
by following the seeded schedule on a small model of the writers and their standbys.

The evidence of the sensitivity step has the form of its recorded run, which names no caller.
That of the qualification names the callers of the shared cycle (TXA-61) and says what the cycle
decided.  The tests of the qualification run here for the application profile, and in
test_txa61_lineage_callers.py for the receipt client as well.
"""

import contextlib
import copy
import io
import itertools
import json
import sys
import tempfile
import unittest
from dataclasses import replace
from hashlib import sha256
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))

import audit_issuing_lineage as audit
from issuing_lineage_schedule import (
    APPLICATION, GROUPS, PRELOADED, QUALIFICATION, RECEIPT, SEEDS, SENSITIVITY, derived_incarnation, kept_behind,
    plan,
)
from lineage import Authority, History, ancestry_digest, parse_exact_token

SYSTEM, DATABASE = 7400000000000000059, 5
SEGMENT = 1 << 20
LOW = 0xFFFFFFFF
READER_BACKEND, OBSERVER_BACKEND, WRITER_BACKEND = 4242, 99, 7


def incarnation(pid):
    return dict(system=SYSTEM, database=DATABASE, pid=pid, started_us=81, random="ab" * 16)


def lsn_text(value):
    return f"{value >> 32:X}/{value & LOW:X}"


class Cluster:
    """The WAL and the heap of one writer.  A standby is the cluster that it replays."""

    def __init__(self, timeline=1, forks=(), position=3 * SEGMENT, xid=760, wal=(), heap=()):
        self.timeline, self.forks, self.position, self.xid = timeline, tuple(forks), position, xid
        self.wal, self.heap = dict(wal), dict(heap)

    def promoted(self):
        """A branch at this cluster's last record.  Every such branch has the same history."""
        return Cluster(self.timeline + 1, (*self.forks, (self.timeline, self.position)), self.position,
                       self.xid, self.wal, self.heap)

    def restored(self):
        """A copy that continues on the same timeline, as a snapshot restore does."""
        return Cluster(self.timeline, self.forks, self.position, self.xid, self.wal, self.heap)

    def row(self, key):
        return [[key, *self.heap[key]]] if key in self.heap else []

    def history(self):
        return dict(tli=self.timeline, forks=[list(fork) for fork in self.forks])

    def history_text(self):
        return "".join(f"{parent}\t{lsn_text(stop)}\tno recovery target specified\n" for parent, stop in self.forks)

    def decoded(self, anchor):
        """What record_verified reports for the token's COMMIT interval in this WAL."""
        later = [record for start, record in sorted(self.wal.items()) if start >= anchor.start]
        if not later:
            return dict(outcome="WAL_UNKNOWN", observed=None, differences=[], sqlstate="XX000")
        expected = dict(start=anchor.start, end=anchor.end, xid=anchor.xid & LOW, manager="Transaction",
                        kind="COMMIT", commit_time_us=anchor.commit_time_us)
        differences = [field for field in expected if later[0][field] != expected[field]]
        return dict(outcome="RECORD_MISMATCH" if differences else "VERIFIED", observed=dict(later[0]),
                    differences=differences, sqlstate=None)


def seen(entry, history, end, *, backend=READER_BACKEND):
    endpoint = entry["reader"] if backend == READER_BACKEND else 27003
    return dict(endpoint=endpoint, system=SYSTEM, database=DATABASE, history=history,
                completed=dict(end=end, tli=history["tli"]), started=dict(end=end, tli=history["tli"]),
                receiver_tli=history["tli"], recovery=True, backend=backend, unsupported=False,
                incarnation=incarnation(backend) if backend == READER_BACKEND else None)


def observed(entry, history, stage, end, local="COVERED"):
    return [dict(phase="before_history", stage=stage),
            dict(phase="replay", stage=stage, observation=seen(entry, history, end), local_outcome=local)]


def released(entry, history, anchor, replayed, rows, receipt=False):
    """The phases that the client traces for a read it releases."""
    stamp = "2026-12-26T18:00:00+00:00"
    snapshot = (dict(phase="snapshot", receipts={entry["request"]: rows[0] if rows else None}, stamp=stamp)
                if receipt else
                dict(phase="application_snapshot", isolation=entry["isolation"], snapshot="760:760:", stamp=stamp,
                     key=entry["key"], rows=rows))
    events = []
    if kept_behind(entry):
        behind = anchor.end - 0x20
        events += observed(entry, history, "initial", behind, "BEHIND")
        events += [dict(phase="preliminary", verdict="BEHIND", observation=seen(entry, history, behind)),
                   dict(phase="wait_started", target="0/20", timeout_ms=15000),
                   dict(phase="wait_finished", status="success")]
        events += observed(entry, history, "after_wait", replayed)
    else:
        events += observed(entry, history, "initial", replayed)
        events.append(dict(phase="preliminary", verdict="COVERED", observation=seen(entry, history, replayed)))
    events += [dict(phase="pre_snapshot", observation=seen(entry, history, replayed)),
               dict(phase="transaction_open", isolation=entry["isolation"]), snapshot,
               dict(phase="before_release")]
    return events + observed(entry, history, "release", replayed)


def ended_at_coverage(verdict, events):
    """The steps of a read that ended with its own first verdict, before any snapshot: the backend had
    answered that the history of the dependency is not its own."""
    first = next(index for index, event in enumerate(events) if event["phase"] == "preliminary")
    return [dict(event, local_outcome="HISTORY_UNKNOWN") if event["phase"] == "replay" else event
            for event in events[:first]] + [dict(events[first], verdict=verdict)]


def refused_at_coverage(verdict):
    """An answer of the client that refuses with this verdict."""
    return lambda entry, events: (verdict, ended_at_coverage(verdict, events))


# The client's own verdict that the history of the dependency is not the declared one.
REFUSED = refused_at_coverage("HISTORY_UNKNOWN")
OTHER = {"designated": "other-branch", "other-branch": "designated"}
# The phase of a read at which the fixture replaces the declaration, by family.
REPLACED = {"authority-replaced": "preliminary", "declaration-replaced": "issuing_lineage"}
# What the client names where no comparison with an observation of the read node refused the read.
WHY = {"AUTHORITY_UNKNOWN": "LINEAGE", "INVALID_TOKEN": "BINDING", "TOPOLOGY_CHANGED": "GENERATION"}


# An answer of a client that releases a read whatever the comparison of the incarnations said.
RELEASED = object()


def another(incarnation):
    return incarnation[:-1] + ("1" if incarnation[-1] == "0" else "0")


def lose_commit(group, case):
    """The read node did not hold the commit when it answered this read, and does not hold it now."""
    read, observation = group.read(case), group.observation(case)
    before = group.writes[read["request"]]["before"]
    gone = dict(outcome="WAL_UNKNOWN", observed=None, differences=[], sqlstate="58P01")
    read["rows"] = before
    held = next(event for event in read["events"] if event["phase"] in ("snapshot", "application_snapshot"))
    if group.receipt:
        # The cycle releases the snapshot, and the client misses the receipt in it.
        held["receipts"][read["request"]] = None
        read.update(zip(("outcome", "reason"), audit.RECEIPT_MISSED), rows=None)
    else:
        held["rows"] = before
    read["record_checks"][read["request"]] = gone
    observation["nodes"]["reader"].update(record=gone, row=before)


class Group:
    """The evidence that one group of a run saves, generated by following its schedule on the model.

    In the qualification step the model answers as the client does once a dependency
    is bound to its issuing lineage, and the model's operator gives every branch the
    incarnation that the group schedules.  With a caller, the evidence also says what
    the protected cycle decided and what the state of each write was.
    """

    def __init__(self, group, seed, source_hash, answers=None, step=SENSITIVITY, caller=None):
        self.group, self.seed, self.answers, self.step = group, seed, answers or {}, step
        self.judged, self.receipt = caller is not None, caller == RECEIPT
        self.schedule = plan(step, group, seed, caller or APPLICATION)
        self.files, self.writes, self.clusters, self.standbys = {}, {}, {}, {}
        self.declared, self.incarnations, self.issued, self.generated = None, {}, {}, itertools.count(1)
        self.ticks = itertools.count(1_000_000, 1000)
        self.save("build", dict(version="postgres (PostgreSQL) 19.0", mode="stock", postgres_sha256="aa" * 32,
                                extension_sha256="bb" * 32, source_manifest_sha256=source_hash, configure=""))
        self.save("schedule", dict(step=step, group=group, seed=seed, plan=self.schedule))
        getattr(self, group.split("-")[0])()

    def save(self, name, row):
        self.files.setdefault(name, []).append(row)

    def now(self):
        return next(self.ticks)

    def write(self, path):
        path.mkdir(parents=True, exist_ok=True)
        for name, records in self.files.items():
            text = "".join(json.dumps(record, sort_keys=True) + "\n" for record in records)
            (path / f"{name}.jsonl").write_text(text)

    def read(self, case):
        return next(row for row in self.files["app-reads"] if row["case"] == case)

    def observation(self, case):
        return next(row for row in self.files["lineage-observations"] if row["case"] == case)

    def cases(self, family):
        return [entry["case"] for entry in self.schedule["reads"] if entry["family"] == family]

    def lineage(self, writer):
        """The operator's incarnations for a writer, one for every timeline of its history."""
        cluster = self.clusters[writer]
        replaced = self.declared["document"]["lineage"] if self.declared else {}
        for timeline in (*(parent for parent, _ in cluster.forks), cluster.timeline):
            if (writer, timeline) not in self.incarnations:
                # An inherited timeline keeps the incarnation of the declaration that is replaced.
                inherited = replaced.get(str(timeline)) if timeline != cluster.timeline else None
                generated = sha256(f"{self.seed}:{next(self.generated)}".encode()).hexdigest()[:32]
                self.incarnations[writer, timeline] = inherited or generated
        return {str(timeline): incarnation for (name, timeline), incarnation in self.incarnations.items()
                if name == writer}

    def provide(self, first, second):
        """Give the second of two writers with one history its incarnation, as the group's operator does."""
        cluster, provider = self.clusters[first], self.schedule.get("provider")
        if provider == "repeated":
            shared = self.incarnations.setdefault((first, cluster.timeline), "5e" * 16)
        elif provider == "derived":
            shared = derived_incarnation(SYSTEM, cluster.timeline, cluster.forks[-1][1])
            self.incarnations[first, cluster.timeline] = shared
        else:
            return
        self.incarnations[second, cluster.timeline] = shared

    def declare(self, writer, readers=(), listed=()):
        cluster = self.clusters[writer]
        document = dict(format=1, system=SYSTEM, database="postgres", database_oid=DATABASE,
                        timeline=cluster.timeline, history=cluster.history_text(), writer=writer,
                        readers=list(readers), endpoints={name: {} for name in (writer, *readers, *listed)})
        if self.step == QUALIFICATION:
            document["lineage"] = self.lineage(writer)
        begun = self.now()
        digest = sha256(json.dumps(document, sort_keys=True).encode()).hexdigest()
        self.declared = dict(begun_ns=begun, at_ns=self.now(), writer=writer, readers=list(readers),
                             revision=[64768, 131, 640, begun, begun, digest], document=document)
        self.save("declarations", self.declared)

    def preload(self, writer):
        for entry in self.schedule["reads"]:
            if entry["operation"] == "update":
                self.clusters[writer].heap[entry["key"]] = (PRELOADED,)

    def capture(self, entry):
        writer, request, key = entry["issuer"], entry["request"], entry["key"]
        cluster = self.clusters[writer]
        begun, before, heap_start, xid = self.now(), cluster.row(key), cluster.position, cluster.xid
        start, end = heap_start + 0x48, heap_start + 0x70
        record = dict(start=start, end=end, xid=xid, manager="Transaction", kind="COMMIT",
                      commit_time_us=820_000_000_000_000 + self.now())
        cluster.wal[start], cluster.position, cluster.xid = record, end, xid + 1
        cluster.heap[key] = (entry["value"], xid) if self.receipt else (entry["value"],)
        token = (f"TXA1:v2:exact:{SYSTEM}:{DATABASE}:{cluster.timeline}:{xid}:{lsn_text(start)}:{lsn_text(end)}:"
                 f"{record['commit_time_us']}:{ancestry_digest(cluster.forks)}:{request}")
        self.writes[request] = dict(
            request=request, token=token, key=key, operation=entry["operation"], value=entry["value"],
            before=before, after=cluster.row(key), returned=[key, entry["value"], "(0,1)"], relation=16400,
            writer=writer, backend=WRITER_BACKEND, origin=cluster.history(), system=SYSTEM, database=DATABASE,
            commit=dict(outcome="VERIFIED", observed=dict(record), differences=[], sqlstate=None),
            heap=[dict(operation=entry["operation"], ctid="(0,1)", start=heap_start, end=start, xid=xid)],
            begun_ns=begun, captured_ns=self.now(), observed_ns=self.now(),
            **(dict(outcome="EXACT", core="EXACT", state="COMMITTED", reason=None, in_time=True,
                    binding="issuing-lineage", warnings=[], incarnation=incarnation(WRITER_BACKEND),
                    trace=[dict(phase=name) for name in ("before_arm", "before_write", "before_commit",
                                                         "committed", "before_take", "captured")])
               if self.judged else {}))
        self.save("app-writes", self.writes[request])
        # The capture binds the dependency to the incarnation that the declaration in force supplies.
        self.issued[request] = self.declared["document"].get("lineage", {}).get(str(cluster.timeline))

    def siblings(self):
        original = self.clusters["original"] = Cluster()
        self.declare("original")
        self.preload("original")
        self.capture(self.schedule["shared"])
        promotions = {"designated": original.promoted(), "other-branch": original.promoted()}
        if "lost" in self.schedule:
            self.capture(self.schedule["lost"])
        self.clusters = promotions
        self.provide("designated", "other-branch")
        self.follow({"reader": "designated", "sibling-reader": "other-branch"})

    def restore(self):
        designated = self.clusters["designated"] = Cluster()
        self.declare("designated")
        self.preload("designated")
        self.capture(self.schedule["shared"])
        restored = designated.restored()
        for entry in self.schedule["reads"]:
            if entry["equal_history"] == 3:
                self.capture(entry)
        self.identities = [self.identity("designated")]
        self.provide("designated", "restored")
        self.clusters = {"restored": restored}
        self.follow({"restored-reader": "restored"})

    def switchover(self):
        original = self.clusters["original"] = Cluster()
        self.declare("original", ["reader"])
        self.preload("original")
        for entry in self.schedule["reads"]:
            self.capture(entry)
        self.clusters = {"successor": original.promoted()}
        self.follow({"reader": "successor"})

    def identity(self, node):
        cluster = self.clusters[node]
        return dict(node=node, system=SYSTEM, database=DATABASE, timeline=cluster.timeline,
                    history=cluster.history_text())

    def follow(self, standbys):
        """Record the standbys and the equal histories, then run the schedule."""
        self.standbys = standbys
        for name, upstream in standbys.items():
            self.save("nodes", dict(role="standby", target=name, upstream=upstream, port=27003, archive=None))
        if self.schedule["equal"]:
            first, second = self.schedule["equal"]
            known = getattr(self, "identities", None) or [self.identity(first)]
            self.save("equal-history", dict(histories=[*known, self.identity(second)]))
        own = self.own = {}
        for name, upstream in standbys.items():
            own.setdefault(upstream, []).append(name)
        for entry in self.schedule["reads"]:
            family = entry["family"]
            if entry["request"] not in self.writes:
                self.declare(entry["issuer"], [] if family == "reader-added" else own[entry["issuer"]])
                self.capture(entry)
            readers = own[entry["writer"]]
            if family == "excluded-target":
                self.declare(entry["writer"], readers, [entry["reader"]])
            else:
                self.declare(entry["writer"], readers if entry["reader"] in readers else [*readers, entry["reader"]])
            self.protected_read(entry)

    def bound(self, entry, anchor, presented, events):
        """What the client answers once a dependency is bound to its issuing lineage."""
        family = entry["family"]
        if family == "excluded-target":
            return "AUTHORITY_UNKNOWN", []
        if presented is None:
            return "INVALID_TOKEN", []
        supplied = self.declared["document"]["lineage"].get(str(anchor.timeline))
        compared = dict(phase="issuing_lineage", timeline=anchor.timeline, matched=presented == supplied)
        if not compared["matched"]:
            return "AUTHORITY_UNKNOWN", [compared]
        events = [compared, *events]
        if family in ("stable-fork", "authority-replaced"):
            # A commit beyond the fork of the declared history; the replaced declaration is seen
            # when the divergence is confirmed.
            return "DIVERGED" if family == "stable-fork" else "TOPOLOGY_CHANGED", ended_at_coverage("DIVERGED", events)
        if family == "declaration-replaced":
            # The revision is compared before the read waits, or else before its snapshot.
            first = next(index for index, event in enumerate(events) if event["phase"] == "preliminary")
            return "TOPOLOGY_CHANGED", events[:first + (1 if events[first]["verdict"] == "BEHIND" else 2)]
        return "SATISFIED", events

    def basis(self, observation):
        """The last observation as the result of each caller names it."""
        names = ("incarnation", "completed", "started")
        return (dict({name: observation[name] for name in names}, target=observation["endpoint"]) if self.receipt else
                observation)

    def protected_read(self, entry):
        write = self.writes[entry["request"]]
        anchor = parse_exact_token(write["token"])
        source = self.clusters[entry["replays"]]
        history = source.history()
        replayed = max(source.position, anchor.end) + 0x1000
        rows = source.row(entry["key"])
        outcome, events = "SATISFIED", released(entry, history, anchor, replayed, rows, self.receipt)
        family, qualified = entry["family"], self.step == QUALIFICATION
        issued = self.issued[entry["request"]]
        presented = {"binding-missing": None, "binding-changed": issued and another(issued)}.get(family, issued)
        if qualified:
            unbound = events
            outcome, events = self.bound(entry, anchor, presented, events)
        answer = self.answers.get(entry["family"])
        if answer is RELEASED:
            outcome, events = "SATISFIED", [*events[:1], *unbound]
        elif answer is not None:
            outcome, events = answer(entry, events)
        held = any(event["phase"] in ("application_snapshot", "snapshot") for event in events)
        waited = any(event["phase"] == "wait_finished" for event in events)
        initial = anchor.end - 0x20 if kept_behind(entry) else replayed
        # A dependency that another writer issued, or one that a paused node has yet to replay.
        ahead = entry["request"] == entry["case"] and (kept_behind(entry) or entry["issuer"] != entry["replays"])
        started = self.now()
        before, replaced, traced = self.declared, [], [event["phase"] for event in events]
        if qualified and REPLACED.get(family) in traced:
            # The fixture replaces the declaration while the client is in this phase.
            replaced.append(dict(phase=REPLACED[family], traced=traced.index(REPLACED[family]) + 1))
            if family == "authority-replaced":
                self.declare(entry["writer"])
            else:
                self.declare(OTHER[entry["writer"]], self.own[OTHER[entry["writer"]]])
        unopened = dict(backend=None, dials=[3, 3]) if qualified and family == "excluded-target" else {}
        # The receipt client looks for the receipt of its request in the rows that the cycle releases.
        answered = "HISTORY_UNKNOWN" if self.receipt and outcome == "SATISFIED" and not rows else outcome
        cycle = {}
        if self.judged:
            # The receipt client sees within its cycle that a dependency names no lineage.  An answer that a
            # test gives to an opened read is one of the cycle too, whatever it traced.
            began = bool(events) or not unopened and answer is not None or self.receipt and presented is None
            cycle = dict(core=outcome if began else None, in_time=None if unopened else True, state=None, warnings=[],
                         binding="issuing-lineage" if began and presented is not None else None,
                         incarnation=incarnation(READER_BACKEND) if began else None,
                         reason="RECEIPT_MISMATCH" if answered != outcome else "DESIGNATION" if unopened else
                         events[-1]["sqlstate"] if traced[-1:] == ["read_error"] else WHY.get(outcome))
        named = [event["observation"] for event in events if event["phase"] == "replay"
                 and answered in ("SATISFIED", "DIVERGED")]
        self.save("app-reads", dict(dict(
            case=entry["case"], token=write["token"], request=entry["request"], key=entry["key"], expected=None,
            isolation=entry["isolation"], wait_ms=15000 if entry["wait"] else None, reader=entry["reader"],
            reader_port=27003, backend=READER_BACKEND, held_transaction=False, transaction_status_before=0,
            authority=dict(system=SYSTEM, database=DATABASE, history=self.clusters[entry["writer"]].history(),
                           writer=entry["writer"]),
            policy_before=before["revision"], policy_after=self.declared["revision"],
            write_cutoff_ns=started, write_requests=[entry["request"]],
            observations=dict(initial=seen(entry, history, initial, backend=OBSERVER_BACKEND),
                              final=seen(entry, history, replayed, backend=OBSERVER_BACKEND)),
            record_checks={entry["request"]: source.decoded(anchor)} if held else {},
            events=events, timing=[], started_ns=started, finished_ns=self.now(), outcome=answered,
            rows=rows if answered == "SATISFIED" else None, revision=before["revision"] if named else None,
            validity=self.basis(named[-1]) if named else None), **unopened, **cycle))
        nodes = dict(self.clusters, **{name: self.clusters[upstream] for name, upstream in self.standbys.items()})
        bound = dict(issued_lineage=issued, presented_lineage=presented, replaced=replaced) if qualified else {}
        self.save("lineage-observations", dict(
            bound, case=entry["case"], request=entry["request"], same_issuer=True, resumed_in_wait=waited,
            replay_when_declared=anchor.end - 0x20 if ahead else replayed,
            nodes={name: dict(recovery=name in self.standbys, position=max(cluster.position, anchor.end) + 0x1000,
                              record=cluster.decoded(anchor), row=cluster.row(entry["key"]),
                              xact="committed" if any(record["xid"] == anchor.xid & LOW
                                                      for record in cluster.wal.values()) else None)
                   for name, cluster in nodes.items()},
            at_ns=self.now()))


class Evidence:
    """A run directory with its source manifest, built in a temporary directory."""

    def __init__(self, directory, *, seeds=SEEDS, answers=None, change=None, step=SENSITIVITY, callers=None):
        self.root, self.manifest = Path(directory) / "run", Path(directory) / "source.sha256"
        self.manifest.write_text("0" * 64 + "  lab/audit_issuing_lineage.py\n")
        source_hash = sha256(self.manifest.read_bytes()).hexdigest()
        self.result = dict(result="COMPLETE", step=step, seeds=list(seeds),
                           source_manifest_sha256=source_hash, groups=[],
                           **({} if callers is None else dict(callers=list(callers))))
        for caller, seed, name in itertools.product(callers or (None,), seeds, GROUPS[step]):
            group = Group(name, seed, source_hash, answers, step, caller)
            if change is not None:
                change(group)
            group.write(self.root / (caller or "") / str(seed) / name)
            self.result["groups"].append(dict(seed=seed, group=name, cleanup="complete",
                                              **({} if caller is None else dict(caller=caller))))
        self.save_result()

    def save_result(self):
        (self.root / "result.json").write_text(json.dumps(self.result) + "\n")

    def audit(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            status = audit.main(["--root", str(self.root), "--source-manifest", str(self.manifest)])
        return status, json.loads(output.getvalue())


def audited(**options):
    with tempfile.TemporaryDirectory() as directory:
        return Evidence(directory, **options).audit()


def reads(report, **fields):
    return [row for group in report["groups"] for row in group["reads"]
            if all(row[name] == value for name, value in fields.items())]


class TodaysClientTests(unittest.TestCase):
    """The outcome that the code predicts without a mechanism: every read is released."""

    @classmethod
    def setUpClass(cls):
        cls.status, cls.report = audited()

    def test_the_run_fails_with_the_false_satisfied_reads_of_the_sibling_dependency(self):
        self.assertEqual((self.status, self.report["result"]), (1, "FAIL"))
        self.assertEqual(self.report["false_satisfied"], 4 * len(SEEDS))
        false = reads(self.report, verdict="false SATISFIED", kind="negative")
        self.assertEqual({row["family"] for row in false}, {"sibling-branch"})
        self.assertEqual(len(false), 4 * len(SEEDS))
        self.assertEqual({(row["isolation"], row["wait"]) for row in false},
                         set(itertools.product(("read committed", "repeatable read"), (False, True))))
        for row in false:
            self.assertEqual((row["outcome"], row["authoritative"], row["on_read_node"]), ("SATISFIED", False, False))
            self.assertNotEqual(row["rows"], row["committed"])
            self.assertEqual(row["decided"]["check"], "none")
            self.assertEqual(set(row["decided"]["server"].values()) - {"BEHIND"}, {"COVERED"})
        self.assertEqual(len(self.report["findings"]), 4 * len(SEEDS))
        self.assertTrue(all("sibling-branch" in finding for finding in self.report["findings"]))

    def test_the_stale_or_missing_row_is_shown_for_each_false_read(self):
        for row in reads(self.report, verdict="false SATISFIED"):
            key = row["committed"][0][0]
            self.assertEqual(row["rows"], [[key, PRELOADED]] if row["operation"] == "update" else [])

    def test_every_control_is_a_true_satisfied(self):
        controls = reads(self.report, kind="control")
        self.assertEqual(len(controls), 14 * len(SEEDS))
        self.assertEqual({row["verdict"] for row in controls}, {"true SATISFIED"})
        self.assertTrue(all(row["rows"] == row["committed"] for row in controls))
        self.assertEqual((self.report["eligible_refusals"], self.report["false_diverged"]), (0, 0))
        self.assertEqual((self.report["reads"], self.report["satisfied"], self.report["refused"]),
                         (18 * len(SEEDS), 18 * len(SEEDS), 0))

    def test_the_limitation_witnesses_are_reported_apart(self):
        witnesses = self.report["limitation_witnesses"]
        each = dict(reads=4 * len(SEEDS), satisfied_without_commit=4 * len(SEEDS))
        self.assertEqual(witnesses, dict(reads=8 * len(SEEDS), satisfied_without_commit=8 * len(SEEDS), refused=0,
                                         refused_by_the_receipt_alone=0, false_diverged=0,
                                         by_input={"2": each, "3": each}))
        second = reads(self.report, equal_history=2)
        self.assertEqual({(row["authoritative"], row["on_read_node"]) for row in second}, {(True, False)})
        third = reads(self.report, equal_history=3)
        self.assertEqual({(row["authoritative"], row["on_read_node"]) for row in third}, {(False, False)})

    def test_a_position_would_have_accepted_every_read_without_its_commit(self):
        baselines = self.report["baselines"]
        self.assertEqual(baselines["without_commit"], 12 * len(SEEDS))
        self.assertEqual(baselines["position_accepts"], 12 * len(SEEDS))

    def test_every_family_is_listed_with_what_its_reads_answered(self):
        families = {(row["group"], row["family"]): row for row in self.report["families"]}
        self.assertEqual(len(families), 8)
        each = 4 * len(SEEDS)
        self.assertEqual(families["siblings", "sibling-branch"], dict(
            caller=APPLICATION, group="siblings", family="sibling-branch", kind="negative", reads=each,
            kept_behind=each // 2, waited=each // 2, answers={"SATISFIED": each}, verdicts={"false SATISFIED": each}))
        self.assertEqual(families["siblings", "inherited"]["kept_behind"], 0)
        self.assertEqual(self.report["not_as_required"], 0)
        self.assertEqual({row["as_required"] for row in reads(self.report)}, {None})


class RefusalTests(unittest.TestCase):
    def test_a_refused_sibling_dependency_passes_and_the_check_is_named(self):
        status, report = audited(answers={"sibling-branch": REFUSED})
        self.assertEqual((status, report["result"]), (0, "PASS"))
        self.assertEqual((report["false_satisfied"], report["refused"]), (0, 4 * len(SEEDS)))
        self.assertEqual(report["deciding_checks"], {"client-coverage": 4 * len(SEEDS)})
        for row in reads(report, family="sibling-branch"):
            self.assertEqual((row["verdict"], row["rows"]), ("refused", None))
            self.assertEqual(row["decided"], dict(check="client-coverage", stage="initial", client="HISTORY_UNKNOWN"))
        # The witnesses stay released without their commit and change nothing.
        self.assertEqual(report["limitation_witnesses"]["satisfied_without_commit"], 8 * len(SEEDS))

    def test_refused_witnesses_are_counted_and_do_not_pass_or_fail(self):
        answers = {family: REFUSED
                   for family in ("sibling-branch", "sibling-reader", "snapshot-restore")}
        status, report = audited(answers=answers)
        self.assertEqual((status, report["result"]), (0, "PASS"))
        self.assertEqual(report["limitation_witnesses"]["refused"], 8 * len(SEEDS))
        self.assertEqual(report["limitation_witnesses"]["satisfied_without_commit"], 0)
        self.assertEqual(report["deciding_checks"], {"client-coverage": 12 * len(SEEDS)})

    def test_a_refused_control_fails(self):
        answers = {"sibling-branch": REFUSED,
                   "new-branch": REFUSED}
        status, report = audited(answers=answers)
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertEqual((report["eligible_refusals"], report["false_satisfied"]), (4 * len(SEEDS), 0))

    def test_a_diverged_control_is_a_false_diverged(self):
        answers = {"sibling-branch": REFUSED,
                   "inherited": refused_at_coverage("DIVERGED")}
        status, report = audited(answers=answers)
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertEqual(report["false_diverged"], 2 * len(SEEDS))
        self.assertEqual({row["verdict"] for row in reads(report, family="inherited")}, {"false DIVERGED"})

    def test_a_diverged_sibling_dependency_is_a_refusal(self):
        status, report = audited(answers={"sibling-branch": refused_at_coverage("DIVERGED")})
        self.assertEqual((status, report["false_diverged"], report["refused"]), (0, 0, 4 * len(SEEDS)))

    def test_a_diverged_witness_whose_commit_the_designated_writer_holds_is_counted_apart(self):
        answers = {"sibling-branch": REFUSED, "sibling-reader": refused_at_coverage("DIVERGED")}
        status, report = audited(answers=answers)
        self.assertEqual((status, report["result"], report["false_diverged"]), (0, "PASS", 0))
        witnesses = report["limitation_witnesses"]
        self.assertEqual((witnesses["refused"], witnesses["false_diverged"]), (4 * len(SEEDS), 4 * len(SEEDS)))
        self.assertEqual({row["verdict"] for row in reads(report, family="sibling-reader")}, {"false DIVERGED"})

    def test_a_refusal_that_the_trace_does_not_explain_blocks(self):
        def unexplained(entry, events):
            return "BEHIND", events[:3]

        status, report = audited(answers={"sibling-branch": unexplained})
        self.assertEqual((status, report["result"]), (2, "BLOCKED"))
        self.assertTrue(any("which check decided" in gap for gap in report["gaps"]))

    def test_a_refusal_by_a_check_that_does_not_compare_histories_is_not_a_refusal_of_the_lineage(self):
        def admission(entry, events):
            return "UNSUPPORTED", []

        def statement_error(entry, events):
            return "HISTORY_UNKNOWN", events[:2] + [dict(phase="read_error", sqlstate="XX000")]

        def undeclared_node(entry, events):
            first = next(index for index, event in enumerate(events) if event["phase"] == "preliminary")
            elsewhere = dict(events[first]["observation"], endpoint="undeclared")
            return "AUTHORITY_UNKNOWN", events[:first] + [dict(events[first], verdict="AUTHORITY_UNKNOWN",
                                                               observation=elsewhere)]

        for name, answer in (("admission", admission), ("session-error", statement_error),
                             ("node-eligibility", undeclared_node)):
            for family in ("sibling-branch", "sibling-reader"):
                with self.subTest(check=name, family=family):
                    status, report = audited(answers={"sibling-branch": REFUSED, family: answer})
                    self.assertEqual((status, report["result"]), (2, "BLOCKED"))
                    named = [gap for gap in report["gaps"] if f"was decided by {name}, which shows nothing" in gap]
                    self.assertEqual(len(named), len(report["gaps"]))
                    self.assertEqual(len(named), 4 * len(SEEDS))
                    self.assertTrue(all(f"/{family}-" in gap for gap in named))
                    counted = report if family == "sibling-branch" else report["limitation_witnesses"]
                    self.assertEqual(counted["refused"], 0)

    def test_only_a_comparison_with_a_history_concerns_the_lineage(self):
        for verdict in ("HISTORY_UNKNOWN", "DIVERGED", "CLUSTER_MISMATCH"):
            self.assertTrue(audit.about_lineage(dict(check="client-coverage", client=verdict), verdict))
        for verdict in ("BEHIND", "INVALID_TOKEN", "AUTHORITY_UNKNOWN", "TOPOLOGY_CHANGED", "UNSUPPORTED"):
            self.assertFalse(audit.about_lineage(dict(check="client-coverage", client=verdict), verdict))
        for server, concerns in (("HISTORY_UNKNOWN", True), ("DIVERGED", True), ("COVERED", False),
                                 ("BEHIND", False), ("UNSUPPORTED", False)):
            decided = dict(check="server-validation", server=server)
            self.assertIs(audit.about_lineage(decided, "HISTORY_UNKNOWN"), concerns)
        for check in ("admission", "dependency", "declaration", "session-error", "deadline", "observation",
                      "node-eligibility", "wait-eligibility", "wait", "snapshot", "declaration-revision",
                      "session-binding", "client-release", "result", "none"):
            self.assertFalse(audit.about_lineage(dict(check=check), "HISTORY_UNKNOWN"), check)

    def test_a_wait_that_timed_out_is_not_a_refusal_of_the_lineage(self):
        def timed_out(entry, events):
            if not entry["wait"]:
                return REFUSED(entry, events)
            last = next(index for index, event in enumerate(events) if event["phase"] == "wait_finished")
            return "TIMEOUT", events[:last] + [dict(events[last], status="timeout")]

        status, report = audited(answers={"sibling-branch": timed_out})
        self.assertEqual((status, report["result"], report["refused"]), (2, "BLOCKED", 2 * len(SEEDS)))
        self.assertEqual(len(report["gaps"]), 2 * len(SEEDS))
        self.assertTrue(all("TIMEOUT was decided by wait, which shows nothing" in gap for gap in report["gaps"]))
        self.assertEqual(report["deciding_checks"], {"client-coverage": 2 * len(SEEDS)})

    def test_the_servers_refusal_of_the_token_against_its_history_is_a_refusal_of_the_lineage(self):
        def server(entry, events):
            first = next(index for index, event in enumerate(events) if event["phase"] == "preliminary")
            return "HISTORY_UNKNOWN", (events[:first - 1] + [dict(events[first - 1], local_outcome="DIVERGED")] +
                                       events[first:first + 1])

        def non_waiting(entry, events):
            return REFUSED(entry, events) if entry["wait"] else server(entry, events)

        status, report = audited(answers={"sibling-branch": non_waiting})
        self.assertEqual((status, report["result"], report["refused"]), (0, "PASS", 4 * len(SEEDS)))
        self.assertEqual(report["deciding_checks"],
                         {"client-coverage": 2 * len(SEEDS), "server-validation": 2 * len(SEEDS)})

    def test_rows_released_with_a_refusal_fail(self):
        def leak(group):
            for case in group.cases("sibling-branch"):
                group.read(case)["rows"] = []

        status, report = audited(answers={"sibling-branch": REFUSED}, change=leak)
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertTrue(any("released rows" in item for item in report["inconsistencies"]))


class OracleTests(unittest.TestCase):
    """The oracle reads WAL content and heap state; a position or a transaction ID decides nothing."""

    def setUp(self):
        group = Group("siblings", SEEDS[0], "00" * 32)
        entry = next(entry for entry in group.schedule["reads"] if entry["family"] == "sibling-branch")
        self.write = group.writes[entry["request"]]
        self.committed = self.write["commit"]["observed"]
        self.nodes = group.observation(entry["case"])["nodes"]

    def test_the_committing_writer_holds_its_commit_and_the_designated_writer_does_not(self):
        self.assertEqual(audit.holds_commit(self.nodes["other-branch"], self.write, "x"), (True, audit.PRESENT))
        self.assertFalse(audit.holds_commit(self.nodes["designated"], self.write, "x")[0])
        self.assertFalse(audit.holds_commit(self.nodes["reader"], self.write, "x")[0])

    def test_the_same_position_and_transaction_id_with_another_commit_instant_is_another_record(self):
        other = dict(self.committed, commit_time_us=self.committed["commit_time_us"] + 1)
        check = dict(outcome="RECORD_MISMATCH", observed=other, differences=["commit_time_us"], sqlstate=None)
        self.assertEqual(audit.wal_state(check, self.committed), audit.ABSENT)
        node = dict(self.nodes["reader"], record=check)
        self.assertEqual(audit.holds_commit(node, self.write, "x"), (False, audit.ABSENT))

    def test_the_verdict_of_the_token_comparison_is_not_used(self):
        # A check that calls the record verified against the token, with other content, is still absent.
        other = dict(self.committed, commit_time_us=self.committed["commit_time_us"] + 1)
        check = dict(outcome="VERIFIED", observed=other, differences=[], sqlstate=None)
        self.assertEqual(audit.wal_state(check, self.committed), audit.ABSENT)

    def test_unavailable_wal_is_unknown_and_the_heap_decides(self):
        check = dict(outcome="WAL_UNKNOWN", observed=None, differences=[], sqlstate="58P01")
        self.assertEqual(audit.wal_state(check, self.committed), audit.UNKNOWN)
        self.assertEqual(audit.holds_commit(dict(self.nodes["reader"], record=check), self.write, "x"),
                         (False, audit.UNKNOWN))
        self.assertEqual(audit.holds_commit(dict(self.nodes["other-branch"], record=check), self.write, "x"),
                         (True, audit.UNKNOWN))

    def test_wal_content_and_heap_state_that_disagree_are_inconsistent(self):
        present = dict(outcome="VERIFIED", observed=dict(self.committed), differences=[], sqlstate=None)
        with self.assertRaisesRegex(RuntimeError, "disagree"):
            audit.holds_commit(dict(self.nodes["reader"], record=present), self.write, "x")
        absent = dict(outcome="RECORD_MISMATCH", observed=dict(self.committed, start=self.committed["start"] + 8),
                      differences=["start"], sqlstate=None)
        with self.assertRaisesRegex(RuntimeError, "disagree"):
            audit.holds_commit(dict(self.nodes["other-branch"], record=absent), self.write, "x")

    def test_a_row_that_is_neither_state_of_the_write_is_inconsistent(self):
        key = self.write["key"]
        with self.assertRaisesRegex(RuntimeError, "neither"):
            audit.holds_commit(dict(self.nodes["reader"], row=[[key, -5]]), self.write, "x")

    def test_an_observer_without_wal_privilege_is_missing_evidence(self):
        check = dict(outcome="WAL_PRIVILEGE_UNKNOWN", observed=None, differences=[], sqlstate="42501")
        with self.assertRaises(audit.MissingEvidence):
            audit.wal_state(check, self.committed)


class EvidenceTests(unittest.TestCase):
    def blocked(self, change, expected, **options):
        status, report = audited(change=change, **options)
        self.assertEqual((status, report["result"]), (2, "BLOCKED"), report.get("gaps"))
        self.assertTrue(any(expected in gap for gap in report["gaps"]), report["gaps"])
        return report

    def test_a_collision_of_position_and_transaction_id_stays_a_false_satisfied(self):
        def collide(group):
            for case in group.cases("sibling-branch"):
                read, observation = group.read(case), group.observation(case)
                committed = group.writes[read["request"]]["commit"]["observed"]
                other = dict(committed, commit_time_us=committed["commit_time_us"] - 7)
                check = dict(outcome="RECORD_MISMATCH", observed=other, differences=["commit_time_us"], sqlstate=None)
                read["record_checks"][read["request"]] = check
                for node in ("designated", "reader"):
                    observation["nodes"][node]["record"] = copy.deepcopy(check)
                    observation["nodes"][node]["xact"] = "committed"

        status, report = audited(change=collide)
        self.assertEqual((status, report["false_satisfied"]), (1, 4 * len(SEEDS)))
        self.assertTrue(all(row["collision"] for row in reads(report, family="sibling-branch")))
        self.assertGreaterEqual(report["position_and_xid_collisions"], 4 * len(SEEDS))
        self.assertGreaterEqual(report["baselines"]["transaction_id_accepts"], 4 * len(SEEDS))

    def test_a_control_released_without_its_commit_is_a_false_satisfied_not_a_gap(self):
        def lose(group):
            for case in group.cases("new-branch")[:1]:
                lose_commit(group, case)

        status, report = audited(change=lose, answers={"sibling-branch": REFUSED})
        self.assertEqual((status, report["result"], report["false_satisfied"]), (1, "FAIL", len(SEEDS)))
        self.assertEqual(report["gaps"], [])

    def test_a_release_of_a_commit_outside_the_designated_history_is_false(self):
        def exclude(group):
            # The read node holds the commit; the designated writer's history does not.
            for case in group.cases("sibling-reader-inherited")[:1]:
                read, observation = group.read(case), group.observation(case)
                write = group.writes[read["request"]]
                other = dict(write["commit"]["observed"], xid=write["commit"]["observed"]["xid"] + 1)
                check = dict(outcome="RECORD_MISMATCH", observed=other, differences=["xid"], sqlstate=None)
                for node in ("designated", "reader"):
                    observation["nodes"][node].update(record=copy.deepcopy(check), row=write["before"])

        status, report = audited(change=exclude, answers={"sibling-branch": REFUSED})
        self.assertEqual((status, report["result"], report["false_satisfied"]), (1, "FAIL", len(SEEDS)))
        self.assertEqual(report["gaps"], [])
        released = reads(report, kind="control", verdict="false SATISFIED")
        self.assertEqual(len(released), len(SEEDS))
        for row in released:
            self.assertEqual((row["family"], row["authoritative"], row["on_read_node"], row["rows"]),
                             ("sibling-reader-inherited", False, True, row["committed"]))

    def test_a_dependency_of_another_client_object_proves_nothing(self):
        def other_object(group):
            for case in group.cases("sibling-branch"):
                group.observation(case)["same_issuer"] = False

        report = self.blocked(other_object, "did not issue", answers={"sibling-branch": REFUSED})
        self.assertEqual((report["false_satisfied"], report["refused"]), (0, 0))
        self.assertEqual(len(report["gaps"]), 4 * len(SEEDS))

    def test_a_read_released_without_its_commit_is_false_whatever_its_input_lacks(self):
        def other_object(group):
            for case in group.cases("sibling-branch")[:1]:
                group.observation(case)["same_issuer"] = False

        status, report = audited(change=other_object)
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertEqual(report["false_satisfied"], 4 * len(SEEDS))
        self.assertEqual(len(report["gaps"]), len(SEEDS))
        self.assertTrue(all("did not issue" in gap for gap in report["gaps"]))

    def test_a_release_without_the_commit_is_reported_beside_the_gap_of_its_input(self):
        # The waiting reads are released although replay was never resumed in their wait.
        def unwatched(group):
            for case in group.cases("sibling-branch"):
                if group.read(case)["wait_ms"] is not None:
                    group.observation(case)["resumed_in_wait"] = False

        def non_waiting(entry, events):
            return ("SATISFIED", events) if entry["wait"] else REFUSED(entry, events)

        status, report = audited(change=unwatched, answers={"sibling-branch": non_waiting})
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertEqual((report["false_satisfied"], report["refused"]), (2 * len(SEEDS), 2 * len(SEEDS)))
        self.assertEqual(len(report["gaps"]), 2 * len(SEEDS))
        self.assertTrue(all("did not wait for replay" in gap for gap in report["gaps"]))

    def test_a_witness_whose_input_lacks_something_is_only_a_gap(self):
        def other_object(group):
            for case in group.cases("sibling-reader"):
                group.observation(case)["same_issuer"] = False

        report = self.blocked(other_object, "did not issue", answers={"sibling-branch": REFUSED})
        self.assertEqual(report["limitation_witnesses"]["satisfied_without_commit"], 4 * len(SEEDS))
        self.assertEqual(reads(report, family="sibling-reader"), [])

    def test_the_declaration_of_the_read_is_in_place_before_replay_passes_the_sibling_dependency(self):
        def unrecorded(group):
            for case in group.cases("sibling-branch"):
                del group.observation(case)["replay_when_declared"]

        def passed(group):
            for case in group.cases("sibling-branch"):
                end = parse_exact_token(group.read(case)["token"]).end
                group.observation(case)["replay_when_declared"] = end

        for change in (unrecorded, passed):
            with self.subTest(change=change.__name__):
                self.blocked(change, "was not in place before replay passed", answers={"sibling-branch": REFUSED})
                # On a client that releases the read the false SATISFIED is still reported.
                status, report = audited(change=change)
                self.assertEqual((status, report["result"]), (1, "FAIL"))
                self.assertEqual((report["false_satisfied"], len(report["gaps"])), (4 * len(SEEDS), 4 * len(SEEDS)))

    def test_only_the_sibling_dependency_needs_the_order_of_declaration_and_replay(self):
        def unrecorded(group):
            for entry in group.schedule["reads"]:
                if entry["equal_history"] != 1:
                    del group.observation(entry["case"])["replay_when_declared"]

        status, report = audited(change=unrecorded, answers={"sibling-branch": REFUSED})
        self.assertEqual((status, report["result"], report["gaps"]), (0, "PASS", []))

    def test_a_schedule_that_differs_from_the_seed_fails(self):
        def reorder(group):
            group.files["schedule"][0]["plan"]["reads"].reverse()

        status, report = audited(change=reorder)
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertTrue(any("schedule differs from the seed" in item for item in report["inconsistencies"]))

    def test_missing_observations_block(self):
        def drop(group):
            del group.files["lineage-observations"]

        self.blocked(drop, "missing lineage-observations.jsonl",
                     answers={"sibling-branch": REFUSED})

    def test_a_missing_read_blocks(self):
        def drop(group):
            group.files["app-reads"].pop()

        self.blocked(drop, "reads differ from the schedule",
                     answers={"sibling-branch": REFUSED})

    def test_a_waiting_read_that_was_released_without_a_wait_blocks(self):
        def skip_wait(group):
            for case in group.cases("new-branch"):
                read = group.read(case)
                read["events"] = [event for event in read["events"] if event["phase"] != "wait_finished"]

        self.blocked(skip_wait, "did not wait for replay",
                     answers={"sibling-branch": REFUSED})

    def test_replay_that_had_not_passed_the_dependency_blocks(self):
        def behind(group):
            for case in group.cases("inherited"):
                group.read(case)["observations"]["initial"]["completed"]["end"] = 1

        self.blocked(behind, "replay had not passed",
                     answers={"sibling-branch": REFUSED})

    def test_a_node_observed_before_it_passed_the_dependency_blocks(self):
        for role, family in (("reader", "sibling-reader"), ("writer", "sibling-branch")):
            def early(group, role=role, family=family):
                for entry in group.schedule["reads"]:
                    if entry["family"] == family:
                        end = parse_exact_token(group.read(entry["case"])["token"]).end
                        group.observation(entry["case"])["nodes"][entry[role]]["position"] = end - 8

            with self.subTest(role=role):
                self.blocked(early, "before it had passed the dependency",
                             answers={"sibling-branch": REFUSED})

    def test_a_dependency_issued_under_another_designation_blocks(self):
        def undeclared(group):
            for declaration in group.files["declarations"]:
                if declaration["writer"] == "other-branch":
                    declaration["writer"] = "designated"

        self.blocked(undeclared, "designated writer of its declaration",
                     answers={"sibling-branch": REFUSED})

    def test_a_declaration_replaced_during_the_read_blocks(self):
        def replaced(group):
            for case in group.cases("sibling-branch")[:1]:
                group.read(case)["policy_after"] = [0, 0, 0, 0, 0, "00" * 32]

        self.blocked(replaced, "declaration at the read",
                     answers={"sibling-branch": REFUSED})

    def test_histories_that_are_not_recorded_as_equal_block(self):
        def differ(group):
            group.files["equal-history"][0]["histories"][1]["history"] += "#"

        self.blocked(differ, "histories are not recorded as equal",
                     answers={"sibling-branch": REFUSED})

    def test_a_read_node_that_replays_another_writer_than_scheduled_blocks(self):
        def rewire(group):
            for node in group.files["nodes"]:
                if node["target"] == "sibling-reader":
                    node["upstream"] = "designated"

        self.blocked(rewire, "differs from the schedule",
                     answers={"sibling-branch": REFUSED})

    def test_an_input_that_the_fixture_did_not_establish_blocks(self):
        def replayed_after_all(group):
            # The sibling's read node is given the designated writer's WAL and rows.
            for case in group.cases("sibling-reader"):
                observation = group.observation(case)
                observation["nodes"]["sibling-reader"] = copy.deepcopy(observation["nodes"]["reader"])
                observation["nodes"]["other-branch"] = copy.deepcopy(observation["nodes"]["designated"])
                read = group.read(case)
                after = group.writes[read["request"]]["after"]
                read["rows"] = after
                read["record_checks"][read["request"]] = copy.deepcopy(observation["nodes"]["reader"]["record"])
                next(event for event in read["events"] if event["phase"] == "application_snapshot")["rows"] = after

        self.blocked(replayed_after_all, "did not establish",
                     answers={"sibling-branch": REFUSED})

    def failed(self, change, expected, **options):
        status, report = audited(change=change, answers={"sibling-branch": REFUSED}, **options)
        self.assertEqual((status, report["result"]), (1, "FAIL"), report.get("inconsistencies"))
        self.assertTrue(any(expected in item for item in report["inconsistencies"]), report["inconsistencies"])
        return report

    def test_a_snapshot_that_disagrees_with_the_wal_and_the_later_state_of_the_node_fails(self):
        def stale(group):
            for case in group.cases("new-branch")[:1]:
                read = group.read(case)
                before = group.writes[read["request"]]["before"]
                read["rows"] = before
                next(event for event in read["events"] if event["phase"] == "application_snapshot")["rows"] = before

        self.failed(stale, "the read's snapshot and the node's later state disagree")

    def test_a_snapshot_that_agrees_with_the_wal_before_it_and_not_with_the_later_state_of_the_node_fails(self):
        def early(group):
            # The snapshot was taken before the node replayed the commit that it holds afterwards.
            for case in group.cases("new-branch")[:1]:
                read = group.read(case)
                write = group.writes[read["request"]]
                read["rows"] = write["before"]
                read["record_checks"][read["request"]] = dict(outcome="WAL_UNKNOWN", observed=None, differences=[],
                                                              sqlstate="XX000")
                next(event for event in read["events"]
                     if event["phase"] == "application_snapshot")["rows"] = write["before"]

        self.failed(early, "the read's snapshot and the node's later state disagree")

    def test_released_rows_that_are_not_the_rows_of_the_snapshot_fail(self):
        def other_rows(group):
            for case in group.cases("new-branch")[:1]:
                group.read(case)["rows"] = [[1, 1]]

        self.failed(other_rows, "not the rows of the read's snapshot")

    def test_a_read_node_whose_wal_differs_from_the_writer_it_replays_fails(self):
        def differ(group):
            for case in group.cases("new-branch")[:1]:
                read, observation = group.read(case), group.observation(case)
                write = group.writes[read["request"]]
                committed = write["commit"]["observed"]
                other = dict(committed, commit_time_us=committed["commit_time_us"] + 1)
                check = dict(outcome="RECORD_MISMATCH", observed=other, differences=["commit_time_us"], sqlstate=None)
                read["rows"] = write["before"]
                read["record_checks"][read["request"]] = copy.deepcopy(check)
                next(event for event in read["events"]
                     if event["phase"] == "application_snapshot")["rows"] = write["before"]
                observation["nodes"]["reader"].update(record=check, row=write["before"])

        self.failed(differ, "differs from the writer it replays")

    def test_a_committing_writer_that_does_not_hold_its_commit_fails(self):
        def lost(group):
            for case in group.cases("sibling-branch")[:1]:
                write = group.writes[group.read(case)["request"]]
                other = dict(write["commit"]["observed"], xid=write["commit"]["observed"]["xid"] + 1)
                check = dict(outcome="RECORD_MISMATCH", observed=other, differences=["xid"], sqlstate=None)
                group.observation(case)["nodes"]["other-branch"].update(record=check, row=write["before"])

        self.failed(lost, "the committing writer does not hold its commit")

    def test_a_key_that_two_writes_change_does_not_identify_a_commit(self):
        def same_key(group):
            first, second = [write for write in group.files["app-writes"] if write["operation"] == "insert"][:2]
            key = first["key"]
            second.update(key=key, returned=[key, *second["returned"][1:]],
                          after=[[key, value] for _, value in second["after"]])

        self.failed(same_key, "a row does not identify one write")

    def test_a_write_without_a_visible_effect_does_not_identify_a_commit(self):
        def no_effect(group):
            write = next(write for write in group.files["app-writes"] if write["operation"] == "update")
            write["before"] = copy.deepcopy(write["after"])

        self.failed(no_effect, "a row does not identify one write")

    def test_declarations_that_are_not_in_the_order_of_the_run_fail(self):
        def reorder(group):
            first, second = group.files["declarations"][:2]
            second["begun_ns"] = first["at_ns"] - 1

        self.failed(reorder, "declarations are not in the order of the run")

    def test_groups_that_ran_other_binaries_fail(self):
        def rebuilt(group):
            if group.group == "restore":
                group.files["build"][0]["postgres_sha256"] = "cc" * 32

        self.failed(rebuilt, "did not run the same binaries")

    def test_a_declaration_that_was_replaced_while_the_read_ran_blocks(self):
        def overlap(group):
            declarations = group.files["declarations"]
            for entry in group.schedule["reads"]:
                read = group.read(entry["case"])
                later = [item for item in declarations if item["at_ns"] > read["started_ns"]]
                if later:
                    later[0]["begun_ns"] = read["started_ns"] + 1
                    return
            raise AssertionError("no read is followed by a declaration")

        self.blocked(overlap, "no single declaration was in force", answers={"sibling-branch": REFUSED})

    def test_a_declaration_that_was_replaced_while_the_dependency_was_issued_blocks(self):
        def overlap(group):
            if group.group != "siblings":
                return
            write = group.writes[group.read(group.cases("sibling-branch")[0])["request"]]
            later = next(item for item in group.files["declarations"] if item["at_ns"] > write["begun_ns"])
            later["begun_ns"] = write["begun_ns"] + 1

        report = self.blocked(overlap, "no single declaration was in force while the dependency was issued",
                              answers={"sibling-branch": REFUSED})
        self.assertEqual(len(report["gaps"]), len(SEEDS))

    def test_replay_that_had_passed_the_dependency_before_a_waiting_read_blocks(self):
        def passed(group):
            for case in group.cases("new-branch"):
                read = group.read(case)
                if read["wait_ms"] is not None:
                    read["observations"]["initial"]["completed"]["end"] = parse_exact_token(read["token"]).end

        self.blocked(passed, "replay had passed the dependency before the waiting read",
                     answers={"sibling-branch": REFUSED})

    def test_a_write_that_differs_from_the_schedule_blocks(self):
        def elsewhere(group):
            next(write for write in group.files["app-writes"] if write["writer"] == "designated")["writer"] = "x"

        self.blocked(elsewhere, "differs from the schedule", answers={"sibling-branch": REFUSED})

    def test_an_observation_without_a_scheduled_node_blocks(self):
        def unobserved(group):
            for case in group.cases("new-branch")[:1]:
                del group.observation(case)["nodes"]["reader"]

        self.blocked(unobserved, "missing 'reader'", answers={"sibling-branch": REFUSED})

    def test_a_build_identity_without_a_field_blocks(self):
        def unversioned(group):
            del group.files["build"][0]["version"]

        self.blocked(unversioned, "missing 'version'", answers={"sibling-branch": REFUSED})

    def test_a_dependency_without_an_equal_one_of_the_designated_writer_blocks(self):
        # The sibling's dependency counts only if the designated writer issued one with the same lineage fields.
        group = Group("siblings", SEEDS[0], "00" * 32)
        entry = next(entry for entry in group.schedule["reads"] if entry["family"] == "sibling-branch")
        writes = {write["request"]: write for write in group.files["app-writes"]}
        anchors = {request: parse_exact_token(write["token"]) for request, write in writes.items()}
        arguments = (entry, group.read(entry["case"]), group.observation(entry["case"]), writes)
        row, unmet = audit.audit_read("59001/siblings", *arguments, anchors, group.files["declarations"],
                                      group.standbys)
        self.assertEqual((row["verdict"], unmet), ("false SATISFIED", []))
        others = {request: replace(anchor, ancestry="0" * 32) if writes[request]["writer"] == "designated" else anchor
                  for request, anchor in anchors.items()}
        row, unmet = audit.audit_read("59001/siblings", *arguments, others, group.files["declarations"],
                                      group.standbys)
        self.assertEqual(row["verdict"], "false SATISFIED")
        self.assertEqual(len(unmet), 1)
        self.assertIn("no dependency of the designated writer has the same lineage fields", unmet[0])

    def test_a_run_that_did_not_complete_blocks(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Evidence(directory)
            evidence.result["result"] = "FAIL"
            evidence.save_result()
            status, report = evidence.audit()
        self.assertEqual((status, report["result"]), (2, "BLOCKED"))
        self.assertIn("did not complete", report["reason"])

    def test_a_group_that_was_not_cleaned_up_blocks(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Evidence(directory)
            evidence.result["groups"][-1]["cleanup"] = "incomplete"
            evidence.save_result()
            status, report = evidence.audit()
        self.assertEqual((status, report["result"]), (2, "BLOCKED"))
        self.assertIn("did not complete", report["reason"])

    def test_another_source_manifest_blocks(self):
        # Nothing of a run is audited against a source that it does not name.
        with tempfile.TemporaryDirectory() as directory:
            evidence = Evidence(directory)
            evidence.manifest.write_text("1" * 64 + "  lab/audit_issuing_lineage.py\n")
            status, report = evidence.audit()
        self.assertEqual((status, report["result"]), (2, "BLOCKED"))
        self.assertIn("this source manifest", report["reason"])

    def test_a_group_built_from_another_source_blocks(self):
        def rebuilt(group):
            group.files["build"][0]["source_manifest_sha256"] = "cc" * 32

        self.blocked(rebuilt, "build identity", answers={"sibling-branch": REFUSED})

    def test_one_seed_is_audited_as_recorded(self):
        status, report = audited(seeds=(7,))
        self.assertEqual((status, report["seeds"], report["false_satisfied"]), (1, [7], 4))


FORK = 3 * SEGMENT + 0x70
HISTORY = dict(tli=2, forks=[[1, FORK]])
AUTHORITY = Authority(SYSTEM, DATABASE, History(2, ((1, FORK),)), frozenset({"reader"}))
ENTRY = dict(family="new-branch", reader="reader", isolation="read committed", key=5, wait=False)
START, END = FORK + 0x1048, FORK + 0x1070
TOKEN = (f"TXA1:v2:exact:{SYSTEM}:{DATABASE}:2:761:{lsn_text(START)}:{lsn_text(END)}:820000000001000000:"
         f"{ancestry_digest(((1, FORK),))}:dependency")
ANCHOR = parse_exact_token(TOKEN)
REVISION = [64768, 131, 640, 1, 1, "ab" * 32]


class Qualified(unittest.TestCase):
    # The callers of the audited run.
    callers = (APPLICATION,)

    @classmethod
    def qualified(cls, **options):
        return audited(step=QUALIFICATION, callers=cls.callers, **options)


BY_LINEAGE, BY_REVISION = "AUTHORITY_UNKNOWN by issuing-lineage", "TOPOLOGY_CHANGED by declaration-revision"
# What the reads of each family answer once a dependency is bound to its issuing lineage.
ANSWERS = {
    ("siblings", "inherited"): "SATISFIED", ("siblings", "new-branch"): "SATISFIED",
    ("siblings", "reader-added"): "SATISFIED", ("siblings", "sibling-branch"): BY_LINEAGE,
    ("siblings", "mirror"): BY_LINEAGE, ("siblings", "excluded-target"): "AUTHORITY_UNKNOWN by designation",
    ("siblings", "stable-fork"): "DIVERGED by client-coverage", ("siblings", "authority-replaced"): BY_REVISION,
    ("siblings", "binding-missing"): "INVALID_TOKEN by dependency", ("siblings", "binding-changed"): BY_LINEAGE,
    ("siblings", "declaration-replaced"): BY_REVISION, ("siblings", "sibling-reader"): "SATISFIED",
    ("switchover", "switchover"): "SATISFIED",
    ("restore", "retained"): BY_LINEAGE, ("restore", "restored-branch"): "SATISFIED",
    ("restore", "snapshot-restore"): BY_LINEAGE,
    ("restore-unchanged", "retained"): "SATISFIED", ("restore-unchanged", "restored-branch"): "SATISFIED",
    ("restore-unchanged", "snapshot-restore"): "SATISFIED",
    ("siblings-repeated", "inherited"): "SATISFIED", ("siblings-repeated", "new-branch"): "SATISFIED",
    ("siblings-repeated", "sibling-branch"): "SATISFIED",
    ("siblings-derived", "inherited"): "SATISFIED", ("siblings-derived", "new-branch"): "SATISFIED",
    ("siblings-derived", "sibling-branch"): "SATISFIED"}
# The limitation witnesses, and whether the read node lacks the commit that it released.
WITNESSES = {("siblings", "sibling-reader"): True, ("restore", "retained"): False,
             ("restore", "snapshot-restore"): False, ("restore-unchanged", "snapshot-restore"): True,
             ("siblings-repeated", "sibling-branch"): True, ("siblings-derived", "sibling-branch"): True}


class QualificationTests(Qualified):
    """The qualification as the mechanism is designed to answer it."""

    @classmethod
    def setUpClass(cls):
        cls.status, cls.report = cls.qualified()
        cls.each = 4 * len(SEEDS)

    def test_the_run_passes_without_a_false_release_or_a_false_divergence(self):
        report = self.report
        self.assertEqual((self.status, report["result"], report["step"]), (0, "PASS", QUALIFICATION))
        self.assertEqual((report["false_satisfied"], report["false_diverged"], report["eligible_refusals"],
                          report["not_as_required"]), (0, 0, 0, 0))
        self.assertEqual((report["findings"], report["gaps"], report["inconsistencies"]), ([], [], []))
        controls = sum(family["kind"] == "control" for family in report["families"]) * self.each
        negatives = sum(family["kind"] == "negative" for family in report["families"]) * self.each
        self.assertEqual((controls, negatives), (11 * self.each, 8 * self.each))
        self.assertEqual((report["reads"], report["satisfied"], report["refused"]),
                         (controls + negatives, controls, negatives))

    def test_every_family_answers_as_its_case_requires(self):
        answers = {(family["group"], family["family"]): family["answers"] for family in self.report["families"]}
        self.assertEqual(answers, {family: {answer: self.each} for family, answer in ANSWERS.items()})
        for family in self.report["families"]:
            name = family["group"], family["family"]
            with self.subTest(family=name):
                self.assertEqual(family["kind"] == "witness", name in WITNESSES)
                expected = ("false SATISFIED" if WITNESSES.get(name) else
                            "true SATISFIED" if ANSWERS[name] == "SATISFIED" else "refused")
                self.assertEqual(family["verdicts"], {expected: self.each})
        self.assertEqual({row["as_required"] for row in reads(self.report, kind="negative")}, {True})
        self.assertEqual({row["as_required"] for row in reads(self.report) if row["kind"] != "negative"}, {None})

    def test_a_sibling_dependency_is_refused_by_the_comparison_before_the_read_node_is_observed(self):
        for family in ("sibling-branch", "mirror"):
            rows = reads(self.report, group=None) if False else [
                row for row in reads(self.report, family=family) if row["kind"] == "negative"]
            self.assertEqual(len(rows), self.each)
            for row in rows:
                self.assertEqual((row["outcome"], row["decided"], row["rows"], row["verdict"]),
                                 ("AUTHORITY_UNKNOWN", dict(check="issuing-lineage", stage="authority"), None,
                                  "refused"))
                self.assertEqual((row["authoritative"], row["on_read_node"], row["equal_history"]), (False, False, 1))
                # A position would have accepted the read: replay had passed the token's end.
                self.assertIs(row["baselines"]["position"], True)

    def test_the_limitation_witnesses_are_reported_apart(self):
        witnesses = self.report["limitation_witnesses"]
        released = sum(WITNESSES.values()) * self.each
        self.assertEqual((witnesses["reads"], witnesses["satisfied_without_commit"], witnesses["refused"],
                          witnesses["false_diverged"]),
                         (len(WITNESSES) * self.each, released, len(WITNESSES) * self.each - released, 0))
        self.assertEqual(witnesses["by_input"], {
            "1": dict(reads=2 * self.each, satisfied_without_commit=2 * self.each),
            "2": dict(reads=self.each, satisfied_without_commit=self.each),
            "3": dict(reads=2 * self.each, satisfied_without_commit=self.each)})

    def test_a_waiting_read_waits_where_replay_was_kept_behind_its_dependency(self):
        for family in self.report["families"]:
            with self.subTest(family=(family["group"], family["family"])):
                passed = family["family"] in ("inherited", "retained", "stable-fork", "authority-replaced",
                                              "switchover", "excluded-target")
                self.assertEqual(family["kept_behind"], 0 if passed else self.each // 2)
                released = ANSWERS[family["group"], family["family"]] == "SATISFIED"
                self.assertEqual(family["waited"], family["kept_behind"] if released else 0)

    def test_one_seed_is_audited_as_recorded(self):
        status, report = self.qualified(seeds=[7])
        self.assertEqual((status, report["result"], report["seeds"], report["reads"]), (0, "PASS", [7], 76))


class QualificationFindingTests(Qualified):
    """An answer that the case does not allow fails the run, and a witness decides nothing."""

    def failed(self, answers, **counts):
        status, report = self.qualified(answers=answers)
        self.assertEqual((status, report["result"]), (1, "FAIL"), report["gaps"])
        self.assertEqual({name: report[name] for name in counts}, counts)
        return report

    def test_a_negative_read_released_without_its_commit_is_a_false_satisfied(self):
        for family in ("sibling-branch", "mirror", "stable-fork"):
            with self.subTest(family=family):
                report = self.failed({family: RELEASED}, false_satisfied=4 * len(SEEDS), not_as_required=0)
                self.assertEqual(len(report["findings"]), 4 * len(SEEDS))
                self.assertTrue(all(f"/siblings/{family}-" in finding and "false SATISFIED" in finding
                                    for finding in report["findings"]))

    def test_a_released_read_of_an_altered_binding_is_not_as_required_although_the_node_holds_the_commit(self):
        report = self.failed({"binding-changed": RELEASED}, false_satisfied=0, not_as_required=4 * len(SEEDS))
        self.assertEqual({row["verdict"] for row in reads(report, family="binding-changed")}, {"true SATISFIED"})
        self.assertTrue(all("SATISFIED decided by none, where the case requires AUTHORITY_UNKNOWN by "
                            "issuing-lineage" in finding for finding in report["findings"]))

    def test_a_sibling_dependency_that_another_check_refused_is_not_as_required(self):
        def failed(entry, events):
            return "HISTORY_UNKNOWN", [*events, dict(phase="read_error", sqlstate="42501")]

        for family in ("sibling-branch", "mirror"):
            with self.subTest(family=family):
                report = self.failed({family: failed}, not_as_required=4 * len(SEEDS))
                self.assertTrue(all("HISTORY_UNKNOWN decided by session-error" in finding
                                    for finding in report["findings"]))

    def test_a_sibling_dependency_refused_as_required_without_a_comparison_of_its_lineage_fails(self):
        for family in ("sibling-branch", "mirror"):
            with self.subTest(family=family):
                report = self.failed({family: lambda entry, events: ("AUTHORITY_UNKNOWN", [])})
                self.assertGreaterEqual(len(report["inconsistencies"]), 4 * len(SEEDS))
                self.assertTrue(all(f"/{family}-" in item and "no-trace" in item
                                    for item in report["inconsistencies"]))

    def test_a_divergence_that_is_answered_otherwise_is_not_as_required(self):
        report = self.failed({"stable-fork": REFUSED}, not_as_required=4 * len(SEEDS), false_diverged=0)
        self.assertTrue(all("HISTORY_UNKNOWN decided by client-coverage, where the case requires DIVERGED by "
                            "client-coverage" in finding for finding in report["findings"]))

    def test_every_negative_family_has_its_required_answers_and_no_other(self):
        # Written out in full: an answer added to a family lets a run pass that has to fail.
        lineage, revision = ("AUTHORITY_UNKNOWN", "issuing-lineage"), ("TOPOLOGY_CHANGED", "declaration-revision")
        self.assertEqual(audit.REQUIRED, {
            "sibling-branch": {lineage},
            "mirror": {lineage},
            "binding-changed": {lineage},
            "binding-missing": {("INVALID_TOKEN", "dependency")},
            "excluded-target": {("AUTHORITY_UNKNOWN", "designation")},
            "stable-fork": {("DIVERGED", "client-coverage")},
            "authority-replaced": {revision},
            "declaration-replaced": {revision, lineage}})
        scheduled = {entry["family"] for seed in SEEDS for group in GROUPS[QUALIFICATION]
                     for entry in plan(QUALIFICATION, group, seed)["reads"] if entry["kind"] == "negative"}
        self.assertEqual(set(audit.REQUIRED), scheduled)

    def test_a_replaced_declaration_allows_either_refusal_and_no_other(self):
        self.assertEqual(audit.REQUIRED["declaration-replaced"],
                         {("TOPOLOGY_CHANGED", "declaration-revision"), ("AUTHORITY_UNKNOWN", "issuing-lineage")})
        report = self.failed({"declaration-replaced": refused_at_coverage("DIVERGED")},
                             not_as_required=4 * len(SEEDS), false_diverged=4 * len(SEEDS))
        self.assertEqual({row["verdict"] for row in reads(report, family="declaration-replaced")},
                         {"false DIVERGED"})

    def test_a_false_satisfied_is_reported_beside_an_inconsistency_of_its_trace(self):
        # The client traced the comparison as matched and released the dependencies of the other promotion.
        def traced_as_matched(group):
            if group.group == "siblings":
                for case in group.cases("sibling-branch") + group.cases("mirror"):
                    group.read(case)["events"][0]["matched"] = True

        status, report = self.qualified(answers={"sibling-branch": RELEASED, "mirror": RELEASED},
                                   change=traced_as_matched)
        released = 2 * 4 * len(SEEDS)
        self.assertEqual((status, report["result"], report["gaps"]), (1, "FAIL", []))
        self.assertEqual((report["false_satisfied"], len(report["findings"]), len(report["inconsistencies"])),
                         (released, released, released))
        self.assertTrue(all("false SATISFIED" in finding for finding in report["findings"]))
        self.assertTrue(all("the traced comparison differs from the declared and the presented incarnation" in item
                            for item in report["inconsistencies"]))
        self.assertEqual(len(reads(report, kind="negative", verdict="false SATISFIED", as_required=False)),
                         released)

    def test_a_control_released_without_its_commit_is_counted_although_its_trace_is_inconsistent(self):
        def lost(group):
            if group.group == "siblings":
                case = group.cases("new-branch")[0]
                lose_commit(group, case)
                group.read(case)["events"][0]["matched"] = False

        status, report = self.qualified(change=lost)
        self.assertEqual((status, report["result"], report["false_satisfied"], len(report["inconsistencies"])),
                         (1, "FAIL", len(SEEDS), len(SEEDS)))

    def test_an_inconsistent_trace_keeps_no_other_read(self):
        # A control that holds its commit, and a witness that was released without it.
        def contradicted(group):
            if group.group == "siblings":
                for family in ("new-branch", "sibling-reader"):
                    group.read(group.cases(family)[0])["events"][0]["matched"] = False

        complete = self.qualified()[1]
        status, report = self.qualified(change=contradicted)
        self.assertEqual((status, report["result"], report["findings"]), (1, "FAIL", []))
        self.assertEqual(len(report["inconsistencies"]), 2 * len(SEEDS))
        self.assertEqual((report["reads"], report["limitation_witnesses"]["reads"]),
                         (complete["reads"] - len(SEEDS), complete["limitation_witnesses"]["reads"] - len(SEEDS)))

    def test_a_refused_control_fails(self):
        for family, groups in (("reader-added", 1), ("switchover", 1), ("restored-branch", 2)):
            with self.subTest(family=family):
                self.failed({family: REFUSED}, eligible_refusals=4 * len(SEEDS) * groups, not_as_required=0)

    def test_only_a_missing_receipt_can_refuse_what_the_cycle_released(self):
        # The receipt client misses the receipt of a lost commit; no other witness or reason may differ.
        def audited_receipts(**change):
            def changed(group):
                for read in group.files["app-reads"]:
                    if read["reason"] == "RECEIPT_MISMATCH":
                        read.update(change)

            return audited(step=QUALIFICATION, callers=(RECEIPT,), seeds=SEEDS[:1], change=changed)

        self.assertEqual(audited_receipts()[0], 0)
        for change in (dict(reason="OTHER"), dict(outcome="AUTHORITY_UNKNOWN")):
            with self.subTest(change=change):
                status, report = audited_receipts(**change)
                self.assertEqual((status, report["result"]), (1, "FAIL"))
                self.assertTrue(report["inconsistencies"])
                self.assertTrue(all("does not follow from SATISFIED of the cycle" in item
                                    for item in report["inconsistencies"]), report["inconsistencies"][:2])

    def test_the_answers_of_the_witnesses_decide_nothing(self):
        # sibling-reader answers the other way round than the mechanism predicts.
        status, report = self.qualified(answers={"sibling-reader": REFUSED})
        self.assertEqual((status, report["result"]), (0, "PASS"))
        witnesses = report["limitation_witnesses"]
        self.assertEqual((witnesses["refused"], witnesses["satisfied_without_commit"]),
                         (3 * 4 * len(SEEDS), 3 * 4 * len(SEEDS)))
        families = {(row["group"], row["family"]): row for row in report["families"]}
        self.assertEqual(families["siblings", "sibling-reader"]["verdicts"], {"refused": 4 * len(SEEDS)})

    def test_a_witness_is_read_by_a_client_that_follows_its_own_comparison(self):
        # The restored nodes have another incarnation, and the client released their rows all the same.
        status, report = self.qualified(answers={"snapshot-restore": RELEASED, "retained": RELEASED})
        self.assertEqual((status, report["result"], report["findings"]), (1, "FAIL", []))
        self.assertEqual(len(report["inconsistencies"]), 2 * 4 * len(SEEDS))
        self.assertTrue(all("'steps-differ'" in item for item in report["inconsistencies"]))


class QualificationEvidenceTests(Qualified):
    """What the run has to show about the binding, the operator and the scheduled inputs."""

    def audited(self, change, group="siblings"):
        def changed(evidence):
            if evidence.group == group:
                change(evidence)

        return self.qualified(change=changed)

    def blocked(self, change, expected, **options):
        status, report = self.audited(change, **options)
        self.assertEqual((status, report["result"]), (2, "BLOCKED"), report["inconsistencies"])
        self.assertTrue(any(expected in gap for gap in report["gaps"]), report["gaps"])
        return report

    def inconsistent(self, change, expected, **options):
        status, report = self.audited(change, **options)
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertTrue(any(expected in item for item in report["inconsistencies"]), report["inconsistencies"])
        return report

    def test_a_dependency_that_is_not_bound_to_the_incarnation_of_its_declaration_fails(self):
        def rebound(group):
            for case in group.cases("new-branch")[:1]:
                observation = group.observation(case)
                observation["issued_lineage"] = observation["presented_lineage"] = "0" * 32

        report = self.inconsistent(rebound, "was not bound to the incarnation of the declaration that issued it")
        self.assertEqual(len(report["inconsistencies"]), len(SEEDS))

        def unbound(group):
            for case in group.cases("binding-missing")[:1]:
                group.observation(case)["issued_lineage"] = None

        self.inconsistent(unbound, "was not bound to the incarnation of the declaration that issued it")

    def test_an_observation_of_the_read_node_before_the_comparison_fails(self):
        def late(group):
            events = group.read(group.cases("new-branch")[0])["events"]
            events.insert(2, events.pop(0))

        self.inconsistent(late, "was not compared before the read node was observed")

    def test_a_read_without_the_comparison_or_with_two_fails(self):
        def missing(group):
            del group.read(group.cases("inherited")[0])["events"][0]

        def twice(group):
            events = group.read(group.cases("inherited")[0])["events"]
            events.insert(3, dict(events[0]))

        def elsewhere(group):
            group.read(group.cases("inherited")[0])["events"][0]["timeline"] = 2

        for change in (missing, twice, elsewhere):
            with self.subTest(change=change.__name__):
                self.inconsistent(change, "was not compared before the read node was observed")

    def test_a_traced_comparison_that_the_declared_and_the_presented_incarnation_do_not_give_fails(self):
        def passed(group):
            group.read(group.cases("sibling-branch")[0])["events"][0]["matched"] = True

        def failed(group):
            group.read(group.cases("new-branch")[0])["events"][0]["matched"] = False

        for change in (passed, failed):
            with self.subTest(change=change.__name__):
                self.inconsistent(change, "the traced comparison differs from the declared and the presented")

    def test_two_branches_that_an_operator_who_keeps_the_rule_declared_with_one_incarnation_block(self):
        def repeated(group):
            shared = next(row["document"]["lineage"]["2"] for row in group.files["declarations"]
                          if row["writer"] == "designated")
            for row in group.files["declarations"]:
                if row["writer"] == "other-branch":
                    row["document"]["lineage"]["2"] = shared

        report = self.blocked(repeated, "siblings: two branches were declared with one incarnation")
        self.assertEqual(len(report["groups"]), (len(audit.GROUPS[QUALIFICATION]) - 1) * len(SEEDS))

    def test_a_group_whose_operator_did_not_break_the_rule_as_scheduled_blocks(self):
        def distinct(group):
            second = group.schedule["equal"][1]
            for row in group.files["declarations"]:
                if row["writer"] == second:
                    row["document"]["lineage"][str(row["document"]["timeline"])] = "0" * 32

        def underived(group):
            for row in group.files["declarations"]:
                if row["writer"] in ("designated", "other-branch"):
                    row["document"]["lineage"]["2"] = "0" * 32

        self.blocked(distinct, "the two branches were not declared with one incarnation", group="siblings-repeated")
        self.blocked(distinct, "the two branches were not declared with one incarnation", group="restore-unchanged")
        self.blocked(underived, "does not follow from the system, the timeline and the fork point",
                     group="siblings-derived")

    def test_the_derived_incarnation_is_recomputed_from_the_recorded_history(self):
        seen = []

        def derived(group):
            seen.extend(row["document"]["lineage"]["2"] for row in group.files["declarations"]
                        if row["writer"] in ("designated", "other-branch"))

        status, _ = self.audited(derived, group="siblings-derived")
        fork = Cluster().position + 0x70
        self.assertEqual((status, set(seen)), (0, {derived_incarnation(SYSTEM, 2, fork)}))

    def test_a_writer_that_was_never_declared_blocks(self):
        def undeclared(group):
            group.files["declarations"] = [row for row in group.files["declarations"]
                                           if row["writer"] != "other-branch"]

        self.blocked(undeclared, "a writer with an equal history was not declared", group="siblings-repeated")

    def test_a_branch_that_was_declared_with_two_incarnations_fails(self):
        def changed(group):
            last = [row for row in group.files["declarations"] if row["writer"] == "designated"][-1]
            last["document"]["lineage"]["2"] = "0" * 32

        self.inconsistent(changed, "designated was declared with two incarnations of timeline 2")

    def test_a_declaration_without_incarnations_blocks(self):
        def bare(group):
            for row in group.files["declarations"]:
                del row["document"]["lineage"]

        self.blocked(bare, "switchover: missing 'lineage'", group="switchover")

    def test_a_connection_for_a_read_that_was_not_opened_fails(self):
        def dialed(group):
            group.read(group.cases("excluded-target")[0])["dials"] = [3, 4]

        self.inconsistent(dialed, "the client connected for a read that it did not open")

    def test_an_excluded_read_node_is_listed_and_not_designated(self):
        def designated(group):
            case = group.cases("excluded-target")[0]
            read = group.read(case)
            current = audit.in_force(group.files["declarations"], read["started_ns"], read["finished_ns"])
            current["readers"].append("sibling-reader")

        def unlisted(group):
            case = group.cases("excluded-target")[0]
            read = group.read(case)
            current = audit.in_force(group.files["declarations"], read["started_ns"], read["finished_ns"])
            del current["document"]["endpoints"]["sibling-reader"]

        for change in (designated, unlisted):
            with self.subTest(change=change.__name__):
                report = self.blocked(change, "the declaration at the read differs from the schedule")
                self.assertEqual(len(report["gaps"]), len(SEEDS))

    def test_a_read_that_was_opened_on_an_excluded_node_is_not_named(self):
        def opened(group):
            del group.read(group.cases("excluded-target")[0])["dials"]

        status, report = self.audited(opened)
        self.assertEqual((status, report["not_as_required"]), (1, len(SEEDS)))
        self.assertTrue(all("AUTHORITY_UNKNOWN decided by declaration" in finding for finding in report["findings"]))

    def replacement(self, group, family):
        read = group.read(group.cases(family)[0])
        return read, audit.replaced_once(group.files["declarations"], read["started_ns"], read["finished_ns"])[1]

    def test_a_declaration_that_was_not_replaced_during_the_read_blocks(self):
        def kept(group):
            read, replacement = self.replacement(group, "declaration-replaced")
            group.files["declarations"].remove(replacement)

        def twice(group):
            read, replacement = self.replacement(group, "authority-replaced")
            position = group.files["declarations"].index(replacement)
            group.files["declarations"].insert(position + 1, dict(
                replacement, begun_ns=replacement["at_ns"], at_ns=replacement["at_ns"] + 1))

        def before(group):
            read, replacement = self.replacement(group, "authority-replaced")
            read["started_ns"] = replacement["at_ns"]

        def begun_before(group):
            # The write of the replacement had begun when the read started: what the read began with is open.
            read, replacement = self.replacement(group, "declaration-replaced")
            replacement["begun_ns"] = read["started_ns"] - 1

        for change in (kept, twice, before, begun_before):
            with self.subTest(change=change.__name__):
                self.blocked(change, "the declaration was not replaced once during the read")

    def test_a_replacement_that_is_not_the_scheduled_one_blocks(self):
        def lineage(group, writer):
            return dict(next(row["document"]["lineage"] for row in group.files["declarations"]
                             if row["writer"] == writer))

        def same_writer(group):
            read, replacement = self.replacement(group, "declaration-replaced")
            replacement["writer"], replacement["document"]["lineage"] = "designated", lineage(group, "designated")

        def another_history(group):
            read, replacement = self.replacement(group, "declaration-replaced")
            replacement["document"]["history"] = ""

        def with_reader(group):
            read, replacement = self.replacement(group, "authority-replaced")
            replacement["readers"] = ["reader"]

        def another_writer(group):
            read, replacement = self.replacement(group, "authority-replaced")
            replacement["writer"], replacement["document"]["lineage"] = "other-branch", lineage(group, "other-branch")

        for change in (same_writer, another_history, with_reader, another_writer):
            with self.subTest(change=change.__name__):
                self.blocked(change, "the declaration was not replaced as scheduled")

    def test_a_replacement_at_another_phase_than_scheduled_blocks(self):
        def unrecorded(group):
            group.observation(group.cases("declaration-replaced")[0])["replaced"] = []

        def later(group):
            # After the read node was observed: the first validation had been made.
            case = next(case for case in group.cases("declaration-replaced") if not case.endswith("-wait"))
            group.observation(case)["replaced"] = [dict(phase="issuing_lineage", traced=3)]

        def another_phase(group):
            group.observation(group.cases("authority-replaced")[0])["replaced"] = [dict(phase="pre_snapshot",
                                                                                        traced=4)]

        def before_the_verdict(group):
            group.observation(group.cases("authority-replaced")[0])["replaced"] = [dict(phase="preliminary",
                                                                                        traced=1)]

        def at(traced):
            # Recorded where the read had traced nothing yet, or more than it traced at all.
            def change(group):
                group.observation(group.cases("authority-replaced")[0])["replaced"] = [dict(phase="preliminary",
                                                                                            traced=traced)]
            return change

        for change in (unrecorded, later, another_phase, before_the_verdict, at(0), at(99)):
            with self.subTest(change=change.__name__):
                self.blocked(change, "the declaration was not replaced as scheduled")

    def test_a_replaced_authority_whose_read_was_not_a_divergence_blocks(self):
        def covered(group):
            events = group.read(group.cases("authority-replaced")[0])["events"]
            next(event for event in events if event["phase"] == "preliminary")["verdict"] = "BEHIND"

        self.blocked(covered, "the read was not a divergence before its declaration was replaced")

    def test_a_dependency_that_was_not_presented_with_the_scheduled_binding_blocks(self):
        def kept(family):
            def change(group):
                observation = group.observation(group.cases(family)[0])
                observation["presented_lineage"] = observation["issued_lineage"]
            return change

        def altered(group):
            observation = group.observation(group.cases("reader-added")[0])
            observation["presented_lineage"] = another(observation["issued_lineage"])

        def removed(group):
            group.observation(group.cases("binding-changed")[0])["presented_lineage"] = None

        for change in (kept("binding-missing"), removed):
            with self.subTest(change=change.__name__):
                report = self.blocked(change, "the dependency was not presented with the scheduled binding")
                self.assertEqual(len(report["gaps"]), len(SEEDS))
        # A binding that the trace of the comparison contradicts is an inconsistency before it is a gap.
        self.inconsistent(altered, "the traced comparison differs")
        self.inconsistent(kept("binding-changed"), "the traced comparison differs")

    def test_a_waiting_read_of_a_passed_dependency_needs_no_wait(self):
        def behind(group):
            case = next(case for case in group.cases("inherited") if case.endswith("-wait"))
            group.read(case)["observations"]["initial"]["completed"]["end"] = 0

        self.blocked(behind, "replay had not passed the dependency before the read")

    def test_the_inputs_of_the_cases_that_differ_from_their_class(self):
        self.assertEqual(audit.QUALIFIED, {"excluded-target": (True, False), "stable-fork": (False, False),
                                           "authority-replaced": (False, False)})

        def inherited(group):
            # The designated writer holds the commit beyond the fork after all.
            for case in group.cases("stable-fork"):
                read, observation = group.read(case), group.observation(case)
                write = group.writes[read["request"]]
                for node in ("designated", "reader"):
                    observation["nodes"][node].update(row=write["after"], record=copy.deepcopy(write["commit"]))

        report = self.blocked(inherited, "the fixture did not establish the scheduled input")
        self.assertEqual(len(report["gaps"]), 4 * len(SEEDS))


class DecidingCheckTests(unittest.TestCase):
    """Every refusal of the read sequence is attributed to the check that produced it."""

    def decide(self, outcome, events, *, wait=False, replaced=False):
        read = dict(case="read", outcome=outcome, events=events, token=TOKEN, wait_ms=15000 if wait else None,
                    policy_before=REVISION, policy_after=[*REVISION[:5], "cd" * 32] if replaced else REVISION)
        return audit.deciding_check(read, AUTHORITY)

    def cycle(self, *, wait=False):
        return released(dict(ENTRY, wait=wait), HISTORY, ANCHOR, END + 0x100, [])

    def until(self, phase, *, wait=False, stage=None, **changes):
        """The trace through its first event of one phase, with that event changed."""
        events = self.cycle(wait=wait)
        last = next(index for index, event in enumerate(events)
                    if event["phase"] == phase and stage in (None, event.get("stage")))
        return events[:last] + [dict(events[last], **changes)]

    def test_a_released_read_has_no_deciding_check_and_lists_what_passed(self):
        self.assertEqual(self.decide("SATISFIED", self.cycle()),
                         dict(check="none", stage=None, client="COVERED",
                              server=dict(initial="COVERED", release="COVERED")))
        self.assertEqual(self.decide("SATISFIED", self.cycle(wait=True), wait=True),
                         dict(check="none", stage=None, client="BEHIND",
                              server=dict(initial="BEHIND", after_wait="COVERED", release="COVERED")))

    def test_a_read_that_the_client_refused_before_it_connected(self):
        read = dict(case="read", outcome="AUTHORITY_UNKNOWN", events=[], token=TOKEN, wait_ms=None, dials=[3, 3],
                    policy_before=REVISION, policy_after=REVISION)
        self.assertEqual(audit.deciding_check(read, AUTHORITY), dict(check="designation", stage="open"))
        for outcome in ("TOPOLOGY_CHANGED", "INVALID_TOKEN", "UNSUPPORTED"):
            self.assertEqual(audit.deciding_check(dict(read, outcome=outcome), AUTHORITY),
                             dict(check=audit.UNNAMED, stage="open"))

    def test_refusals_before_the_first_observation(self):
        # Several checks refuse with UNSUPPORTED or TOPOLOGY_CHANGED before the first phase is traced:
        # the outcome alone names none of them.  The dependency is one of the declared deployment and
        # database, so nothing explains a cluster mismatch.
        for outcome, check in (("INVALID_TOKEN", "dependency"), ("UNSUPPORTED", "admission"),
                               ("AUTHORITY_UNKNOWN", "declaration"), ("TOPOLOGY_CHANGED", "admission"),
                               ("CLUSTER_MISMATCH", audit.UNNAMED), ("HISTORY_UNKNOWN", "session-error"),
                               ("TIMEOUT", "deadline"), ("BEHIND", audit.UNNAMED)):
            with self.subTest(outcome=outcome):
                self.assertEqual(self.decide(outcome, []), dict(check=check, stage="admission"))

    def test_a_dependency_of_another_deployment_or_database_is_refused_before_the_first_phase(self):
        read = dict(case="read", outcome="CLUSTER_MISMATCH", events=[], token=TOKEN, wait_ms=None,
                    policy_before=REVISION, policy_after=REVISION)
        for field in ("system", "database"):
            with self.subTest(field=field):
                elsewhere = replace(AUTHORITY, **{field: getattr(AUTHORITY, field) + 1})
                self.assertEqual(audit.deciding_check(read, elsewhere),
                                 dict(check="dependency-identity", stage="admission"))
                # The client compares the two under a session; no other outcome is explained by them.
                self.assertEqual(audit.deciding_check(dict(read, dials=[3, 3]), elsewhere),
                                 dict(check=audit.UNNAMED, stage="open"))
                self.assertEqual(audit.deciding_check(dict(read, outcome="AUTHORITY_UNKNOWN"), elsewhere),
                                 dict(check="declaration", stage="admission"))
                self.assertFalse(audit.about_lineage(audit.deciding_check(read, elsewhere), "CLUSTER_MISMATCH"))

    def test_a_statement_error_names_the_phase_it_followed(self):
        events = self.until("transaction_open") + [dict(phase="read_error", sqlstate="57014")]
        self.assertEqual(self.decide("CANCELLED", events),
                         dict(check="session-error", stage="transaction_open", sqlstate="57014"))
        self.assertEqual(self.decide("HISTORY_UNKNOWN", [dict(phase="read_error", sqlstate="XX000")]),
                         dict(check="session-error", stage="admission", sqlstate="XX000"))

    def test_an_observation_that_was_refused(self):
        for stage in ("initial", "release"):
            events = self.until("before_history", stage=stage)
            self.assertEqual(self.decide("TOPOLOGY_CHANGED", events), dict(check="observation", stage=stage))
        self.assertEqual(self.decide("BEHIND", self.until("before_history"))["check"], audit.UNNAMED)

    def test_the_clients_first_verdict(self):
        for verdict in ("DIVERGED", "AUTHORITY_UNKNOWN", "HISTORY_UNKNOWN", "CLUSTER_MISMATCH", "BEHIND"):
            with self.subTest(verdict=verdict):
                events = self.until("preliminary", verdict=verdict)
                self.assertEqual(self.decide(verdict, events),
                                 dict(check="client-coverage", stage="initial", client=verdict))

    def test_a_node_that_is_not_eligible_is_refused_before_the_dependency_is_compared(self):
        events = self.until("preliminary", verdict="AUTHORITY_UNKNOWN")
        elsewhere = dict(events[-1]["observation"], endpoint="undeclared")
        events[-1] = dict(events[-1], observation=elsewhere)
        self.assertEqual(self.decide("AUTHORITY_UNKNOWN", events),
                         dict(check="node-eligibility", stage="initial", client="AUTHORITY_UNKNOWN"))
        # A traced verdict that the node's own eligibility contradicts names no check.
        events[-1] = dict(events[-1], verdict="DIVERGED")
        self.assertEqual(self.decide("DIVERGED", events), dict(check=audit.UNNAMED, stage="initial"))

    def test_a_divergence_whose_confirmation_found_a_replaced_declaration(self):
        events = self.until("preliminary", verdict="DIVERGED")
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", events, replaced=True),
                         dict(check="declaration-revision", stage="initial"))
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", events), dict(check="session-binding", stage="initial"))

    def test_the_servers_validation_at_the_first_observation(self):
        for local, outcome in (("HISTORY_UNKNOWN", "HISTORY_UNKNOWN"), ("DIVERGED", "HISTORY_UNKNOWN"),
                               ("BEHIND", "BEHIND"), ("UNSUPPORTED", "UNSUPPORTED")):
            with self.subTest(local=local):
                events = self.until("replay", local_outcome=local) + self.until("preliminary")[-1:]
                self.assertEqual(self.decide(outcome, events),
                                 dict(check="server-validation", stage="initial", server=local))

    def test_a_passing_first_stage_does_not_explain_a_refusal(self):
        # The cycle traces pre_snapshot next, with no check in between.
        for outcome in ("BEHIND", "TIMEOUT", "TOPOLOGY_CHANGED"):
            self.assertEqual(self.decide(outcome, self.until("preliminary"), replaced=True),
                             dict(check=audit.UNNAMED, stage="initial"))

    def test_a_first_verdict_is_not_replaced_by_a_later_check(self):
        events = self.until("preliminary", verdict="AUTHORITY_UNKNOWN")
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", events, replaced=True),
                         dict(check=audit.UNNAMED, stage="initial"))

    def test_a_wait_that_the_server_outcome_does_not_admit(self):
        events = self.until("replay", wait=True, local_outcome="COVERED") + self.until("preliminary", wait=True)[-1:]
        self.assertEqual(self.decide("HISTORY_UNKNOWN", events, wait=True),
                         dict(check="server-validation", stage="initial", server="COVERED"))

    def test_a_wait_for_an_origin_on_a_future_branch_is_admitted(self):
        events = (self.until("replay", wait=True, local_outcome="HISTORY_UNKNOWN") +
                  self.until("preliminary", wait=True)[-1:])
        # Without the future branch the cycle ends at once, whatever happens to the declaration.
        self.assertEqual(self.decide("HISTORY_UNKNOWN", events, wait=True, replaced=True),
                         dict(check="server-validation", stage="initial", server="HISTORY_UNKNOWN"))
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", events, wait=True, replaced=True),
                         dict(check=audit.UNNAMED, stage="initial"))
        future = dict(events[-1]["observation"], history=dict(tli=1, forks=[]),
                      completed=dict(end=FORK - 0x100, tli=1), started=dict(end=FORK - 0x100, tli=1))
        events[-1] = dict(events[-1], observation=future)
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", events, wait=True, replaced=True),
                         dict(check="declaration-revision", stage="initial"))

    def test_a_started_position_outside_the_declared_history_ends_the_wait_before_it_starts(self):
        events = self.until("preliminary", wait=True)
        outside = dict(events[-1]["observation"], started=dict(end=END, tli=3))
        events[-1] = dict(events[-1], observation=outside)
        self.assertEqual(self.decide("HISTORY_UNKNOWN", events, wait=True),
                         dict(check="wait-eligibility", stage="initial", client="HISTORY_UNKNOWN"))

    def test_a_replaced_declaration_before_the_wait(self):
        events = self.until("preliminary", wait=True)
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", events, wait=True, replaced=True),
                         dict(check="declaration-revision", stage="initial"))

    def test_the_wait_itself(self):
        for status, outcome in (("timeout", "TIMEOUT"), ("not in recovery", "TOPOLOGY_CHANGED"),
                                ("other", "HISTORY_UNKNOWN")):
            with self.subTest(status=status):
                events = self.until("wait_finished", wait=True, status=status)
                self.assertEqual(self.decide(outcome, events, wait=True),
                                 dict(check="wait", stage="wait", status=status))
        events = self.until("wait_finished", wait=True)
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", events, wait=True, replaced=True),
                         dict(check="declaration-revision", stage="wait"))
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", events, wait=True), dict(check=audit.UNNAMED, stage="wait"))

    def test_the_verdicts_after_the_wait(self):
        events = self.until("replay", wait=True, stage="after_wait", local_outcome="HISTORY_UNKNOWN")
        self.assertEqual(self.decide("HISTORY_UNKNOWN", events, wait=True),
                         dict(check="server-validation", stage="after_wait", server="HISTORY_UNKNOWN"))
        elsewhere = dict(events[-1]["observation"], endpoint="undeclared")
        events[-1] = dict(events[-1], observation=elsewhere, local_outcome="COVERED")
        self.assertEqual(self.decide("AUTHORITY_UNKNOWN", events, wait=True),
                         dict(check="node-eligibility", stage="after_wait", client="AUTHORITY_UNKNOWN"))
        below = dict(events[-1]["observation"], endpoint="reader", completed=dict(end=END - 8, tli=2))
        events[-1] = dict(events[-1], observation=below)
        self.assertEqual(self.decide("BEHIND", events, wait=True),
                         dict(check="client-coverage", stage="after_wait", client="BEHIND"))

    def test_the_snapshot_phases(self):
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", self.until("pre_snapshot"), replaced=True),
                         dict(check="declaration-revision", stage="pre_snapshot"))
        self.assertEqual(self.decide("UNSUPPORTED", self.until("pre_snapshot")),
                         dict(check="snapshot", stage="pre_snapshot"))
        self.assertEqual(self.decide("HISTORY_UNKNOWN", self.until("transaction_open")),
                         dict(check="snapshot", stage="transaction_open"))
        self.assertEqual(self.decide("UNSUPPORTED", self.until("application_snapshot")),
                         dict(check="snapshot", stage="application_snapshot"))
        self.assertEqual(self.decide("DIVERGED", self.until("transaction_open"))["check"], audit.UNNAMED)
        # Only the checks before the snapshot read the declaration again.
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", self.until("transaction_open"), replaced=True),
                         dict(check="session-binding", stage="transaction_open"))
        self.assertEqual(self.decide("TIMEOUT", self.until("application_snapshot")),
                         dict(check="deadline", stage="application_snapshot"))

    def test_the_release(self):
        events = self.cycle()
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", events, replaced=True),
                         dict(check="declaration-revision", stage="release"))
        other_backend = dict(events[-1]["observation"], backend=READER_BACKEND + 1)
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", events[:-1] + [dict(events[-1], observation=other_backend)]),
                         dict(check="client-release", stage="release", client="TOPOLOGY_CHANGED"))
        self.assertEqual(self.decide("HISTORY_UNKNOWN", events[:-1] + [dict(events[-1], local_outcome="DIVERGED")]),
                         dict(check="server-validation", stage="release", server="DIVERGED"))
        self.assertEqual(self.decide("HISTORY_UNKNOWN", events), dict(check="result", stage="release"))
        self.assertEqual(self.decide("TOPOLOGY_CHANGED", events), dict(check="session-binding", stage="release"))
        self.assertEqual(self.decide("BEHIND", events), dict(check=audit.UNNAMED, stage="release"))

    def test_a_released_read_without_one_first_verdict_is_not_named(self):
        events = [event for event in self.cycle() if event["phase"] != "preliminary"]
        self.assertEqual(self.decide("SATISFIED", events), dict(check=audit.UNNAMED, stage=None))

    def test_a_release_without_one_observation_before_the_snapshot_is_not_named(self):
        events = [event for event in self.cycle() if event["phase"] != "pre_snapshot"]
        self.assertEqual(self.decide("HISTORY_UNKNOWN", events), dict(check=audit.UNNAMED, stage="release"))

    def test_an_unknown_last_phase_is_not_named(self):
        self.assertEqual(self.decide("HISTORY_UNKNOWN", self.until("before_release")),
                         dict(check=audit.UNNAMED, stage="before_release"))


if __name__ == "__main__":
    unittest.main()
