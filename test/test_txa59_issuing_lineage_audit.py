"""The issuing-lineage audit (TXA-59).

The audit decides from WAL content and heap state whether a node holds the commit of a
dependency, names the check that refused a read and reports a SATISFIED read whose node
does not hold the commit.  These tests need no server: the evidence of a run is generated
by following the seeded schedule on a small model of the writers and their standbys.
"""

import contextlib
import copy
import io
import itertools
import json
import sys
import tempfile
import unittest
from hashlib import sha256
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))

import audit_issuing_lineage as audit
from issuing_lineage_schedule import GROUPS, SEEDS, SENSITIVITY, PRELOADED, plan
from lineage import Authority, History, ancestry_digest, parse_exact_token

SYSTEM, DATABASE = 7400000000000000059, 5
SEGMENT = 1 << 20
LOW = 0xFFFFFFFF
READER_BACKEND, OBSERVER_BACKEND = 4242, 99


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
        return [[key, self.heap[key]]] if key in self.heap else []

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
                receiver_tli=history["tli"], recovery=True, backend=backend, unsupported=False)


def observed(entry, history, stage, end, local="COVERED"):
    return [dict(phase="before_history", stage=stage),
            dict(phase="replay", stage=stage, observation=seen(entry, history, end), local_outcome=local)]


def released(entry, history, anchor, replayed, rows):
    """The phases that the client traces for a read it releases."""
    events = []
    if entry["wait"]:
        behind = anchor.end - 0x20
        events += observed(entry, history, "initial", behind, "BEHIND")
        events += [dict(phase="preliminary", verdict="BEHIND", observation=seen(entry, history, behind)),
                   dict(phase="wait_finished", status="success")]
        events += observed(entry, history, "after_wait", replayed)
    else:
        events += observed(entry, history, "initial", replayed)
        events.append(dict(phase="preliminary", verdict="COVERED", observation=seen(entry, history, replayed)))
    events += [dict(phase="pre_snapshot", observation=seen(entry, history, replayed)),
               dict(phase="transaction_open", isolation=entry["isolation"]),
               dict(phase="application_snapshot", isolation=entry["isolation"], snapshot="760:760:",
                    stamp="2026-12-26T18:00:00+00:00", key=entry["key"], rows=rows),
               dict(phase="before_release")]
    return events + observed(entry, history, "release", replayed)


def refused_at_coverage(verdict):
    """An answer of the client that refuses with its own first verdict, before any snapshot."""
    def answer(entry, events):
        first = next(index for index, event in enumerate(events) if event["phase"] == "preliminary")
        return verdict, events[:first] + [dict(events[first], verdict=verdict)]
    return answer


class Group:
    """The evidence that one group of a run saves, generated by following its schedule on the model."""

    def __init__(self, group, seed, source_hash, answers=None):
        self.group, self.seed, self.answers = group, seed, answers or {}
        self.schedule = plan(SENSITIVITY, group, seed)
        self.files, self.writes, self.clusters, self.standbys = {}, {}, {}, {}
        self.ticks = itertools.count(1_000_000, 1000)
        self.save("build", dict(version="postgres (PostgreSQL) 19.0", mode="stock", postgres_sha256="aa" * 32,
                                extension_sha256="bb" * 32, source_manifest_sha256=source_hash, configure=""))
        self.save("schedule", dict(step=SENSITIVITY, group=group, seed=seed, plan=self.schedule))
        getattr(self, group)()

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

    def declare(self, writer, readers=()):
        cluster = self.clusters[writer]
        document = dict(format=1, system=SYSTEM, database="postgres", database_oid=DATABASE,
                        timeline=cluster.timeline, history=cluster.history_text(), writer=writer,
                        readers=list(readers), endpoints={})
        begun = self.now()
        digest = sha256(json.dumps(document, sort_keys=True).encode()).hexdigest()
        self.declared = dict(begun_ns=begun, at_ns=self.now(), writer=writer, readers=list(readers),
                             revision=[64768, 131, 640, begun, begun, digest], document=document)
        self.save("declarations", self.declared)

    def preload(self, writer):
        for entry in self.schedule["reads"]:
            if entry["operation"] == "update":
                self.clusters[writer].heap[entry["key"]] = PRELOADED

    def capture(self, entry):
        writer, request, key = entry["issuer"], entry["request"], entry["key"]
        cluster = self.clusters[writer]
        begun, before, heap_start, xid = self.now(), cluster.row(key), cluster.position, cluster.xid
        start, end = heap_start + 0x48, heap_start + 0x70
        record = dict(start=start, end=end, xid=xid, manager="Transaction", kind="COMMIT",
                      commit_time_us=820_000_000_000_000 + self.now())
        cluster.wal[start], cluster.heap[key], cluster.position, cluster.xid = record, entry["value"], end, xid + 1
        token = (f"TXA1:v2:exact:{SYSTEM}:{DATABASE}:{cluster.timeline}:{xid}:{lsn_text(start)}:{lsn_text(end)}:"
                 f"{record['commit_time_us']}:{ancestry_digest(cluster.forks)}:{request}")
        self.writes[request] = dict(
            request=request, token=token, key=key, operation=entry["operation"], value=entry["value"],
            before=before, after=cluster.row(key), returned=[key, entry["value"], "(0,1)"], relation=16400,
            writer=writer, backend=7, origin=cluster.history(), system=SYSTEM, database=DATABASE,
            commit=dict(outcome="VERIFIED", observed=dict(record), differences=[], sqlstate=None),
            heap=[dict(operation=entry["operation"], ctid="(0,1)", start=heap_start, end=start, xid=xid)],
            begun_ns=begun, captured_ns=self.now(), observed_ns=self.now())
        self.save("app-writes", self.writes[request])

    def siblings(self):
        original = self.clusters["original"] = Cluster()
        self.declare("original")
        self.preload("original")
        self.capture(self.schedule["shared"])
        self.clusters = {"designated": original.promoted(), "other-branch": original.promoted()}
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
        self.clusters = {"restored": restored}
        self.follow({"restored-reader": "restored"})

    def identity(self, node):
        cluster = self.clusters[node]
        return dict(node=node, system=SYSTEM, database=DATABASE, timeline=cluster.timeline,
                    history=cluster.history_text())

    def follow(self, standbys):
        """Record the standbys and the equal histories, then run the schedule."""
        self.standbys = standbys
        for name, upstream in standbys.items():
            self.save("nodes", dict(role="standby", target=name, upstream=upstream, port=27003, archive=None))
        first, second = self.schedule["equal"]
        known = getattr(self, "identities", None) or [self.identity(first)]
        self.save("equal-history", dict(histories=[*known, self.identity(second)]))
        own = {}
        for name, upstream in standbys.items():
            own.setdefault(upstream, []).append(name)
        for entry in self.schedule["reads"]:
            if entry["request"] not in self.writes:
                self.declare(entry["issuer"], own[entry["issuer"]])
                self.capture(entry)
            readers = own[entry["writer"]]
            self.declare(entry["writer"], readers if entry["reader"] in readers else [*readers, entry["reader"]])
            self.protected_read(entry)

    def protected_read(self, entry):
        write = self.writes[entry["request"]]
        anchor = parse_exact_token(write["token"])
        source = self.clusters[entry["replays"]]
        history = source.history()
        replayed = max(source.position, anchor.end) + 0x1000
        rows = source.row(entry["key"])
        outcome, events = "SATISFIED", released(entry, history, anchor, replayed, rows)
        answer = self.answers.get(entry["family"])
        if answer is not None:
            outcome, events = answer(entry, events)
        held = any(event["phase"] == "application_snapshot" for event in events)
        waited = any(event["phase"] == "wait_finished" for event in events)
        initial = anchor.end - 0x20 if entry["wait"] else replayed
        started = self.now()
        self.save("app-reads", dict(
            case=entry["case"], token=write["token"], request=entry["request"], key=entry["key"], expected=None,
            isolation=entry["isolation"], wait_ms=15000 if entry["wait"] else None, reader=entry["reader"],
            reader_port=27003, backend=READER_BACKEND, held_transaction=False, transaction_status_before=0,
            authority=dict(system=SYSTEM, database=DATABASE, history=self.clusters[entry["writer"]].history(),
                           writer=entry["writer"]),
            policy_before=self.declared["revision"], policy_after=self.declared["revision"],
            write_cutoff_ns=started, write_requests=[entry["request"]],
            observations=dict(initial=seen(entry, history, initial, backend=OBSERVER_BACKEND),
                              final=seen(entry, history, replayed, backend=OBSERVER_BACKEND)),
            record_checks={entry["request"]: source.decoded(anchor)} if held else {},
            events=events, timing=[], started_ns=self.now(), finished_ns=self.now(), outcome=outcome,
            rows=rows if outcome == "SATISFIED" else None, revision=None, validity=None))
        nodes = dict(self.clusters, **{name: self.clusters[upstream] for name, upstream in self.standbys.items()})
        self.save("lineage-observations", dict(
            case=entry["case"], request=entry["request"], same_issuer=True, resumed_in_wait=waited,
            nodes={name: dict(recovery=name in self.standbys, position=max(cluster.position, anchor.end) + 0x1000,
                              record=cluster.decoded(anchor), row=cluster.row(entry["key"]),
                              xact="committed" if any(record["xid"] == anchor.xid & LOW
                                                      for record in cluster.wal.values()) else None)
                   for name, cluster in nodes.items()},
            at_ns=self.now()))


class Evidence:
    """A run directory with its source manifest, built in a temporary directory."""

    def __init__(self, directory, *, seeds=SEEDS, answers=None, change=None):
        self.root, self.manifest = Path(directory) / "run", Path(directory) / "source.sha256"
        self.manifest.write_text("0" * 64 + "  lab/audit_issuing_lineage.py\n")
        source_hash = sha256(self.manifest.read_bytes()).hexdigest()
        self.result = dict(result="COMPLETE", step=SENSITIVITY, seeds=list(seeds),
                           source_manifest_sha256=source_hash, groups=[])
        for seed in seeds:
            for name in GROUPS[SENSITIVITY]:
                group = Group(name, seed, source_hash, answers)
                if change is not None:
                    change(group)
                group.write(self.root / str(seed) / name)
                self.result["groups"].append(dict(seed=seed, group=name, cleanup="complete"))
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
                                         by_input={"2": each, "3": each}))
        second = reads(self.report, equal_history=2)
        self.assertEqual({(row["authoritative"], row["on_read_node"]) for row in second}, {(True, False)})
        third = reads(self.report, equal_history=3)
        self.assertEqual({(row["authoritative"], row["on_read_node"]) for row in third}, {(False, False)})

    def test_a_position_would_have_accepted_every_read_without_its_commit(self):
        baselines = self.report["baselines"]
        self.assertEqual(baselines["without_commit"], 12 * len(SEEDS))
        self.assertEqual(baselines["position_accepts"], 12 * len(SEEDS))


class RefusalTests(unittest.TestCase):
    def test_a_refused_sibling_dependency_passes_and_the_check_is_named(self):
        status, report = audited(answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})
        self.assertEqual((status, report["result"]), (0, "PASS"))
        self.assertEqual((report["false_satisfied"], report["refused"]), (0, 4 * len(SEEDS)))
        self.assertEqual(report["deciding_checks"], {"client-coverage": 4 * len(SEEDS)})
        for row in reads(report, family="sibling-branch"):
            self.assertEqual((row["verdict"], row["rows"]), ("refused", None))
            self.assertEqual(row["decided"],
                             dict(check="client-coverage", stage="initial", client="AUTHORITY_UNKNOWN"))
        # The witnesses stay released without their commit and change nothing.
        self.assertEqual(report["limitation_witnesses"]["satisfied_without_commit"], 8 * len(SEEDS))

    def test_refused_witnesses_are_counted_and_do_not_pass_or_fail(self):
        answers = {family: refused_at_coverage("AUTHORITY_UNKNOWN")
                   for family in ("sibling-branch", "sibling-reader", "snapshot-restore")}
        status, report = audited(answers=answers)
        self.assertEqual((status, report["result"]), (0, "PASS"))
        self.assertEqual(report["limitation_witnesses"]["refused"], 8 * len(SEEDS))
        self.assertEqual(report["limitation_witnesses"]["satisfied_without_commit"], 0)
        self.assertEqual(report["deciding_checks"], {"client-coverage": 12 * len(SEEDS)})

    def test_a_refused_control_fails(self):
        answers = {"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN"),
                   "new-branch": refused_at_coverage("AUTHORITY_UNKNOWN")}
        status, report = audited(answers=answers)
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertEqual((report["eligible_refusals"], report["false_satisfied"]), (4 * len(SEEDS), 0))

    def test_a_diverged_control_is_a_false_diverged(self):
        answers = {"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN"),
                   "inherited": refused_at_coverage("DIVERGED")}
        status, report = audited(answers=answers)
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertEqual(report["false_diverged"], 2 * len(SEEDS))
        self.assertEqual({row["verdict"] for row in reads(report, family="inherited")}, {"false DIVERGED"})

    def test_a_diverged_sibling_dependency_is_a_refusal(self):
        status, report = audited(answers={"sibling-branch": refused_at_coverage("DIVERGED")})
        self.assertEqual((status, report["false_diverged"], report["refused"]), (0, 0, 4 * len(SEEDS)))

    def test_a_refusal_that_the_trace_does_not_explain_blocks(self):
        def unexplained(entry, events):
            return "BEHIND", events[:3]

        status, report = audited(answers={"sibling-branch": unexplained})
        self.assertEqual((status, report["result"]), (2, "BLOCKED"))
        self.assertTrue(any("which check decided" in gap for gap in report["gaps"]))

    def test_rows_released_with_a_refusal_fail(self):
        def leak(group):
            for case in group.cases("sibling-branch"):
                group.read(case)["rows"] = []

        status, report = audited(answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")}, change=leak)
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
                read, observation = group.read(case), group.observation(case)
                before = group.writes[read["request"]]["before"]
                gone = dict(outcome="WAL_UNKNOWN", observed=None, differences=[], sqlstate="58P01")
                read["rows"] = before
                read["record_checks"][read["request"]] = gone
                next(event for event in read["events"] if event["phase"] == "application_snapshot")["rows"] = before
                observation["nodes"]["reader"].update(record=gone, row=before)

        status, report = audited(change=lose, answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})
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

        status, report = audited(change=exclude, answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})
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

        report = self.blocked(other_object, "did not issue",
                              answers={"sibling-branch": refused_at_coverage("INVALID_TOKEN")})
        self.assertEqual(report["false_satisfied"], 0)

    def test_a_false_satisfied_elsewhere_outranks_a_gap(self):
        def other_object(group):
            for case in group.cases("sibling-branch")[:1]:
                group.observation(case)["same_issuer"] = False

        status, report = audited(change=other_object)
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertEqual(report["false_satisfied"], 3 * len(SEEDS))
        self.assertEqual(len(report["gaps"]), len(SEEDS))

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
                     answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})

    def test_a_missing_read_blocks(self):
        def drop(group):
            group.files["app-reads"].pop()

        self.blocked(drop, "reads differ from the schedule",
                     answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})

    def test_a_waiting_read_that_was_released_without_a_wait_blocks(self):
        def skip_wait(group):
            for case in group.cases("new-branch"):
                read = group.read(case)
                read["events"] = [event for event in read["events"] if event["phase"] != "wait_finished"]

        self.blocked(skip_wait, "did not wait for replay",
                     answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})

    def test_replay_that_had_not_passed_the_dependency_blocks(self):
        def behind(group):
            for case in group.cases("inherited"):
                group.read(case)["observations"]["initial"]["completed"]["end"] = 1

        self.blocked(behind, "replay had not passed",
                     answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})

    def test_a_node_observed_before_it_passed_the_dependency_blocks(self):
        for role, family in (("reader", "sibling-reader"), ("writer", "sibling-branch")):
            def early(group, role=role, family=family):
                for entry in group.schedule["reads"]:
                    if entry["family"] == family:
                        end = parse_exact_token(group.read(entry["case"])["token"]).end
                        group.observation(entry["case"])["nodes"][entry[role]]["position"] = end - 8

            with self.subTest(role=role):
                self.blocked(early, "before it had passed the dependency",
                             answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})

    def test_a_dependency_issued_under_another_designation_blocks(self):
        def undeclared(group):
            for declaration in group.files["declarations"]:
                if declaration["writer"] == "other-branch":
                    declaration["writer"] = "designated"

        self.blocked(undeclared, "designated writer of its declaration",
                     answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})

    def test_a_declaration_replaced_during_the_read_blocks(self):
        def replaced(group):
            for case in group.cases("sibling-branch")[:1]:
                group.read(case)["policy_after"] = [0, 0, 0, 0, 0, "00" * 32]

        self.blocked(replaced, "declaration at the read",
                     answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})

    def test_histories_that_are_not_recorded_as_equal_block(self):
        def differ(group):
            group.files["equal-history"][0]["histories"][1]["history"] += "#"

        self.blocked(differ, "histories are not recorded as equal",
                     answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})

    def test_a_read_node_that_replays_another_writer_than_scheduled_blocks(self):
        def rewire(group):
            for node in group.files["nodes"]:
                if node["target"] == "sibling-reader":
                    node["upstream"] = "designated"

        self.blocked(rewire, "differs from the schedule",
                     answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})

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
                     answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})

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

        self.blocked(rebuilt, "build identity", answers={"sibling-branch": refused_at_coverage("AUTHORITY_UNKNOWN")})

    def test_one_seed_is_audited_as_recorded(self):
        status, report = audited(seeds=(7,))
        self.assertEqual((status, report["seeds"], report["false_satisfied"]), (1, [7], 4))


FORK = 3 * SEGMENT + 0x70
HISTORY = dict(tli=2, forks=[[1, FORK]])
AUTHORITY = Authority(SYSTEM, DATABASE, History(2, ((1, FORK),)), frozenset({"reader"}))
ENTRY = dict(reader="reader", isolation="read committed", key=5, wait=False)
START, END = FORK + 0x1048, FORK + 0x1070
TOKEN = (f"TXA1:v2:exact:{SYSTEM}:{DATABASE}:2:761:{lsn_text(START)}:{lsn_text(END)}:820000000001000000:"
         f"{ancestry_digest(((1, FORK),))}:dependency")
ANCHOR = parse_exact_token(TOKEN)
REVISION = [64768, 131, 640, 1, 1, "ab" * 32]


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

    def test_refusals_before_the_first_observation(self):
        for outcome, check in (("INVALID_TOKEN", "dependency"), ("UNSUPPORTED", "request"),
                               ("AUTHORITY_UNKNOWN", "declaration"), ("TOPOLOGY_CHANGED", "declaration"),
                               ("CLUSTER_MISMATCH", "declaration"), ("HISTORY_UNKNOWN", "session-error"),
                               ("TIMEOUT", "deadline"), ("BEHIND", audit.UNNAMED)):
            with self.subTest(outcome=outcome):
                self.assertEqual(self.decide(outcome, []), dict(check=check, stage="admission"))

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
                         dict(check="client-coverage", stage="after_wait", client="AUTHORITY_UNKNOWN"))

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

    def test_an_unknown_last_phase_is_not_named(self):
        self.assertEqual(self.decide("HISTORY_UNKNOWN", self.until("before_release")),
                         dict(check=audit.UNNAMED, stage="before_release"))


if __name__ == "__main__":
    unittest.main()
