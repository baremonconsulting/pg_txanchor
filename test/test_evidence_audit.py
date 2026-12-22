"""Exercise the audit on bounded synthetic evidence, without starting a server."""

import contextlib
import gzip
import hashlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))
import audit_lineage as audit


class EvidenceAuditTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name)

    def write_rows(self, name, records):
        (self.path / f"{name}.jsonl").write_text(
            "".join(json.dumps(record) + "\n" for record in records))

    def verdict(self, action):
        def verify():
            action()
            return {"result": "PASS"}

        with contextlib.redirect_stdout(io.StringIO()) as output:
            status = audit.audit_command(verify)
        return status, json.loads(output.getvalue())["result"]

    def test_missing_and_duplicate_observations_have_distinct_verdicts(self):
        self.assertEqual(self.verdict(lambda: audit.rows(self.path, "oracle")), (2, "BLOCKED"))
        self.write_rows("oracle", [{"request": "test"}, {"request": "test"}])
        self.assertEqual(self.verdict(lambda: audit.keyed(audit.rows(self.path, "oracle"), "request")),
                         (1, "FAIL"))

    def test_public_summary_omits_private_diagnostics(self):
        self.assertEqual(audit.public_summary({"result": "BLOCKED", "reason": "private detail"}),
                         {"result": "BLOCKED"})
        report = dict(result="PASS", seeds=[1], independent_writer_systems=1, runs_per_core_case=1,
                      controls_runs=1, false_satisfied=0, false_diverged=0, eligible_refusals=0,
                      outcome_mismatches=0, known_limitation_witnesses=0, outcomes={"SATISFIED": 1, "BEHIND": 1},
                      evidence_checks={"T12_wal_proofs": 1})
        self.assertEqual(audit.public_summary(report), report)
        report["outcomes"]["unexpected detail"] = 1
        self.assertEqual(self.verdict(lambda: audit.public_summary(report)), (1, "FAIL"))

    def test_partial_matrix_distinguishes_duplicate_or_failed_seed(self):
        summary = self.path / "run-summary.json"
        for records, wanted in (([{"seed": 1, "result": "PASS"}], (2, "BLOCKED")),
                                ([{"seed": 1, "result": "PASS"}] * 2, (1, "FAIL")),
                                ([{"seed": 1, "result": "FAIL"}], (1, "FAIL"))):
            summary.write_text(json.dumps(records))
            self.assertEqual(self.verdict(lambda: audit.audit(self.path)), wanted)

    def fork_fixture(self):
        size = 1 << 20
        start, end = size + 0x100, size + 0x140
        origin = audit.wal_segment_name(1, start, size)
        child = audit.wal_segment_name(2, start, size)
        raw = bytearray(size)
        raw[0x100:0x140] = b"A" * 64
        raw[0x140] = 1
        clipped = raw[:0x140] + bytearray(size - 0x140)
        promoted = clipped[:]
        promoted[0x140] = 2
        proof_dir = self.path / "private-wal"
        proof_dir.mkdir()
        segments, inventory = {}, []
        for role, archive, timeline, name, data in (
            ("origin", "old-wal", 1, origin, raw),
            ("prefix", "parent-prefix", 1, origin, clipped),
            ("child", "authority-archive", 2, child, promoted),
        ):
            (proof_dir / f"{role}.wal.gz").write_bytes(gzip.compress(data, mtime=0))
            digest = hashlib.sha256(data).hexdigest()
            through = "0/100140" if role == "prefix" else "0/100180"
            segments[role] = dict(archive=archive, segment=name, through=through, sha256=digest)
            inventory.append(dict(archive=archive, timeline=timeline,
                                  node="authority-writer" if role == "child" else "old-writer",
                                  through=through,
                                  files=[[name, digest]]))
        self.write_rows("wal-copies", inventory)
        self.write_rows("fork-bytes", [dict(origin_segment=origin, child_segment=child, authority="authority-writer",
                        start="0/100100", end="0/100140", segments=segments,
                        bytes_sha256=hashlib.sha256(raw[0x100:0x140]).hexdigest())])
        for timeline in (1, 2):
            (self.path / f"T12-waldump-tli{timeline}.log").write_text(
                "rmgr: Transaction len (rec/tot): 64/64, tx: 42, lsn: 0/00100100, "
                "prev 0/00100080, desc: COMMIT 2026-01-01 00:00:00.000000 UTC\n")
        authority = dict(system=1, database=5, history=dict(tli=2, forks=[[1, end]]), endpoints=[100])
        self.write_rows("authority", [dict(system=1, database=5, timeline=2, forks=[[1, end]],
                                         eligible=[100], writer="authority-writer")])
        views = {name: dict(target="reader", authority=authority, snapshot_time=stamp,
                            before=dict(completed=dict(end=0x100180)))
                 for name, stamp in (("T11", "first"), ("T12", "second"))}
        wal = {"test": {"top": 42, "commit": ["0/100100", "0/100140"],
                        "commit_time_us": audit.wal_commit_time_us("2026-01-01 00:00:00+00")}}
        return views, wal, {"test"}, {"fork": "0/100140", "last_watermark": "0/100180"}, {"wal_segment_size": size}

    def test_independent_segment_proof_accepts_complete_evidence(self):
        fixture = self.fork_fixture()
        self.assertEqual(self.verdict(lambda: audit.check_fork_provenance(self.path, *fixture)), (0, "PASS"))

    def test_missing_segment_proof_is_blocked(self):
        fixture = self.fork_fixture()
        (self.path / "private-wal/child.wal.gz").unlink()
        self.assertEqual(self.verdict(lambda: audit.check_fork_provenance(self.path, *fixture)), (2, "BLOCKED"))

    def test_inconsistent_segment_is_rejected(self):
        fixture = self.fork_fixture()
        (self.path / "private-wal/child.wal.gz").write_bytes(gzip.compress(b"x" * (1 << 20)))
        self.assertEqual(self.verdict(lambda: audit.check_fork_provenance(self.path, *fixture)), (1, "FAIL"))

    def test_duplicate_archive_seal_is_rejected(self):
        fixture = self.fork_fixture()
        inventory = audit.rows(self.path, "wal-copies")
        self.write_rows("wal-copies", inventory + [inventory[0]])
        self.assertEqual(self.verdict(lambda: audit.check_fork_provenance(self.path, *fixture)), (1, "FAIL"))

    def test_separate_observation_is_required(self):
        fixture = self.fork_fixture()
        fixture[0]["T12"]["snapshot_time"] = fixture[0]["T11"]["snapshot_time"]
        self.assertEqual(self.verdict(lambda: audit.check_fork_provenance(self.path, *fixture)), (1, "FAIL"))

    def test_missing_database_startup_log_is_blocked(self):
        self.write_rows("rejoin", [{"case": "T23", "startup": "started",
                                   "startup_log": "rejoin-control.log", "startup_log_sha256": "0" * 64,
                                   "witness": "database system is ready to accept read-only connections"}])
        self.assertEqual(self.verdict(lambda: audit.check_rejoin(self.path, {}, {})), (2, "BLOCKED"))

    def test_startup_log_is_checked_against_the_receipt(self):
        witness = "database system is ready to accept read-only connections"
        log = self.path / "rejoin-control.log"
        log.write_text(witness + "\n")
        self.write_rows("rejoin", [{"case": "T23", "startup": "started", "target": "rejoin-control",
                                   "endpoint": 1234, "startup_log": log.name, "startup_log_sha256":
                                   hashlib.sha256(log.read_bytes()).hexdigest(), "witness": witness}])
        views = {}
        for case, unsupported, designated in (("T23", True, False), ("T23-undesignated", False, False),
                                               ("T23-designated", False, True)):
            observation = {"unsupported": unsupported, "endpoint": 1234,
                           "completed": {"tli": 1, "end": 0x200}}
            views[case] = {"target": "rejoin-control", "before": observation, "after": observation,
                           "authority": {"endpoints": [1234] if designated else []}}
        self.assertEqual(self.verdict(lambda: audit.check_rejoin(self.path, views, {"fork": "0/100"})),
                         (0, "PASS"))
        log.write_text(witness + "\nchanged\n")
        self.assertEqual(self.verdict(lambda: audit.check_rejoin(self.path, views, {"fork": "0/100"})),
                         (1, "FAIL"))

    def test_missing_debugger_log_is_blocked(self):
        self.write_rows("debugger", [{"label": name} for name in ("T14", "T35")])
        self.write_rows("debugger-result", [{"label": name} for name in ("T14", "T35")])
        self.assertEqual(self.verdict(lambda: audit.check_debugger_logs(self.path, {}, {})), (2, "BLOCKED"))

    def test_debugger_logs_are_tied_to_the_recorded_observations(self):
        attached, finished = [], []
        for label, pid, field, target, line, end, pointer in (
            ("T14", 100, "lastReplayedEndRecPtr", "cascade", 10, "0/140", "0/100"),
            ("T35", 200, "replayEndRecPtr", "standby", 20, "0/120", "0/120"),
        ):
            log = self.path / f"gdb-{label}.log"
            log.write_text(f"Breakpoint at xlogrecovery.c:{line}\nReached approved replay breakpoint\n"
                           f"[Inferior 1 (process {pid}) detached]\n")
            attached.append(dict(label=label, pid=pid, field=field, node=target, line=line,
                                 end=end, pointer=pointer))
            finished.append(dict(label=label, pid=pid, reached=True, exit_code=0,
                                 log_sha256=hashlib.sha256(log.read_bytes()).hexdigest()))
        self.write_rows("debugger", attached)
        self.write_rows("debugger-result", finished)
        self.write_rows("T14-gate", [{"switch_start": "0/110", "switch_end": "0/140",
                                     "kind": "END_OF_RECOVERY", "sender_port": 1234,
                                     "completed": 1, "started": 1, "received": 2}])
        self.write_rows("nodes", [{"role": "standby", "target": "relay", "port": 1234}])
        self.write_rows("T35-gate", [{"fork": "0/100", "marker": "test", "completed_tli": 1,
                                      "completed": "0/100", "started_tli": 1, "started": "0/120"}])
        views = {"T11": {"target": "relay", "after": {"endpoint": 1234}},
                 "T14-before-switch": {"target": "cascade", "after": {"completed": {"tli": 1},
                                                                     "started": {"tli": 1}, "receiver_tli": 2}},
                 "T35-race": {"target": "standby", "marker": "test",
                 "after": {"started": {"tli": 1, "end": 0x120}, "completed": {"tli": 1, "end": 0x100}}}}
        cut = {"fork": "0/100", "marker": ["0/100", "0/120"]}
        self.assertEqual(self.verdict(lambda: audit.check_debugger_logs(self.path, views, cut)), (0, "PASS"))
        (self.path / "gdb-T35.log").write_text("unrelated observation\n")
        self.assertEqual(self.verdict(lambda: audit.check_debugger_logs(self.path, views, cut)), (1, "FAIL"))


if __name__ == "__main__":
    unittest.main()
