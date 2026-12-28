"""Run the PostgreSQL 19 lineage scenarios through the TXA v2 direct client."""

import argparse
import hashlib
import json
import random
import time
import traceback
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import asdict
from pathlib import Path
from threading import Event

from capture_boundaries import Geometry, aligned_commit, pad_to, sample
from capture_oracle import Evidence, INSERT_SQL, LOW_XID, Lab, lsn, lsn_text, need_oracle, query, require, settle_catalogs, value
from direct_client import ReadResult
from direct_fixture import ProtocolFixture, decided
from lineage import Point
from lineage_lab import PORTS_PER_SEED, observe
from outcomes import Refusal
from verify_candidate import substitute_history
from verify_lineage import check_loopback_ports, prune_completed_fixture, run_scenario, verify_completed_fixture


WRITERS = 2


class ForkCalibration(Lab):
    def verify(self, connection, _attempts, start, end):
        # The receipt-table scan can emit PRUNE_ON_ACCESS WAL. Use WAL alone
        # while placing the fork, then verify the full tracked cohort afterwards.
        return self.records(connection, start, end)


class CandidateFixture(ProtocolFixture):
    # The SQL driver of the lineage scenarios captures the tokens.
    unbound_tokens = True

    def __init__(self, path, evidence, port, seed):
        super().__init__(path, evidence, port)
        self.verify_records = True
        self.seed = seed
        self.authority_writers = {}
        self.candidate_cases = Counter()
        self.candidate_outcomes = Counter()
        self.placement = None

    @staticmethod
    def _lineage(authority):
        return authority.system, authority.database, authority.history

    def authority(self, writer, readers):
        authority = super().authority(writer, readers)
        self.authority_writers.setdefault(self._lineage(authority), writer)
        return authority

    def init_writer(self, name):
        writer = super().init_writer(name)
        if name == "old-writer":
            with writer.connection() as conn:
                query(conn, "CREATE TABLE txa7_write_load (id int PRIMARY KEY, writes int NOT NULL)")
                query(conn, "INSERT INTO txa7_write_load VALUES (0, 0), (1, 0)")
                settle_catalogs(conn)
        return writer

    @contextmanager
    def write_load(self, writer):
        """Keep two independent sessions writing the same keys during capture."""
        stop = Event()
        started = [Event() for _ in range(WRITERS)]

        def churn(worker):
            commits = []
            with writer.connection() as conn:
                while not stop.is_set():
                    query(conn, "UPDATE txa7_write_load SET writes=writes+1 WHERE id=%s", len(commits) % 2)
                    commits.append(time.monotonic_ns())
                    started[worker].set()
            return commits

        with ThreadPoolExecutor(max_workers=WRITERS) as pool:
            jobs = [pool.submit(churn, worker) for worker in range(WRITERS)]
            try:
                require(all(event.wait(10) for event in started), "concurrent writers did not start")
                start = time.monotonic_ns()
                yield
            finally:
                end = time.monotonic_ns()
                stop.set()
            counts = [sum(start <= stamp <= end for stamp in job.result()) for job in jobs]
        require(all(counts), "capture did not overlap an independent COMMIT on both writer sessions")
        self.evidence.save("concurrent-writers", dict(commits_during_common_capture=counts))

    def capture_fork(self, lab, writer, observer):
        """Place the chosen parent fork on a page boundary or near a segment boundary."""
        geometry = Geometry(lab)
        mode = self.seed % 3
        if mode == 0:
            calibration_evidence = self.evidence.path / "fork-calibration"
            calibration_evidence.mkdir()
            fork_lab = ForkCalibration(Evidence(calibration_evidence), lab.data_dir,
                                       lab.port, lab.database)
            counter = iter(range(32))
            calibration = sample(fork_lab, writer, observer, geometry, counter, False)
            anchor, wal = aligned_commit(fork_lab, writer, observer, geometry, counter, 128,
                                         calibration, "T12a", False)
            anchor.case = "common"
            self.evidence.save("attempts", asdict(anchor))
            boundary = lsn(wal[1])
            self.placement = dict(case="page-end", boundary=boundary)
            # At a page end the insertion pointer can already name the next
            # page's data. Recovery stops at the independent COMMIT record end.
            return anchor, boundary
        else:
            here = lsn(value(observer, INSERT_SQL))
            size = geometry.segment_size
            boundary = (here // size + 1) * size
            shift = -1536 if mode == 1 else 256
            while geometry.usable(boundary + shift) - geometry.usable(here) < 128:
                boundary += size
            pad_to(writer, observer, geometry, geometry.usable(boundary + shift), 128)
            before = value(observer, INSERT_SQL)
            anchor = lab.positive(writer, observer, "common", "fork", payload="fork witness")
            wal = lab.records(observer, before, anchor.flush)
            commit, = (record for record in wal
                       if record[4] == "COMMIT" and record[2] == (anchor.top & LOW_XID))
            self.placement = dict(case="segment-before" if mode == 1 else "segment-after",
                                  boundary=boundary)
            return anchor, lsn(commit[1])

    def verify_fork_placement(self, fork):
        kind, boundary = self.placement["case"], self.placement["boundary"]
        end = fork.end
        valid = (end == boundary if kind == "page-end" else
                 0 < boundary - end <= 1536 if kind == "segment-before" else
                 0 < end - boundary <= 2048)
        need_oracle(valid, f"{kind} fork ended at {lsn_text(end)} around {lsn_text(boundary)}")
        self.evidence.save("candidate-fork-placement", dict(case=kind, boundary=boundary,
                                                            start=fork.start, end=end))

    @contextmanager
    def history_override(self, node, authority, directory):
        if directory is None:
            yield
            return
        wal = node.data / "pg_wal"
        path = wal / f"{authority.history.tli:08X}.history"
        replacement = directory / path.name
        self.pause(node)
        try:
            with ExitStack() as stack:
                for timeline, _ in authority.history.forks:
                    parent = wal / f"{timeline:08X}.history"
                    if parent.exists():
                        stack.enter_context(substitute_history(parent))
                raw = replacement.read_bytes() if replacement.is_file() else None
                stack.enter_context(substitute_history(path, raw))
                yield
        finally:
            self.resume(node)

    def reference_read(self, label, node, authority, anchors, expected, *, before, gate,
                       history_dir, unsupported, marker, missing_receipts):
        """Collect the actual client verdict alongside the independent scenario oracle."""
        writer = self.authority_writers[self._lineage(authority)]
        wants = [expected(a) if callable(expected) else expected for a in anchors]
        refused_route = unsupported or all(w == "AUTHORITY_UNKNOWN" for w in wants)
        declaration = self.declare(authority, writer, [] if refused_route else [node])
        declared_readers = json.loads(self.document.read_text())["readers"]
        require(declared_readers == declaration["readers"], "operator reader declaration changed before the case")
        dials = len(self.client.dials)
        gate_observation = None
        gated = False

        def at_gate(session, phase, details):
            nonlocal gate_observation, gated
            if phase == "pre_snapshot" and not gated and gate:
                gate()
                gated = True
                with node.connection() as control:
                    gate_observation = observe(node, control)

        with self.history_override(node, authority, history_dir):
            with ExitStack() as stack:
                refusal = None
                session = None
                try:
                    session = stack.enter_context(self.client.open(node.name))
                except Refusal as error:
                    refusal = ReadResult(error.outcome, reason=error.reason)
                if session:
                    session.handler = at_gate
                    if marker:
                        session.witnesses = [marker.request]
                    conn = session._connection
                    require(not value(conn, "SELECT pg_has_role(current_user, 'pg_read_all_stats', 'member')"),
                            "candidate connection has recovery statistics privileges")
                    require(not value(conn, "SELECT has_function_privilege('pg_control_system()', 'execute')"),
                            "candidate connection has control-file diagnostics privileges")
                    require(session._identity[2] != before.backend, "candidate used the oracle backend")
                outcomes = []
                for i, (anchor, want) in enumerate(zip(anchors, wants, strict=True)):
                    isolation = "repeatable read" if i % 2 else "read committed"
                    token = anchor.token
                    if anchor.watermark:
                        token = token.replace("TXA1:v2:exact:", "TXA1:v2:watermark:", 1)
                        want = "INVALID_TOKEN"
                    if refused_route:
                        want = "AUTHORITY_UNKNOWN"
                    if missing_receipts:
                        # The replacement database has no extension: the negotiation,
                        # the first statement that calls one of its functions, finds no schema.
                        want = "UNSUPPORTED:3F000"
                    trace = []
                    if session:
                        session.trace.clear()
                        answer = session.protected_read(anchor.request, token, isolation=isolation)
                        trace = list(session.trace)
                    else:
                        answer = refusal
                    expect_receipt = (anchor.request, f"op-{anchor.request}", anchor.xid) if want == "SATISFIED" else None
                    item = dict(request=anchor.request, token=token, expected=want,
                                expected_receipt=expect_receipt, isolation=isolation,
                                actual=answer.outcome, receipt=answer.receipt, trace=trace,
                                **(decided(answer) if session else dict(reason=answer.reason, core=None)))
                    if (answer.outcome, answer.receipt) != (want, expect_receipt):
                        self.evidence.save("candidate-failure", dict(case=label, target=node.name, **item))
                        require(False, f"{label} wanted {want} for {anchor.request}; got {answer}")
                    if want == "SATISFIED":
                        phases = [e["phase"] for e in trace]
                        require(phases.index("pre_snapshot") < phases.index("snapshot") < phases.index("before_release"),
                                f"{label} violated snapshot ordering")
                        final = trace[-1]
                        require(final["phase"] == "replay" and final["stage"] == "release" and
                                final["local_outcome"] == "COVERED",
                                f"{label} accepted without a covering C release observation")
                    if marker:
                        held = next(e["receipts"] for e in trace if e["phase"] == "snapshot")
                        actual_replay = trace[-1]["observation"]
                        require(held[anchor.request] == (anchor.request, f"op-{anchor.request}", anchor.xid) and
                                held[marker.request] == (marker.request, f"op-{marker.request}", marker.xid),
                                "actual held snapshot lacked the surviving and in-flight receipts")
                        require(gate_observation.completed == before.completed and
                                gate_observation.started == Point(marker.end, marker.timeline) and
                                actual_replay["completed"] == asdict(gate_observation.completed) and
                                actual_replay["started"] == asdict(gate_observation.started) and
                                actual_replay["backend"] != gate_observation.backend,
                                "candidate and independent replay pairs disagree at the in-flight gate")
                    outcomes.append(item)
        if refused_route:
            require(len(self.client.dials) == dials, f"{label} dialed an unprovisioned target")
        require(gate is None or gated, f"{label} did not reach the protected snapshot gate")
        self.evidence.save("candidate-observations", dict(case=label, target=node.name,
                          oracle_before=asdict(before), gated_oracle=asdict(gate_observation) if gate_observation else None,
                          declared_readers=declared_readers, dialed=len(self.client.dials) - dials,
                          observations=outcomes))
        self.candidate_cases[label] += len(outcomes)
        self.candidate_outcomes.update(x["actual"] for x in outcomes)


def run_seed(root, seed, port, count, source_hash, keep_fixtures=False):
    root.mkdir()
    evidence = Evidence(root)
    data = root / "fixture-data"
    data.mkdir()
    fixture = CandidateFixture(data, evidence, port, seed)
    identity = dict(seed=seed, common_minimum=count, first_port=port, controls=True,
                    verify_records=True, source_manifest_sha256=source_hash, candidate=True)
    evidence.save("run", identity)
    try:
        try:
            run_scenario(fixture, seed, count, controls=True)
        finally:
            fixture.close()
        for case in ("T10", "T11", "T12", "T13", "T14", "T15", "T27",
                     "T35-inside", "T35-race", "T35-stale"):
            require(fixture.candidate_cases[case] >= count, f"{case} needs at least {count} protected attempts")
        if keep_fixtures:
            verified = verify_completed_fixture(evidence, identity)
            evidence.save("storage", dict(phase="fixture retained", verified_archive_files=verified))
        else:
            prune_completed_fixture(evidence, identity)
    except Exception as error:
        evidence.save("failure", dict(error=repr(error), traceback=traceback.format_exc()))
        raise
    result = dict(seed=seed, cases=dict(fixture.candidate_cases), outcomes=dict(fixture.candidate_outcomes),
                  result="PASS")
    evidence.save("candidate-result", result)
    print(json.dumps(result, sort_keys=True), flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--runs", type=int, default=20)
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument("--keep-fixtures", action="store_true", help="retain stopped fixture data after verifying archives")
    parser.add_argument("--source-manifest", type=Path, required=True)
    args = parser.parse_args()
    require(args.root.is_absolute(), "run root must be a fresh absolute path")
    require(args.count >= 100, "G1-C2 requires at least 100 tracked anchors")
    require(0 < args.jobs <= args.runs, "invalid worker count")
    check_loopback_ports(args.port, args.runs)
    source_hash = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest()
    args.root.mkdir()
    with ThreadPoolExecutor(max_workers=args.jobs) as workers:
        jobs = []
        for i in range(args.runs):
            seed = args.seed + i
            jobs.append(workers.submit(run_seed, args.root / f"s{seed}", seed,
                                       args.port + i * PORTS_PER_SEED, args.count, source_hash, args.keep_fixtures))
        try:
            results = [job.result() for job in jobs]
        except BaseException:
            for job in jobs:
                job.cancel()
            raise
    (args.root / "run-summary.json").write_text(json.dumps(results, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
