"""Exercise the direct candidate under real SQL load and seeded fault timing."""

import argparse
import hashlib
import json
import os
import random
import subprocess
import sys
import time
import traceback
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path

from capture_boundaries import configure
from capture_oracle import Evidence, FLUSH_SQL, lsn, need_oracle, query, require, settle_catalogs, value
from direct_fixture import ProtocolFixture
from direct_stock_cases import held_commit, read_case, wait_for_query
from fault_observations import expected_receipt, receipt, sample, writer_proof
from lineage import parse_exact_token
from lineage_lab import observe
from record_verification import PRIVILEGE_UNKNOWN, VERIFIED, WAL_UNKNOWN, record_verified
from runtime_diagnostics import (OUTCOMES, PHASES, WAIT_STATUSES, RuntimeProgress,
                                 RuntimeInfrastructureError, RuntimePromotionEvidenceMissing,
                                 check_invariant, missed_promotion_window, missed_wait_fault,
                                 missing_evidence, typed)
from verify_direct_profile import write_json
from verify_lineage import check_loopback_ports


def runtime_read(progress, stage, fixture, node, case, token, wanted="SATISFIED", **options):
    progress.read(case, parse_exact_token(token).request, stage, wanted)
    trace = read_case(fixture, node, case, token, wanted, **options)
    progress.mark(stage, verified=True, observed=wanted, receipt_matches=True,
                  receipt_released=wanted == "SATISFIED")
    return trace


def workload(fixture, writer, reader, seed, progress):
    progress.begin("runtime-load")
    progress.mark("load-setup")
    configure(writer.data, autovacuum="on", autovacuum_naptime="1s")
    fixture.programs.run("cluster.log", "pg_ctl", "-D", writer.data, "reload")
    progress.mark("load-setup", deadline_source="fixture", deadline_ms=45000)
    fixture.wait(writer, lambda db: value(db, "SHOW autovacuum") == "on", "autovacuum on")
    progress.mark("load-setup", verified=True, deadline_source=None, deadline_ms=None)
    with writer.connection() as conn:
        query(conn, """
            CREATE TABLE txa7_accounts (id int PRIMARY KEY, balance bigint NOT NULL)
            WITH (fillfactor=75, autovacuum_vacuum_threshold=10, autovacuum_vacuum_scale_factor=0)
        """)
        query(conn, """
            CREATE TABLE txa7_ledger (account int NOT NULL, delta int NOT NULL)
        """)
        query(conn, "INSERT INTO txa7_accounts SELECT id, 0 FROM generate_series(1, 16) AS id")
        settle_catalogs(conn)
        sql_user = value(conn, "SELECT current_user")
    script = fixture.evidence.path / "account-transactions.sql"
    script.write_text(
        "\\set account random(1,16)\n"
        "BEGIN;\n"
        "UPDATE txa7_accounts SET balance = balance + 1 WHERE id = :account;\n"
        "INSERT INTO txa7_ledger VALUES (:account, 1);\n"
        "COMMIT;\n", encoding="utf-8")
    command = [str(fixture.programs.bin / "pgbench"), "-h", "127.0.0.1", "-p", str(writer.port),
               "-U", sql_user, "-n", "-c", "4", "-j", "2", "-T", "12",
               "--random-seed", str(seed), "-f", str(script), writer.db]
    fixture.evidence.save("runtime-commands", dict(argv=command))
    captures = []

    def changes(conn):
        return value(conn, "SELECT sum(balance)::bigint FROM txa7_accounts")

    with (fixture.evidence.path / "pgbench.log").open("w") as log:
        proc = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        try:
            progress.mark("load-start", deadline_source="fixture", deadline_ms=45000)
            try:
                before = fixture.wait(writer, changes, "four-session SQL load")
            except Exception as error:
                returncode = proc.poll()
                if returncode:
                    progress.mark("load-start", process_exit_code=returncode, deadline_source=None, deadline_ms=None)
                    raise RuntimeInfrastructureError("pgbench failed before SQL load was observed") from error
                raise
            progress.mark("load-start", verified=True, deadline_source=None, deadline_ms=None)
            with fixture.client.open(writer=True) as real_writer:
                for index in range(64):
                    request = f"production-load-{index:03d}"
                    progress.mark("load-capture", read_index=index, expected="EXACT", observed=None)
                    returncode = proc.poll()
                    progress.mark("load-capture", process_exit_code=returncode)
                    if returncode:
                        raise RuntimeInfrastructureError("pgbench failed during capture")
                    need_oracle(returncode is None, "pgbench ended before the capture sample completed")
                    captured = real_writer.capture(request, f"op-{request}")
                    progress.mark("load-capture", observed=typed(captured.outcome, OUTCOMES))
                    check_invariant(captured.outcome == "EXACT", f"{request} returned {captured.outcome}")
                    captures.append(parse_exact_token(captured.token))
                    progress.mark("load-capture", verified=True, deadline_source=None, deadline_ms=None)
            with writer.connection() as conn:
                after = changes(conn)
            returncode = proc.poll()
            if returncode:
                progress.mark("load-drain", process_exit_code=returncode)
                raise RuntimeInfrastructureError("pgbench failed during SQL load")
            check_invariant(after >= before, "application balance decreased during capture")
            need_oracle(after > before, "no application commits overlapped token capture")
            progress.mark("load-drain", deadline_source="process-exit", deadline_ms=30000)
            returncode = proc.wait(timeout=30)
            progress.mark("load-drain", process_exit_code=returncode, deadline_source=None, deadline_ms=None)
            if returncode:
                raise RuntimeInfrastructureError("pgbench failed while processing SQL transactions")
            progress.mark("load-drain", verified=True)
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=10)
    origin = fixture.authority(writer, [])
    with writer.connection() as conn:
        total = changes(conn)
        ledger = value(conn, "SELECT count(*) FROM txa7_ledger")
        vacuum = value(conn, "SELECT autovacuum_count FROM pg_stat_user_tables WHERE relname='txa7_accounts'")
        flush = lsn(value(conn, FLUSH_SQL))
        for index, anchor in enumerate(captures):
            progress.mark("load-wal", read_index=index, expected=VERIFIED, observed=None,
                          deadline_source=None, deadline_ms=None)
            wal = record_verified(conn, anchor)
            progress.mark("load-wal", observed=typed(wal.outcome, OUTCOMES))
            need_oracle(wal.outcome not in {WAL_UNKNOWN, PRIVILEGE_UNKNOWN}, "durable WAL evidence is unavailable")
            check_invariant(wal.outcome == VERIFIED and anchor.end <= flush, f"missing durable WAL for {anchor.request}")
            actual_rows = receipt(conn, anchor.request)
            status = value(conn, "SELECT pg_xact_status(%s::xid8)", str(anchor.xid))
            proof = dict(token=anchor.token, record=asdict(wal), rows=actual_rows, status=status, flush=flush,
                         system=origin.system, database=origin.database, history=asdict(origin.history))
            fixture.evidence.save("runtime-load-wal", dict(request=anchor.request, token=anchor.token, **asdict(wal), proof=proof))
            check_invariant(actual_rows == [tuple(expected_receipt(anchor))] and status == "committed",
                            f"writer transaction or receipt differs for {anchor.request}")
            progress.mark("load-wal", verified=True)
    check_invariant(0 < before < after <= total == ledger, "application account and ledger totals disagree")
    need_oracle(vacuum > 0, "autovacuum activity was not observed")
    progress.mark("load-replay", deadline_source="fixture", deadline_ms=45000)
    fixture.await_replay(reader, captures[-1].end, captures[-1].timeline)
    progress.mark("load-replay", verified=True, deadline_source=None, deadline_ms=None)
    for index, anchor in enumerate(captures):
        progress.mark("load-read", read_index=index)
        runtime_read(progress, "load-read", fixture, reader, "runtime-load", anchor.token,
                     isolation="repeatable read" if index % 2 else "read committed")
        fixture.evidence.save("runtime-load-observation", dict(request=anchor.request, token=anchor.token,
                              observation=sample(reader, anchor.request)))
    fixture.evidence.save("runtime-load", dict(sessions=4, application_commits=total,
                          commits_during_capture=after - before, autovacuums=vacuum, exact_reads=len(captures)))
    progress.mark("load-verified", verified=True)
    return len(captures)


def trials(seed):
    schedule = [(kind, phase) for kind, phases in PHASES.items() for phase in phases]
    random.Random(seed).shuffle(schedule)
    for offset, (kind, phase) in enumerate(schedule):
        rng = random.Random(seed + offset)
        isolation = rng.choice(("read committed", "repeatable read"))
        yield dict(seed=seed + offset, fault=kind, phase=phase, isolation=isolation,
                   timeout_ms=rng.randrange(35, 101) if kind == "timeout" else 15_000)


def fault_trial(fixture, writer, base, reader, trial, progress):
    kind, phase = trial["fault"], trial["phase"]
    case = f"runtime-{trial['seed']}-{kind}"
    progress.begin(case, trial)
    progress.mark("fault-prepare")
    node = reader
    if kind == "promotion":
        node = fixture.standby(base, case, upstream=writer)
        fixture.ready(node)
    authority = fixture.authority(writer, [node])
    fixture.declare(authority, writer, [node])

    pending = phase in {"waiting", "wait_finished"} or kind == "replay"
    expected = {"replay": "SATISFIED", "timeout": "TIMEOUT"}.get(kind, "TOPOLOGY_CHANGED")
    wait_ms = trial["timeout_ms"] if pending else None
    progress.mark("fault-token", wait_ms=wait_ms,
                  witness="pending" if pending and phase != "preliminary" else "not_required")
    if kind == "promotion" and phase == "waiting":
        fixture.detach_replayed_standby(writer, node, case)
        token = fixture.capture(case)
        with node.connection() as conn:
            check_invariant(observe(node, conn).completed.end < parse_exact_token(token).end, "WAIT target already replayed")
    elif pending:
        token = held_commit(fixture, writer, node, case)
    else:
        token = fixture.capture(case)
        anchor = parse_exact_token(token)
        progress.mark("fault-token", deadline_source="fixture", deadline_ms=45000)
        fixture.await_replay(node, anchor.end, anchor.timeline)
    progress.mark("fault-token", verified=True, deadline_source=None, deadline_ms=None)

    # Keep the independent origin and replay observations even if a later
    # protocol assertion fails. A successful driver verdict alone is not an
    # oracle for the real interleaving.
    request = parse_exact_token(token).request
    policy_before = fixture.client.authority_file.load().revision
    observations = {"initial": sample(node, request)}
    origin = writer_proof(fixture, writer, token)
    events = []

    def event(name, **details):
        events.append(dict(name=name, at_ns=time.monotonic_ns(), **details))

    fired = []
    wait_started_ns = None

    def promote_while_waiting():
        progress.mark("promotion-request", promotion_requested=False)
        fixture.request_promotion(node)
        progress.mark("promotion-request", verified=True, promotion_requested=True,
                      deadline_source="promotion", deadline_ms=20000)
        trigger_seen = False

        def observe_promotion(recovery, triggered):
            nonlocal trigger_seen
            if triggered and not trigger_seen:
                trigger_seen = True
                progress.mark("promotion-trigger", verified=True, promotion_trigger_observed=True)
            if not recovery:
                completed = time.monotonic_ns()
                # The preliminary handler runs before the backend enters
                # WAIT. Its deadline is a conservative lower bound on the
                # native WAIT deadline; a late poll cannot prove overlap.
                before_deadline = completed < wait_started_ns + wait_ms * 1_000_000
                progress.mark("promotion-complete", verified=True, promotion_completion_observed=True,
                              promotion_completion_before_deadline=before_deadline,
                              promotion_completion_elapsed_ms=(completed - progress.start) // 1_000_000,
                              deadline_source=None, deadline_ms=None)

        fixture.await_promotion(node, observer=observe_promotion)

    def inject(pid):
        progress.mark("fault-inject", deadline_source=None, deadline_ms=None)
        event("change-begin", backend=pid)
        observations["before_change"] = sample(node, request, pid=pid)
        if kind == "policy":
            fixture.declare(fixture.authority(writer, []), writer, [])
        elif kind == "backend":
            with node.connection() as conn:
                check_invariant(value(conn, "SELECT pg_terminate_backend(%s,5000)", pid), "termination was not delivered")
        elif kind == "promotion":
            if phase == "waiting":
                promote_while_waiting()
            else:
                fixture.promote(node)
        elif kind == "replay":
            fixture.resume(node)
        observations["after_change"] = sample(node, request, pid=pid)
        event("change-end", revision=fixture.client.authority_file.load().revision)
        fired.append(phase)
        progress.mark("fault-inject", verified=True, fault_observed=True)

    with ThreadPoolExecutor(max_workers=1) as pool:
        actions = []

        def handler(session, actual, detail):
            nonlocal wait_started_ns
            pid = session._identity[2]
            event(actual, backend=pid, status=detail.get("status"), sqlstate=detail.get("sqlstate"))
            if actual in {"pre_snapshot", "before_release"}:
                observations[actual] = sample(node, request, pid=pid)
            if actual == "preliminary":
                fields = dict(preliminary=typed(detail["verdict"], OUTCOMES))
                if pending:
                    wait_started_ns = time.monotonic_ns()
                if kind == "promotion" and phase == "waiting":
                    fields["wait_start_elapsed_ms"] = (wait_started_ns - progress.start) // 1_000_000
                progress.mark(actual, **fields)
            elif actual == "wait_finished":
                progress.mark(actual, wait_status=typed(detail["status"], WAIT_STATUSES))
                if kind == "timeout":
                    progress.mark(actual, witness="observed")
            else:
                progress.mark(actual)
            if actual == "preliminary" and pending and phase != "preliminary":
                check_invariant(detail["verdict"] == "BEHIND", "WAIT was not required")

                def while_waiting():
                    if kind == "timeout":
                        # WAIT's returned status provides the timeout witness.
                        return
                    progress.mark("wait-witness", deadline_source="active-wait", deadline_ms=15000)
                    try:
                        if kind == "promotion" and phase == "waiting":
                            wait_for_query(fixture, node, pid, "WAIT FOR LSN%", wait_event="WaitForWalReplay")
                        else:
                            wait_for_query(fixture, node, pid, "WAIT FOR LSN%")
                    except Exception:
                        progress.mark("wait-witness", witness="missing",
                                      deadline_source="active-wait", deadline_ms=15000)
                        raise
                    progress.mark("wait-witness", verified=True, witness="observed",
                                  deadline_source=None, deadline_ms=None)
                    event("active-wait", backend=pid)
                    if phase == "waiting":
                        inject(pid)
                    else:
                        fixture.resume(node)

                actions.append(pool.submit(while_waiting))
            if actual == phase and phase != "waiting":
                inject(pid)

        progress.mark("fault-read", deadline_source=None, deadline_ms=None)
        read_error = worker_error = None
        worker_wait_timed_out = False
        begun_ns = time.monotonic_ns()
        try:
            trace = runtime_read(progress, "fault-read", fixture, node, case, token, expected,
                                 handler=handler, isolation=trial["isolation"], wait_ms=wait_ms)
        except Exception as error:
            read_error = error
        finished_ns = time.monotonic_ns()
        for action in actions:
            try:
                action.result(timeout=30)
            except TimeoutError as error:
                worker_wait_timed_out = not action.done()
                worker_error = error
            except Exception as error:
                worker_error = error
    observation_error = None
    try:
        observations["final"] = sample(node, request)
    except Exception as error:
        observation_error = error
    fixture.evidence.save("runtime-observations", dict(
        case=case, trial=trial, token=token, origin=origin, policy_before=policy_before,
        policy_after=fixture.client.authority_file.load().revision,
        observations=observations, events=sorted(events, key=lambda e: e["at_ns"]),
        begun_ns=begun_ns, finished_ns=finished_ns, wait_started_ns=wait_started_ns))
    if worker_wait_timed_out:
        progress.mark("fault-verify", deadline_source="worker", deadline_ms=30000)
    if read_error is not None:
        progress.read_observation(fixture.evidence.path / "reads.jsonl")
        # A promotion observed only after the earliest possible WAIT
        # deadline does not prove that the intended fault interrupted WAIT.
        if (type(read_error) is RuntimeError and missed_promotion_window(progress.state) and
                (worker_error is None or missing_evidence(worker_error))):
            cause = read_error
            if worker_error is not None:
                cause = ExceptionGroup("promotion and read observations", [read_error, worker_error])
            raise RuntimePromotionEvidenceMissing("BLOCKED: promotion completion was not proved during WAIT") from cause
        if worker_error is not None:
            # A safe SQL timeout cannot exercise a fault whose active WAIT
            # witness was missed. Preserve both exceptions, while retaining
            # any actual contradiction of the receipt or safety contract.
            if (type(read_error) is RuntimeError and
                    missing_evidence(worker_error) and missed_wait_fault(progress.state)):
                raise worker_error from read_error
            raise read_error from worker_error
        raise read_error
    if worker_error is not None:
        raise worker_error
    if observation_error is not None:
        raise RuntimeError("BLOCKED: independent final replay observation unavailable") from observation_error
    progress.mark("fault-verify", deadline_source=None, deadline_ms=None)
    wait_status = [event["status"] for event in trace if event["phase"] == "wait_finished"]
    if kind in {"timeout", "replay"} or phase == "wait_finished" or (kind == "promotion" and phase == "waiting"):
        need_oracle(wait_status, "required WAIT result was not observed")
    if kind == "timeout":
        check_invariant(wait_status == ["timeout"], "no bounded WAIT timeout")
        fired.append(phase)
        progress.mark("fault-verify", fault_observed=True)
    elif kind == "replay" or phase == "wait_finished":
        check_invariant(wait_status == ["success"], "no covering WAIT")
    elif kind == "promotion" and phase == "waiting":
        check_invariant(wait_status == ["not in recovery"], "promotion did not interrupt WAIT")
    need_oracle(fired, "selected fault point was not observed")
    check_invariant(fired == [phase], f"{case} did not reach the selected fault point exactly once")
    progress.mark("fault-verify", verified=True)
    progress.mark("fault-revalidate", deadline_source=None, deadline_ms=None)
    if kind == "promotion":
        fixture.stop(node)
    else:
        if pending and kind != "replay":
            fixture.resume(node)
        fixture.declare(authority, writer, [node])
        anchor = parse_exact_token(token)
        progress.mark("fault-revalidate", deadline_source="fixture", deadline_ms=45000)
        fixture.await_replay(node, anchor.end, anchor.timeline)
        progress.mark("fault-revalidate", deadline_source=None, deadline_ms=None)
        runtime_read(progress, "fault-revalidate", fixture, node, case + "-revalidated", token,
                     isolation=trial["isolation"])
        fixture.evidence.save("runtime-revalidation", dict(case=case, token=token,
                              observation=sample(node, request)))
    result = dict(**trial, actual=expected, wait_status=wait_status, revalidated=kind != "promotion")
    if kind == "promotion" and phase == "waiting":
        result.update({key: progress.state[key] for key in (
            "promotion_requested", "promotion_trigger_observed", "promotion_completion_observed",
            "promotion_completion_before_deadline", "wait_start_elapsed_ms", "promotion_completion_elapsed_ms",
        )})
    fixture.evidence.save("runtime-fault", result)
    progress.mark("fault-complete", verified=True)
    progress.completed_faults += 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--seed", type=int, default=44011)
    parser.add_argument("--source-manifest", type=Path, required=True)
    args = parser.parse_args()
    require(args.root.is_absolute(), "root must be a fresh absolute directory")
    args.root.mkdir()
    evidence = Evidence(args.root)
    progress = RuntimeProgress(args.seed)
    fixture = failure = None
    failure_path = args.root / "runtime-failure.json"
    try:
        source = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest()
        progress.source_hash = source
        check_loopback_ports(args.port, 1)
        data = args.root / "fixture-data"
        data.mkdir()
        fixture = ProtocolFixture(data, evidence, args.port)
        postgres = fixture.programs.bin / "postgres"
        config = fixture.programs.bin / "pg_config"
        flags = subprocess.check_output([config, "--configure"], text=True).strip()
        require("--enable-cassert" not in flags and "--enable-injection-points" not in flags,
                "runtime workload requires an assertion-free build without replay hooks")
        with postgres.open("rb") as stream:
            binary = hashlib.file_digest(stream, "sha256").hexdigest()
        config = Path(os.environ["PG_CONFIG"]).resolve(strict=True)
        pkglibdir = Path(subprocess.check_output([config, "--pkglibdir"], text=True).strip())
        with (pkglibdir / "pg_txanchor.so").open("rb") as stream:
            extension = hashlib.file_digest(stream, "sha256").hexdigest()
        evidence.save("runtime-build", dict(configure=flags, postgres_sha256=binary,
                      extension_sha256=extension, source_manifest_sha256=source))
        schedule = list(trials(args.seed))
        evidence.save("runtime-schedule", dict(seed=args.seed, trials=schedule))
        writer = fixture.init_writer("runtime-writer")
        base = fixture.backup(writer, "runtime-base")
        reader = fixture.standby(base, "runtime-reader", upstream=writer)
        fixture.ready(reader)
        fixture.declare(fixture.authority(writer, [reader]), writer, [reader])
        progress.mark("fixture-ready", verified=True)
        exact = workload(fixture, writer, reader, args.seed, progress)
        for trial in schedule:
            fault_trial(fixture, writer, base, reader, trial, progress)
    except Exception as error:
        failure = progress.failure(error, args.root / "reads.jsonl")
        write_json(failure_path, failure)
        traceback.print_exc()
    finally:
        if fixture is not None:
            try:
                fixture.close()
            except Exception as error:
                traceback.print_exc()
                if failure is None:
                    progress.begin("cleanup")
                    failure = progress.failure(error, args.root / "reads.jsonl")
                failure.update(result="FAIL", cleanup="failed")
            else:
                if failure is not None:
                    failure["cleanup"] = "complete"
        elif failure is not None:
            failure["cleanup"] = "not_started"
        if failure is not None:
            write_json(failure_path, failure)
    if failure is not None:
        print(f"Runtime {failure['result']} ({failure['category']}).", flush=True)
        return 2 if failure["result"] == "BLOCKED" else 1
    counts = Counter(trial["fault"] for trial in schedule)
    result = dict(result="PASS", load_exact=exact, faults=len(schedule), counts=counts)
    evidence.save("runtime-result", result)
    print(json.dumps(result, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
