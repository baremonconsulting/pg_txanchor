#!/usr/bin/env python3
"""Run the receipt-independent direct physical laboratory application proof."""

import argparse
import hashlib
import json
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from threading import Event

from psycopg2.extensions import TRANSACTION_STATUS_IDLE, TRANSACTION_STATUS_INTRANS

from application_fixture import ApplicationFixture
from capture_oracle import Evidence, FLUSH_SQL, LOW_XID, lsn, lsn_text, need_oracle, query, require, value
from direct_fixture import REPLAY_BARRIER, decided
from lineage import parse_exact_token
from lineage_lab import observe
from record_verification import record_verified
from verify_lineage import PORTS_PER_SEED, check_loopback_ports


def anchor(dependency):
    return parse_exact_token(dependency.token)


def sample(node):
    with node.connection() as conn:
        return asdict(observe(node, conn))


def replay(fixture, reader, dependency):
    a = anchor(dependency)
    fixture.await_replay(reader, a.end)


def read_case(fixture, writer, reader, case, dependency, key, expected="SATISFIED", *,
              isolation="read committed", wait_ms=None, handler=None, held_transaction=False):
    a = anchor(dependency)
    actual_authority = fixture.authority(writer, [reader])
    declared = fixture.app_client._reader.authority_file.load()
    write_cutoff, known = fixture.prior_writes(key, dependency.token)
    need_oracle(any(row["token"] == dependency.token for row in known), "missing genuine captured dependency")
    observations = {"initial": sample(reader)}
    record_checks = {}
    timeline_events = []

    def instrument(session, phase, details):
        entered = time.monotonic_ns()
        if handler is not None:
            handler(session, phase, details)
        if phase in ("pre_snapshot", "application_snapshot", "before_release"):
            observations[phase] = sample(reader)
            timeline_events.append(dict(phase=phase, entered_ns=entered, observed_ns=time.monotonic_ns()))
        if phase == "pre_snapshot":
            with reader.connection() as conn:
                for item in known:
                    captured = parse_exact_token(item["token"])
                    record_checks[item["request"]] = asdict(record_verified(conn, captured))

    started = time.monotonic_ns()
    with fixture.app_client.open(reader.name) as session:
        session._session.handler = instrument
        connection = session._session._connection
        if held_transaction:
            query(connection, "BEGIN READ ONLY")
        transaction_status = connection.info.transaction_status
        require(transaction_status == (TRANSACTION_STATUS_INTRANS if held_transaction else TRANSACTION_STATUS_IDLE),
                "unexpected initial transaction state")
        result = session.read(dependency, key, isolation=isolation, wait_ms=wait_ms)
        trace = session._session.trace
        backend = session._session._identity[2]
    finished = time.monotonic_ns()
    observations["final"] = sample(reader)
    after_policy = fixture.app_client._reader.authority_file.load()
    row = dict(case=case, token=dependency.token, request=a.request, key=key,
               expected=expected, isolation=isolation, wait_ms=wait_ms,
               reader=reader.name, reader_port=reader.port, backend=backend,
               held_transaction=held_transaction, transaction_status_before=transaction_status,
               authority=dict(system=actual_authority.system, database=actual_authority.database,
                              history=asdict(actual_authority.history), writer=writer.name),
               policy_before=declared.revision, policy_after=after_policy.revision,
               write_cutoff_ns=write_cutoff, write_requests=[item["request"] for item in known], observations=observations,
               record_checks=record_checks, events=trace, timing=timeline_events,
               started_ns=started, finished_ns=finished, outcome=result.outcome, rows=result.rows,
               revision=result.revision, validity=asdict(result.validity) if result.validity else None,
               **decided(result))
    fixture.evidence.save("app-reads", row)
    # Without an expected outcome the read is only recorded: its own audit decides what it shows.
    require(expected is None or result.outcome == expected, f"{case}: expected {expected}, got {result.outcome}")
    require(result.outcome == "SATISFIED" or result.rows is None, f"{case}: refusal released data")
    if expected is not None:
        fixture.evidence.status(case, outcome=result.outcome)
    return row


def advance_horizon(fixture, writer, reader, label, key):
    # A distinct committed application row advances replay beyond the relevant
    # per-key writes. The independent audit still requires the actual horizon
    # and branch evidence from the protected snapshot, not this expectation.
    dep = fixture.capture_app(writer, label, "insert", key, key)
    replay(fixture, reader, dep)
    return dep


def stock(fixture):
    writer = fixture.init_writer("app-writer")
    base = fixture.backup(writer, "app-base")
    reader = fixture.standby(base, "app-reader", upstream=writer)
    fixture.ready(reader)
    fixture.declare(fixture.authority(writer, [reader]), writer, [reader])
    for index, isolation in enumerate(("read committed", "repeatable read")):
        label = "rc" if index == 0 else "rr"
        key = 100 + index * 10
        barrier = 1000 + index * 10
        inserted = fixture.capture_app(writer, f"{label}-insert", "insert", key, 10)
        advance_horizon(fixture, writer, reader, f"{label}-horizon-i", barrier)
        read_case(fixture, writer, reader, f"q01-insert-{label}", inserted, key, isolation=isolation)
        updated = fixture.capture_app(writer, f"{label}-update", "update", key, 20)
        advance_horizon(fixture, writer, reader, f"{label}-horizon-u", barrier + 1)
        read_case(fixture, writer, reader, f"q01-update-{label}", updated, key, isolation=isolation)
        read_case(fixture, writer, reader, f"q02-later-update-{label}", inserted, key, isolation=isolation)
        deleted = fixture.capture_app(writer, f"{label}-delete", "delete", key)
        advance_horizon(fixture, writer, reader, f"{label}-horizon-d", barrier + 2)
        read_case(fixture, writer, reader, f"q01-delete-{label}", deleted, key, isolation=isolation)
        read_case(fixture, writer, reader, f"q02-later-delete-{label}", inserted, key, isolation=isolation)

    dep = fixture.capture_app(writer, "held-read-dependency", "insert", 200, 30)
    advance_horizon(fixture, writer, reader, "held-read-horizon", 1200)
    read_case(fixture, writer, reader, "q03-held-transaction", dep, 200,
              "UNSUPPORTED", isolation="repeatable read", held_transaction=True)

    # A genuine bounded WAIT is part of the application path. Keep the
    # replay-paused target behind until the independent writer has committed
    # both the dependency and the later unrelated horizon record.
    fixture.pause(reader)
    waiting = fixture.capture_app(writer, "wait-dependency", "insert", 201, 31)
    horizon = fixture.capture_app(writer, "wait-horizon", "insert", 1201, 1201)
    with ThreadPoolExecutor(max_workers=1) as pool:
        resumed = []

        def on_wait(session, phase, details):
            if phase == "preliminary" and details["verdict"] == "BEHIND":
                def do_resume():
                    # Wait until the controlled read actually enters WAIT.
                    from direct_stock_cases import wait_for_query
                    wait_for_query(fixture, reader, session._identity[2], "WAIT FOR LSN%")
                    fixture.resume(reader)
                resumed.append(pool.submit(do_resume))
            if phase == "wait_finished":
                # The independent oracle needs a conclusive horizon for
                # the target dependency, supplied by a later unrelated commit.
                replay(fixture, reader, horizon)

        try:
            read_case(fixture, writer, reader, "wait-read", waiting, 201,
                      isolation="repeatable read", wait_ms=15000, handler=on_wait)
            require(len(resumed) == 1, "application WAIT never ran")
            resumed[0].result(timeout=30)
        finally:
            fixture.resume(reader)

    concurrent_read(fixture, writer, reader, dep)


def concurrent_read(fixture, writer, reader, dependency):
    opened, snapshot_seen = Event(), Event()
    ready = [Event(), Event()]
    events = []
    snapshot_time = []
    with ThreadPoolExecutor(max_workers=len(ready)) as pool:
        def writer_work(index):
            require(opened.wait(timeout=20), "protected read did not open during workload")
            start = time.monotonic_ns()
            active = []

            def at_write(session, phase, _details):
                if phase == "application_write":
                    status = session._connection.info.transaction_status
                    require(status == TRANSACTION_STATUS_INTRANS, "writer transaction is not active")
                    active.append(dict(active_ns=time.monotonic_ns(), backend=session._identity[2],
                                       status_before=status))
                    ready[index].set()
                    require(snapshot_seen.wait(timeout=20), "no snapshot during active write")
                    status = session._connection.info.transaction_status
                    require(status == TRANSACTION_STATUS_INTRANS, "writer did not stay in its transaction")
                    active[0].update(gate_released_ns=time.monotonic_ns(), status_after=status)

            request = f"load-insert-{index}"
            fixture.capture_app(writer, request, "insert", 300 + index, 41 + index,
                                handler=at_write)
            end = time.monotonic_ns()
            require(len(active) == 1, "missing active writer witness")
            events.append(dict(request=request, start_ns=start, end_ns=end, **active[0]))

        work = [pool.submit(writer_work, i) for i in range(len(ready))]

        def on_open(_session, phase, _details):
            if phase == "transaction_open":
                opened.set()
                require(all(event.wait(timeout=20) for event in ready),
                        "concurrent writers did not reach their armed DML")
            if phase == "application_snapshot":
                snapshot_time.append(time.monotonic_ns())
                snapshot_seen.set()

        try:
            row = read_case(fixture, writer, reader, "concurrent-read", dependency, 200,
                            isolation="repeatable read", handler=on_open)
        finally:
            opened.set()
            snapshot_seen.set()
        for future in work:
            future.result(timeout=30)
    require(len(events) == len(ready) and len(snapshot_time) == 1 and
            all(row["started_ns"] < event["active_ns"] < snapshot_time[0] <= event["gate_released_ns"] < event["end_ns"]
                for event in events), "concurrent write transactions did not overlap the protected SELECT")
    fixture.evidence.save("app-load", dict(case="concurrent-read", writes=events,
                                           snapshot_ns=snapshot_time[0],
                                           read_started_ns=row["started_ns"], read_finished_ns=row["finished_ns"],
                                           reader_backend=row["backend"]))


def promote_app(fixture, *, lossy):
    old = fixture.init_writer("old-writer")
    fixture.declare(fixture.authority(old, []), old, [])
    base = fixture.backup(old, "old-base")
    common = fixture.capture_app(old, "common", "insert", 400, 50)
    fork = anchor(common)
    prefix = fixture.path / "parent-prefix"
    fixture.seal(old, prefix, fork.timeline, fork.end)
    lost = fixture.capture_app(old, "lost", "update", 400, 51) if lossy else None
    fixture.stop(old)
    promoted = fixture.promote_archive(base, "promoted-writer", prefix, fork)
    actual = fixture.authority(promoted, [])
    need_oracle(actual.history.forks[-1] == (fork.timeline, fork.end),
                "promoted authority did not end at the genuine fork commit")
    fixture.declare(actual, promoted, [])
    new_dependency = fixture.capture_app(promoted, "promoted-horizon", "insert", 1400, 1400)
    new_base = fixture.backup(promoted, "promoted-base")
    reader = fixture.standby(new_base, "promoted-reader", upstream=promoted)
    fixture.ready(reader)
    replay(fixture, reader, new_dependency)
    fixture.declare(fixture.authority(promoted, [reader]), promoted, [reader])
    fixture.evidence.save("app-fork", dict(fork_token=common.token, history=asdict(actual.history),
                                           excluded_token=lost.token if lost else None,
                                           mode="lossy" if lossy else "lossless"))
    for isolation, label in (("read committed", "rc"), ("repeatable read", "rr")):
        read_case(fixture, promoted, reader, f"q05-inherited-{label}", common, 400,
                  isolation=isolation)
        if lost is not None:
            read_case(fixture, promoted, reader, f"q05-diverged-{label}", lost, 400,
                      "DIVERGED", isolation=isolation)


def replay_barrier(fixture):
    old = fixture.init_writer("barrier-writer")
    fixture.declare(fixture.authority(old, []), old, [])
    fixture.capture_app(old, "marker-base", "insert", 501, 60)
    base = fixture.backup(old, "barrier-base")
    stale = fixture.standby(base, "barrier-reader", upstream=old)
    fixture.ready(stale)
    fixture.declare(fixture.authority(old, [stale]), old, [stale])
    prepared, release_marker = Event(), Event()

    def marker_handler(_session, phase, _details):
        if phase == "application_write":
            prepared.set()
            require(release_marker.wait(timeout=30), "marker write did not receive its commit signal")

    with ThreadPoolExecutor(max_workers=1) as pool:
        marker_job = pool.submit(fixture.capture_app, old, "marker", "update", 501, 61,
                                 handler=marker_handler)
        try:
            require(prepared.wait(timeout=20), "marker DML did not execute")
            common = fixture.capture_app(old, "barrier-common", "insert", 500, 60)
            fork = anchor(common)
            fixture.await_replay(stale, fork.end, fork.timeline)
            fixture.pause(stale)
            initial = sample(stale)
            need_oracle(initial["completed"] == dict(end=fork.end, tli=fork.timeline),
                        "standby paused beyond the exact common record")
            prefix = fixture.path / "barrier-prefix"
            fixture.seal(old, prefix, fork.timeline, fork.end)
        finally:
            release_marker.set()
        marker = marker_job.result(timeout=60)
    m = anchor(marker)
    with old.connection() as observer:
        end = value(observer, FLUSH_SQL)
        first = query(observer, """
            SELECT start_lsn, end_lsn, resource_manager, record_type, xid::text
            FROM public.pg_get_wal_records_info(%s, %s)
            WHERE start_lsn >= %s ORDER BY start_lsn LIMIT 1
        """, lsn_text(fork.end), end, lsn_text(fork.end))
        need_oracle(len(first) == 1 and tuple(map(lsn, first[0][:2])) == (m.start, m.end) and
                    first[0][2:] == ("Transaction", "COMMIT", str(m.xid & LOW_XID)),
                    "marker COMMIT is not the first record past the common fork")
    full = fixture.path / "barrier-full"
    fixture.seal(old, full, m.timeline, m.end)
    fixture.reconfigure_standby(stale, archive=full)
    fixture.stop(old)
    promoted = fixture.promote_archive(base, "barrier-authority", prefix, fork)
    actual = fixture.authority(promoted, [stale])
    need_oracle(actual.history.forks[-1] == (fork.timeline, fork.end), "wrong authoritative fork")
    fixture.declare(actual, promoted, [stale])
    witness = []
    with stale.connection() as control:
        query(control, "SELECT public.injection_points_attach(%s, 'wait')", REPLAY_BARRIER)
        try:
            def at_gate(_session, phase, _details):
                if phase != "pre_snapshot":
                    return
                fixture.resume(stale)
                fixture.wait(stale, lambda conn: value(conn, """
                    SELECT EXISTS(SELECT FROM pg_stat_activity
                                  WHERE backend_type='startup' AND wait_event=%s)
                """, REPLAY_BARRIER), "replay stopped before completed publication", timeout=15)
                observed = sample(stale)
                need_oracle(observed["completed"] == dict(end=fork.end, tli=fork.timeline) and
                            observed["started"] == dict(end=m.end, tli=m.timeline),
                            "independent sample missed the in-flight marker COMMIT")
                witness.append(observed)

            row = read_case(fixture, promoted, stale, "q04-in-flight", common, 501,
                            "TOPOLOGY_CHANGED", isolation="repeatable read", handler=at_gate)
            need_oracle(len(witness) == 1, "missing independent replay barrier observation")
            fixture.evidence.save("app-barrier", dict(case=row["case"], fork_token=common.token,
                marker_token=marker.token, observed=witness[0], authority=asdict(actual.history),
                before_marker=initial, first_after_fork=dict(start=lsn(first[0][0]), end=lsn(first[0][1]),
                                                            manager=first[0][2], kind=first[0][3], xid=int(first[0][4])),
                expected_marker_row=[501, 61]))
        finally:
            query(control, "SELECT public.injection_points_detach(%s)", REPLAY_BARRIER)
            if value(control, "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE wait_event=%s)", REPLAY_BARRIER):
                query(control, "SELECT public.injection_points_wakeup(%s)", REPLAY_BARRIER)


def run_group(root, port, scenario, *, barrier=False, source_hash=None, make=ApplicationFixture):
    root.mkdir()
    evidence = Evidence(root)
    fixture = make(root, evidence, port, barrier=barrier)
    try:
        version = subprocess.check_output([fixture.programs.bin / "postgres", "--version"], text=True).strip()
        require(version == "postgres (PostgreSQL) 19.0", f"unexpected PostgreSQL build: {version}")
        pg_config = Path(os.environ["PG_CONFIG"]).resolve(strict=True)
        pkglibdir = Path(subprocess.check_output([pg_config, "--pkglibdir"], text=True).strip())
        evidence.save("build", dict(version=version, mode="replay-barrier" if barrier else "stock",
            postgres_sha256=hashlib.sha256((fixture.programs.bin / "postgres").read_bytes()).hexdigest(),
            extension_sha256=hashlib.sha256((pkglibdir / "pg_txanchor.so").read_bytes()).hexdigest(),
            source_manifest_sha256=source_hash,
            configure=subprocess.check_output([pg_config, "--configure"], text=True).strip()))
        scenario(fixture)
    finally:
        fixture.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--mode", choices=("stock", "replay-barrier"), required=True)
    parser.add_argument("--source-manifest", type=Path, required=True)
    args = parser.parse_args()
    source_hash = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest()
    require(args.root.is_absolute(), "run root must be a fresh absolute path")
    check_loopback_ports(args.port, 3 if args.mode == "stock" else 1)
    args.root.mkdir()
    if args.mode == "stock":
        run_group(args.root / "stock", args.port, stock, source_hash=source_hash)
        run_group(args.root / "lossless", args.port + PORTS_PER_SEED,
                  lambda f: promote_app(f, lossy=False), source_hash=source_hash)
        run_group(args.root / "lossy", args.port + 2 * PORTS_PER_SEED,
                  lambda f: promote_app(f, lossy=True), source_hash=source_hash)
    else:
        run_group(args.root / "replay-barrier", args.port, replay_barrier,
                  barrier=True, source_hash=source_hash)
    result = dict(mode=args.mode, result="PASS", source_manifest_sha256=source_hash)
    (args.root / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
