#!/usr/bin/env python3
"""Seeded functional checks on fresh loopback replication fixtures."""

import argparse
import hashlib
import json
import os
import socket
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict
from threading import Event
from pathlib import Path

import psycopg2

from capture_boundaries import configure
from capture_oracle import INSERT_SQL, lsn, need_oracle, query, require, value
from direct_fixture import recorded, served
from direct_stock_cases import held_commit, wait_for_query
from fault_application_cases import application_boundaries
from fault_observations import receipt, sample, transaction_proof, writer_proof
from lineage import history_bytes, parse_exact_token
from lineage_lab import advance
from outcomes import Refusal
from verify_direct_protocol import run_group
from verify_application_profile import run_group as run_application_group
from verify_direct_profile import FAULT_SEEDS
from verify_lineage import check_loopback_ports


from fault_schedule import READ_BOUNDARIES, REPLAY_BOUNDARIES, WRITE_BOUNDARIES, plan  # noqa: F401


def scheduled(fixture, group, seed):
    """Record the seeded schedule of a group before running it."""
    schedule = plan(group, seed)
    fixture.evidence.save("schedule", dict(group=group, seed=seed, plan=schedule))
    return schedule


def receipt_rows(node, request):
    with node.connection() as conn:
        return receipt(conn, request)


def timed_read(fixture, node, token, case, *, handler=None, isolation="read committed", wait_ms=None):
    anchor = parse_exact_token(token)
    before = sample(node, anchor.request)
    policy = fixture.client.authority_file.load()
    policy_before, declared = policy.revision, policy.authority
    events = []
    with fixture.client.open(node.name) as session:
        pid = session._identity[2]
        endpoint = session._endpoint.label

        def instrument(session, phase, details):
            events.append(dict(phase=phase, stage=details.get("stage"),
                               status=details.get("status"), sqlstate=details.get("sqlstate"), at_ns=time.monotonic_ns()))
            if handler is not None:
                handler(session, phase, details)

        session.handler = instrument
        started = time.monotonic_ns()
        result = session.protected_read(anchor.request, token, isolation=isolation, wait_ms=wait_ms)
        finished = time.monotonic_ns()
        trace = session.trace
    final = sample(node, anchor.request, pid=pid)
    row = dict(case=case, token=token, isolation=isolation, wait_ms=wait_ms,
               started_ns=started, finished_ns=finished, backend=pid, endpoint=endpoint,
               authority=dict(system=declared.system, database=declared.database,
                              history=asdict(declared.history), readers=sorted(declared.endpoints)),
               initial=before, final=final, events=events, trace=trace,
               policy_before=policy_before, policy_after=fixture.client.authority_file.load().revision,
               response=recorded(result, "receipt"))
    return row


def fork_and_ownership(fixture, seed):
    schedule = scheduled(fixture, "fork", seed)
    old = fixture.init_writer("original")
    fixture.declare(fixture.authority(old, []), old, [])
    base = fixture.backup(old, "base")
    # Form an independently witnessed common prefix and two separate futures.
    common = fixture.capture("common")
    fork = parse_exact_token(common)
    common_proof = writer_proof(fixture, old, common)
    prefix = fixture.path / "common-prefix"
    fixture.seal(old, prefix, fork.timeline, fork.end)
    excluded = fixture.capture("old-commit")
    lost_proof = writer_proof(fixture, old, excluded)
    writer = fixture.promote_archive(base, "designated", prefix, fork)
    sibling = fixture.promote_archive(base, "other-branch", prefix, fork)
    declared = fixture.authority(writer, [])
    other = fixture.authority(sibling, [])
    raw_history = history_bytes(writer.data / "pg_wal", declared.history.tli)
    other_history = history_bytes(sibling.data / "pg_wal", other.history.tli)
    need_oracle(raw_history == other_history and declared.history == other.history,
                "independent equal-fork histories are missing")
    fixture.declare(declared, writer, [])
    advance(writer, parse_exact_token(excluded).end)
    child = fixture.capture("designated-commit")
    child_proof = writer_proof(fixture, writer, child)
    sibling_policy = fixture.declare(other, sibling, [])
    sibling_token = fixture.capture("other-commit")
    sibling_proof = writer_proof(fixture, sibling, sibling_token)
    advance(sibling, parse_exact_token(child).end)
    # The second branch remains excluded by the operator's final declaration.
    reader_base = fixture.backup(writer, "designated-base")
    reader = fixture.standby(reader_base, "reader", upstream=writer)
    fixture.ready(reader)
    fixture.await_replay(reader, parse_exact_token(child).end, declared.history.tli)
    alternate_base = fixture.backup(sibling, "other-base")
    alternate = fixture.standby(alternate_base, "alternate", upstream=sibling)
    fixture.ready(alternate)
    fixture.await_replay(alternate, parse_exact_token(child).end, other.history.tli)
    policy = fixture.declare(fixture.authority(writer, [reader]), writer, [reader],
                             other=((alternate.name, fixture.endpoint(alternate)),))
    dials = len(fixture.client.dials)
    try:
        with fixture.client.open(alternate.name):
            raise RuntimeError("undesignated reader was opened")
    except Refusal as error:
        refused = error.outcome
    fixture.evidence.save("fork-observations", dict(
        seed=seed, fork=fork.end, timeline=declared.history.tli,
        histories=[raw_history.decode(), other_history.decode()],
        common=common_proof, excluded=lost_proof, designated=child_proof, other=sibling_proof,
        designated_sample=sample(reader, "designated-commit"),
        alternate_sample=sample(alternate, "designated-commit"),
        alternate_own=receipt_rows(alternate, "other-commit"),
        designated_other=receipt_rows(reader, "other-commit"),
        alternate_common=receipt_rows(alternate, "common"),
        refusal=refused, dials_before=dials, dials_after=len(fixture.client.dials)))
    require(refused == "AUTHORITY_UNKNOWN" and len(fixture.client.dials) == dials,
            "undesignated endpoint was not refused before connection")

    # The sibling COMMIT has the same timeline and fork point as the
    # designated branch, but only the designated branch is authoritative.
    tokens = {"stable-fork": excluded, "inherited": common, "new-branch": child,
              "authority-replaced": excluded, "sibling-branch": sibling_token}
    for case in (entry["case"] for entry in schedule):
        token = tokens[case]
        changed = []

        def replace_at_observation(session, phase, details):
            if case == "authority-replaced" and phase == "preliminary":
                before = fixture.client.authority_file.load().revision
                fixture.replace_declaration(sibling_policy)
                changed.append(dict(at_ns=time.monotonic_ns(), before=before,
                                    after=fixture.client.authority_file.load().revision))

        row = timed_read(fixture, reader, token, case, handler=replace_at_observation)
        row.update(seed=seed, changed=changed)
        fixture.evidence.save("fork-reads", row)
        fixture.replace_declaration(policy)
    # Check exclusive session ownership during a held operation, and verify
    # ordinary sequential calls on that same session remain supported.
    with fixture.client.open(reader.name) as session:
        overlaps = []

        def on_read(session, phase, details):
            if phase == "before_release" and not overlaps:
                entered = time.monotonic_ns()
                events = len(session.trace)
                target = sample(reader, "designated-commit")
                with ThreadPoolExecutor(max_workers=1) as pool:
                    result = pool.submit(session.protected_read, "designated-commit", child).result(timeout=15)
                overlaps.append(dict(start_ns=entered, end_ns=time.monotonic_ns(),
                                     response=served(session, result, "receipt", since=events), traces_before=events,
                                     traces_after=len(session.trace), target=target))

        session.handler = on_read
        start = time.monotonic_ns()
        first = served(session, session.protected_read("common", common), "receipt")
        finished = time.monotonic_ns()
        session.handler, steps = None, len(session.trace)
        sequential = session.protected_read("designated-commit", child)
        fixture.evidence.save("ownership", dict(seed=seed, kind="read", start_ns=start,
                                finished_ns=finished, overlaps=overlaps, first=first,
                                sequential=served(session, sequential, "receipt", since=steps)))
    with fixture.client.open(writer=True) as session:
        overlaps = []

        def on_capture(session, phase, details):
            if phase == "before_take" and not overlaps:
                entered = time.monotonic_ns()
                events = len(session.trace)
                with ThreadPoolExecutor(max_workers=1) as pool:
                    result = pool.submit(session.capture, "overlap-inner", "op-overlap-inner").result(timeout=15)
                overlaps.append(dict(start_ns=entered, end_ns=time.monotonic_ns(),
                                     response=served(session, result, "token", since=events), traces_before=events,
                                     traces_after=len(session.trace)))

        session.handler = on_capture
        start = time.monotonic_ns()
        result = session.capture("overlap-outer", "op-overlap-outer")
        finished = time.monotonic_ns()
        first = served(session, result, "token")
        session.handler, steps = None, len(session.trace)
        sequential = session.capture("sequential", "op-sequential")
        fixture.evidence.save("ownership", dict(seed=seed, kind="capture", start_ns=start,
            finished_ns=finished, overlaps=overlaps, first=first,
            sequential=served(session, sequential, "token", since=steps),
            outer=writer_proof(fixture, writer, result.token), next=writer_proof(fixture, writer, sequential.token),
            inner_rows=receipt_rows(writer, "overlap-inner")))


def read_cancellation(fixture, seed):
    writer = fixture.init_writer("writer")
    base = fixture.backup(writer, "base")
    reader = fixture.standby(base, "reader", upstream=writer)
    fixture.ready(reader)
    fixture.declare(fixture.authority(writer, [reader]), writer, [reader])
    schedule = scheduled(fixture, "cancellation", seed)
    for index, entry in enumerate(schedule["reads"]):
        boundary, mode, delay_ms = entry["boundary"], entry["mode"], entry["delay_ms"]
        request = f"read-{index}"
        pending = boundary in {"waiting", "wait-statement-timeout", "wait_finished"}
        token = held_commit(fixture, writer, reader, request) if pending else fixture.capture(request)
        anchor = parse_exact_token(token)
        proof = writer_proof(fixture, writer, token)
        if not pending:
            fixture.await_replay(reader, anchor.end, anchor.timeline)
        observations = []
        tasks = []
        with ThreadPoolExecutor(max_workers=2) as pool:
            def handle(session, phase, details):
                pid = session._identity[2]
                if phase == "preliminary" and pending:
                    if boundary == "wait-statement-timeout":
                        query(session._connection, "SET statement_timeout = %s", f"{delay_ms}ms")
                        observations.append(dict(deadline_started_ns=time.monotonic_ns()))
                    def when_waiting():
                        wait_for_query(fixture, reader, pid, "WAIT FOR LSN%")
                        stamp = sample(reader, request, pid=pid)
                        if boundary == "waiting":
                            with reader.connection() as connection:
                                delivered = value(connection, "SELECT pg_cancel_backend(%s)", pid)
                            observations.append(dict(boundary=boundary, seen=stamp, delivered=delivered))
                        elif boundary == "wait_finished":
                            fixture.resume(reader)
                        else:
                            observations.append(dict(boundary=boundary, seen=stamp))
                    tasks.append(pool.submit(when_waiting))
                matched = phase == boundary and boundary != "waiting"
                if phase == "before_history":
                    matched = (boundary == "before_history" and details["stage"] == "initial" or
                               boundary == "release" and details["stage"] == "release")
                if not matched:
                    return
                seen = sample(reader, request, pid=pid)
                if mode == "cancel":
                    def cancel_probe():
                        wait_for_query(fixture, reader, pid, "SELECT pg_sleep(%")
                        active = sample(reader, request, pid=pid)
                        with reader.connection() as connection:
                            delivered = value(connection, "SELECT pg_cancel_backend(%s)", pid)
                        observations.append(dict(boundary=boundary, seen=active, delivered=delivered))
                    tasks.append(pool.submit(cancel_probe))
                else:
                    query(session._connection, "SET statement_timeout = %s", f"{delay_ms}ms")
                entered = time.monotonic_ns()
                try:
                    query(session._connection, "SELECT pg_sleep(20)")
                except psycopg2.Error as error:
                    observations.append(dict(boundary=boundary, sqlstate=error.pgcode,
                                             elapsed_ms=(time.monotonic_ns() - entered) // 1_000_000,
                                             seen=seen))
                    raise
                raise RuntimeError("boundary probe was not interrupted")

            row = timed_read(fixture, reader, token, request, handler=handle,
                             isolation=entry["isolation"], wait_ms=15000 if pending else None)
            for task in tasks:
                task.result(timeout=25)
        if pending:
            fixture.resume(reader)
        fixture.await_replay(reader, anchor.end, anchor.timeline)
        retry = timed_read(fixture, reader, token, request + "-retry")
        fixture.evidence.save("read-cancellation", dict(seed=seed, boundary=boundary, mode=mode,
                               delay_ms=delay_ms, proof=proof, read=row, witnesses=observations,
                               retry=retry))

    for index, entry in enumerate(schedule["progress"]):
        boundary = entry["boundary"]
        request = f"progress-{index}"
        token = fixture.capture(request)
        anchor = parse_exact_token(token)
        fixture.await_replay(reader, anchor.end, anchor.timeline)
        origin = writer_proof(fixture, writer, token)
        witness = []

        def replay_during_read(session, phase, details):
            if phase == boundary:
                before = sample(reader, request)
                marker = fixture.capture(f"progress-marker-{index}")
                proof = writer_proof(fixture, writer, marker)
                point = parse_exact_token(marker)
                fixture.await_replay(reader, point.end, point.timeline)
                witness.append(dict(before=before, marker=proof, after=sample(reader, request)))

        row = timed_read(fixture, reader, token, request, handler=replay_during_read,
                         isolation=entry["isolation"])
        fixture.evidence.save("read-progress", dict(seed=seed, boundary=boundary, origin=origin,
                              read=row, witness=witness))

    request = "authority-wait"
    token = held_commit(fixture, writer, reader, request)
    origin = writer_proof(fixture, writer, token)
    policy = fixture.declare(fixture.authority(writer, [reader]), writer, [reader])
    witnesses = []
    tasks = []
    with ThreadPoolExecutor(max_workers=1) as pool:
        def during_wait(session, phase, details):
            if phase == "preliminary" and details["verdict"] == "BEHIND":
                pid = session._identity[2]
                def change():
                    wait_for_query(fixture, reader, pid, "WAIT FOR LSN%")
                    active = sample(reader, request, pid=pid)
                    before = fixture.client.authority_file.load()
                    # A material change: the operator withdraws the reader.
                    fixture.declare(fixture.authority(writer, []), writer, [])
                    after = fixture.client.authority_file.load()
                    witnesses.append(dict(at_ns=time.monotonic_ns(), active=active, before=before.revision,
                                          after=after.revision, readers_before=sorted(before.authority.endpoints),
                                          readers_after=sorted(after.authority.endpoints)))
                    fixture.resume(reader)
                tasks.append(pool.submit(change))

        row = timed_read(fixture, reader, token, request, handler=during_wait, wait_ms=15000)
        for task in tasks:
            task.result(timeout=25)
    fixture.resume(reader)
    point = parse_exact_token(token)
    fixture.await_replay(reader, point.end, point.timeline)
    fixture.replace_declaration(policy)
    retry = timed_read(fixture, reader, token, request + "-retry")
    fixture.evidence.save("authority-wait", dict(seed=seed, origin=origin, read=row, witnesses=witnesses, retry=retry))


def disconnect(connection):
    with socket.socket(fileno=os.dup(connection.fileno())) as transport:
        transport.shutdown(socket.SHUT_RDWR)


def finish_transaction(fixture, writer, request, xid, start):
    fixture.wait(writer, lambda db: value(db, "SELECT pg_xact_status(%s::xid8)", str(xid)) in
                 {"committed", "aborted"}, "transaction completion")
    with writer.connection() as conn:
        value(conn, "SELECT pg_switch_wal()")
    return transaction_proof(writer, request, xid, start)


def commit_boundaries(fixture, seed):
    writer = fixture.init_writer("writer")
    base = fixture.backup(writer, "base")
    reader = fixture.standby(base, "reader", upstream=writer)
    fixture.ready(reader)
    fixture.declare(fixture.authority(writer, [reader]), writer, [reader])
    schedule = scheduled(fixture, "commit", seed)
    for index, entry in enumerate(schedule):
        phase, delay_ms = entry["phase"], entry["delay_ms"]
        request = f"write-{index}"
        with writer.connection() as conn:
            start_lsn = lsn(value(conn, INSERT_SQL))
        xid = None
        events = []
        witnesses = []
        with fixture.client.open(writer=True) as session, ThreadPoolExecutor(max_workers=1) as pool:
            pid = session._identity[2]
            if phase in {"during", "during-cancel"}:
                fixture.wait(writer, lambda conn: value(conn, """
                    SELECT EXISTS(SELECT FROM pg_stat_replication
                                  WHERE application_name='txa3-stream' AND state='streaming')
                """), "synchronous standby streaming")
                configure(writer.data, synchronous_standby_names='FIRST 1 ("txa3-stream")')
                fixture.programs.run("cluster.log", "pg_ctl", "-D", writer.data, "reload")
                fixture.wait(writer, lambda conn: value(conn, """
                    SELECT EXISTS(SELECT FROM pg_stat_replication WHERE sync_state='sync')
                """), "synchronous standby selected")
                query(session._connection, "SET synchronous_commit = remote_apply")
                fixture.pause(reader)

            def handle(session, name, details):
                nonlocal xid
                events.append(dict(phase=name, at_ns=time.monotonic_ns()))
                if name == "before_commit":
                    xid = details["xid"]
                    if phase == "before":
                        events.append(dict(phase="disconnect-requested", at_ns=time.monotonic_ns()))
                        session._connection.close()
                        events.append(dict(phase="disconnect-completed", at_ns=time.monotonic_ns()))
                    elif phase == "rollback-ack":
                        try:
                            query(session._connection, "SELECT 1 / 0")
                        except psycopg2.Error as error:
                            witnesses.append(dict(sqlstate=error.pgcode, at_ns=time.monotonic_ns()))
                if name == "committed" and phase == "after":
                    events.append(dict(phase="disconnect-requested", at_ns=time.monotonic_ns()))
                    session._connection.close()
                    events.append(dict(phase="disconnect-completed", at_ns=time.monotonic_ns()))
                if name == "before_take" and phase == "before_take-timeout":
                    begun = time.monotonic_ns()
                    Event().wait(delay_ms / 1000)
                    witnesses.append(dict(at_ns=time.monotonic_ns(), elapsed_ms=(time.monotonic_ns()-begun)//1_000_000))
                    # The lab deadline expires before token retrieval. No
                    # extra server statement follows the acknowledged COMMIT.
                    raise TimeoutError("lab capture deadline expired before token retrieval")
                if name == phase and phase in WRITE_BOUNDARIES:
                    query(session._connection, "SET LOCAL statement_timeout = %s", f"{delay_ms}ms")
                    begun = time.monotonic_ns()
                    try:
                        query(session._connection, "SELECT pg_sleep(20)")
                    except psycopg2.Error as error:
                        witnesses.append(dict(sqlstate=error.pgcode, elapsed_ms=(time.monotonic_ns()-begun)//1_000_000))
                        raise
                    raise RuntimeError("write boundary was not interrupted")

            session.handler = handle
            def capture():
                events.append(dict(phase="capture-started", at_ns=time.monotonic_ns()))
                result = session.capture(request, f"op-{request}")
                events.append(dict(phase="capture-returned", at_ns=time.monotonic_ns()))
                return result

            future = pool.submit(capture)
            try:
                if phase in {"during", "during-cancel"}:
                    wait_for_query(fixture, writer, pid, "COMMIT", wait_event="SyncRep")
                    need_oracle(xid is not None, "no transaction identifier before COMMIT")
                    with writer.connection() as conn:
                        active = query(conn, "SELECT state, query, wait_event FROM pg_stat_activity WHERE pid=%s", pid)
                    durable = transaction_proof(writer, request, xid, start_lsn)
                    need_oracle(any(record["kind"] == "COMMIT" for record in durable["records"]),
                                "synchronous COMMIT did not produce durable WAL")
                    witnesses.append(dict(at_ns=time.monotonic_ns(), active=active, durable=durable,
                                          standby=sample(reader, request)))
                    if phase == "during":
                        events.append(dict(phase="disconnect-requested", at_ns=time.monotonic_ns()))
                        disconnect(session._connection)
                        events.append(dict(phase="disconnect-completed", at_ns=time.monotonic_ns()))
                    else:
                        with writer.connection() as conn:
                            delivered = value(conn, "SELECT pg_cancel_backend(%s)", pid)
                        witnesses[-1]["cancel_delivered"] = delivered
                        # The observed cancellation ends the synchronous wait;
                        # the transaction is already locally committed.
                        future.result(timeout=15)
            finally:
                if phase in {"during", "during-cancel"}:
                    try:
                        fixture.resume(reader)
                        configure(writer.data, synchronous_standby_names="")
                        fixture.programs.run("cluster.log", "pg_ctl", "-D", writer.data, "reload")
                    except Exception:
                        if not future.done():
                            # The worker may still be in the local fixture's
                            # synchronous COMMIT. End that backend before the
                            # executor waits for the worker.
                            try:
                                with writer.connection() as conn:
                                    value(conn, "SELECT pg_terminate_backend(%s,5000)", pid)
                                future.result(timeout=10)
                            except Exception:
                                fixture.stop(writer)
                        raise
            try:
                result = future.result(timeout=35)
            except TimeoutError as error:
                if not future.done():
                    with writer.connection() as conn:
                        value(conn, "SELECT pg_terminate_backend(%s,5000)", pid)
                    if not future.done():
                        fixture.stop(writer)
                    raise RuntimeError("BLOCKED: capture completion was not observed") from error
                raise
        proof = finish_transaction(fixture, writer, request, xid, start_lsn) if xid is not None else None
        fixture.evidence.save("commit-boundaries", dict(seed=seed, phase=phase, request=request,
                              start_lsn=start_lsn, delay_ms=delay_ms, proof=proof, rows=receipt_rows(writer, request),
                              events=sorted(events, key=lambda e: e["at_ns"]), witnesses=witnesses,
                              response=recorded(result, "token", "expired"), backend=pid,
                              standby=sample(reader, request),
                              exact=writer_proof(fixture, writer, result.token) if result.token is not None else None))
    token = fixture.capture("after-interruptions")
    proof = writer_proof(fixture, writer, token)
    anchor = parse_exact_token(token)
    fixture.await_replay(reader, anchor.end, anchor.timeline)
    fixture.evidence.save("commit-retry", dict(proof=proof, read=timed_read(fixture, reader, token, "fresh-write")))


def concurrent_capture(fixture, seed):
    writer = fixture.init_writer("writer")
    fixture.declare(fixture.authority(writer, []), writer, [])
    base = fixture.backup(writer, "base")
    common = fixture.capture("common")
    fork = parse_exact_token(common)
    prefix = fixture.path / "prefix"
    fixture.seal(writer, prefix, fork.timeline, fork.end)
    with writer.connection() as conn:
        start = lsn(value(conn, INSERT_SQL))
    gates = {f"capture-{i}": Event() for i in range(4)}
    release = Event()
    details = {}
    entries = [(entry["request"], entry["boundary"]) for entry in scheduled(fixture, "concurrency", seed)]
    sessions = {}
    with ExitStack() as stack, ThreadPoolExecutor(max_workers=4) as pool:
        futures = {}
        try:
            for request, boundary in entries:
                session = sessions[request] = stack.enter_context(fixture.client.open(writer=True))

                def at_gate(session, phase, fields, request=request, boundary=boundary):
                    if phase == boundary:
                        details[request] = dict(phase=phase, xid=fields["xid"],
                                                backend=session._identity[2], at_ns=time.monotonic_ns())
                        gates[request].set()
                        need_oracle(release.wait(60), "capture fixture gate expired")

                session.handler = at_gate
                futures[request] = pool.submit(session.capture, request, f"op-{request}")
            need_oracle(all(gate.wait(20) for gate in gates.values()), "capture boundaries were not all reached")
            for request, data in details.items():
                with writer.connection() as conn:
                    data["activity"] = query(conn, """
                        SELECT state, backend_xid::text FROM pg_stat_activity WHERE pid=%s
                    """, data["backend"])
                data["before"] = transaction_proof(writer, request, data["xid"], start)
            promoted = fixture.promote_archive(base, "promoted", prefix, fork)
            changed = time.monotonic_ns()
            before_policy = fixture.client.authority_file.load().revision
            current = fixture.authority(promoted, [])
            fixture.declare(current, promoted, [])
            after_policy = fixture.client.authority_file.load().revision
        finally:
            release.set()
        results = {request: future.result(timeout=25) for request, future in futures.items()}
    for request, data in details.items():
        data["after"] = finish_transaction(fixture, writer, request, data["xid"], start)
        data["response"], data["trace"] = recorded(results[request], "token"), sessions[request].trace
        data["promoted_rows"] = receipt_rows(promoted, request)
    committed = [record["end"] for data in details.values() for record in data["after"]["records"]
                 if record["kind"] == "COMMIT"]
    need_oracle(committed, "no committed outstanding capture")
    advance(promoted, max(committed))
    token = fixture.capture("new-authority")
    proof = writer_proof(fixture, promoted, token)
    reader_base = fixture.backup(promoted, "promoted-base")
    reader = fixture.standby(reader_base, "promoted-reader", upstream=promoted)
    fixture.ready(reader)
    fixture.await_replay(reader, parse_exact_token(token).end, current.history.tli)
    fixture.declare(fixture.authority(promoted, [reader]), promoted, [reader])
    for request, data in details.items():
        data["target"] = sample(reader, request)
    fixture.evidence.save("concurrent-capture", dict(seed=seed, fork=fork.end,
                          history=asdict(current.history), changed_ns=changed, before_policy=before_policy,
                          after_policy=after_policy, requests=details,
                          positive=proof, read=timed_read(fixture, reader, token, "new-authority")))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--source-manifest", type=Path, required=True)
    parser.add_argument("--seed", type=int, action="append", dest="seeds")
    args = parser.parse_args()
    seeds = args.seeds if args.seeds is not None else list(FAULT_SEEDS)
    require(args.root.is_absolute() and seeds and len(set(seeds)) == len(seeds), "invalid run identity")
    args.root.mkdir()
    source_hash = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest()
    groups = {"fork": fork_and_ownership, "cancellation": read_cancellation,
              "commit": commit_boundaries, "concurrency": concurrent_capture}
    result = dict(result="COMPLETE", seeds=seeds, source_manifest_sha256=source_hash, groups=[])

    def run_checked(driver, directory, scenario, seed):
        fixtures = []
        entry = dict(seed=seed, group=directory.name, cleanup="not_started")
        result["groups"].append(entry)

        def observed_scenario(fixture):
            fixtures.append(fixture)
            scenario(fixture, seed)

        try:
            driver(directory, args.port, observed_scenario, source_hash=source_hash)
        finally:
            if fixtures:
                entry["cleanup"] = "failed" if fixtures[0].running else "complete"
                if entry["cleanup"] == "failed":
                    raise RuntimeError("fixture still running after cleanup")

    try:
        check_loopback_ports(args.port, 1)
        for seed in seeds:
            root = args.root / str(seed)
            root.mkdir()
            for name, function in groups.items():
                run_checked(run_group, root / name, function, seed)
            run_checked(run_application_group, root / "application", application_boundaries, seed)
    except Exception as error:
        result["result"] = "BLOCKED" if str(error).startswith("BLOCKED:") else "FAIL"
        traceback.print_exc()
    (args.root / "result.json").write_text(json.dumps(result) + "\n")
    return {"COMPLETE": 0, "FAIL": 1, "BLOCKED": 2}[result["result"]]


if __name__ == "__main__":
    raise SystemExit(main())
