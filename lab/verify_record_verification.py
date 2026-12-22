"""Focused B6 standby WAL checks using the existing disposable lineage fixtures."""

import argparse
import json
import random
import shutil
import statistics
import time
from dataclasses import asdict
from pathlib import Path

from capture_boundaries import configure
from capture_oracle import Evidence, FLUSH_SQL, INSERT_SQL, LOW_XID, Lab, lsn, need_oracle, query, value
from lineage import Point
from lineage_controls import history_cases, identical_timeline, incarnation_controls, reused_anchor
from lineage_lab import Fixture, PORTS_PER_SEED, add_anchors, advance, decode, observational_read, segment_name
from record_verification import MISMATCH, PRIVILEGE_UNKNOWN, VERIFIED, WAL_UNKNOWN, gate_release, record_verified
from verify_lineage import check_loopback_ports, fork_proof, initial_writer, lossless, observe_lossy, promote_lossless


def named_cases(fixture, seed):
    _, base, stale, prefix, full, common, lost, watermarks = initial_writer(
        fixture, seed, 100 + seed.randrange(4), 12 + seed.randrange(5)
    )
    fork = common[-1]
    writer = fixture.promote_archive(base, "authority-writer", prefix, fork)
    inherited = fixture.authority(writer, [stale])
    before, _, _ = observational_read(fixture, "T35-inside", stale, inherited, common, "SATISFIED")
    need_oracle(before.completed == Point(fork.end, 1), "T35 positive missed the inherited prefix")
    fixture.stop(stale)

    alternate = promote_lossless(fixture, base, full, lost[-1])
    alternate_lab = Lab(fixture.evidence, alternate.data, alternate.port, alternate.db)
    foreign, = add_anchors(alternate_lab, seed, "foreign-origin", 1)
    fixture.stop(alternate)

    advance(writer, foreign.end)
    writer_lab = Lab(fixture.evidence, writer.data, writer.port, writer.db)
    current = add_anchors(writer_lab, seed, "authority", 2)
    archive = fixture.path / "authority-archive"
    shutil.copytree(prefix, archive)
    fixture.seal(writer, archive, 2, current[-1].end)
    reader = fixture.standby(base, "authority-standby", archive=archive, upstream=writer)
    fixture.await_replay(reader, current[-1].end, 2)
    authority = fixture.authority(writer, [reader])
    reused_anchor(fixture, reader, authority, foreign)
    observe_lossy(fixture, "T11", reader, authority, common, lost)
    fork_proof(fixture, writer, prefix, full, archive, fork, watermarks[-1], current[-1].end)
    observe_lossy(fixture, "T12", reader, authority, common, lost)

    identical_timeline(fixture, base, prefix, writer, authority, fork, current[-1], seed)
    downstream = fixture.standby(base, "cascade", archive=archive, upstream=reader)
    fixture.await_replay(downstream, current[-1].end, 2)
    fixture.wait(downstream,
                 lambda conn: value(conn, "SELECT (SELECT sender_port FROM pg_stat_wal_receiver)") == reader.port,
                 "streaming through the cascade relay")
    cascading_authority = fixture.authority(writer, [downstream])
    observe_lossy(fixture, "T14", downstream, cascading_authority, common, lost, current)

    fixture.reconfigure_standby(reader, upstream=writer)
    fixture.reconfigure_standby(downstream, upstream=reader)
    fixture.stop(writer)
    fixture.programs.run("cluster.log", "pg_ctl", "-D", reader.data, "-w", "-t", "60", "promote")
    fixture.ready(reader, recovery=False)
    final = fixture.authority(reader, [downstream])
    need_oracle(final.history.tli == 3 and final.history.forks[0] == (1, fork.end) and
                final.history.forks[1][0] == 2 and final.history.forks[1][1] >= current[-1].end,
                "T13 did not inherit both parent intervals")
    grandchild = Lab(fixture.evidence, reader.data, reader.port, reader.db)
    latest = add_anchors(grandchild, seed, "grandchild", 2)
    fixture.await_replay(downstream, latest[-1].end, 3)
    observe_lossy(fixture, "T13", downstream, final, common, lost, current + latest)
    history_cases(fixture, downstream, final, common, current)

    fixture.seal(writer, archive, 2, final.history.forks[1][1])
    fixture.seal(reader, archive, 3, latest[-1].end)
    fixture.stop(downstream)
    archive_only = fixture.standby(base, "archive-only", archive=archive)
    final = fixture.authority(reader, [archive_only])
    replay = fixture.await_replay(archive_only, latest[-1].end, 3)
    need_oracle(replay.receiver_tli is None, "T15 unexpectedly used a WAL receiver")
    observe_lossy(fixture, "T15", archive_only, final, common, lost, current + latest)
    fixture.stop(archive_only)
    fixture.stop(reader)
    lossless(fixture, base, full, common, lost, seed, writer=alternate,
             conflicting=(authority, current))
    incarnation_controls(fixture, authority, common, seed)


def first_transaction(lab, case):
    with lab.connect() as writer, lab.connect() as observer:
        lab.warm(writer)
        start = value(observer, INSERT_SQL)
        attempt = lab.positive(writer, observer, case, "identical-first",
                               payload="same input from the stopped snapshot")
        (anchor,) = decode(lab, observer, [attempt], start, value(observer, FLUSH_SQL))
        return anchor


def same_record_interval(fixture):
    original = fixture.init_writer("collision-writer")
    fixture.stop(original)
    image = fixture.copy_node(original.data, "collision-image")
    restored = fixture.copy_node(image.data, "collision-restored")

    fixture.start(original)
    lost_lab = Lab(fixture.evidence, original.data, original.port, original.db)
    lost = first_transaction(lost_lab, "collision-before-restore")
    fixture.stop(original)

    fixture.start(restored)
    current_lab = Lab(fixture.evidence, restored.data, restored.port, restored.db)
    replacement = first_transaction(current_lab, "collision-after-restore")
    need_oracle(
        (lost.system, lost.database, lost.timeline, lost.ancestry, lost.request) ==
        (replacement.system, replacement.database, replacement.timeline, replacement.ancestry,
         replacement.request), "same-interval control lost its shared identity",
    )
    case = dict(original_token=lost.token, replacement_token=replacement.token)
    same = (lost.start, lost.end, lost.xid & LOW_XID) == (
        replacement.start, replacement.end, replacement.xid & LOW_XID
    )
    case["xid_and_lsn_coincide"] = same
    fixture.evidence.save("collision-input", case)
    need_oracle(same, "restored first transaction did not reproduce the original XID and COMMIT interval")
    need_oracle(lost.commit_time_us != replacement.commit_time_us, "collision COMMIT times coincide")

    standby = fixture.standby(image.data, "collision-standby", upstream=restored)
    fixture.await_replay(standby, replacement.end, replacement.timeline)
    with standby.connection() as conn:
        wrong = record_verified(conn, lost)
        correct = record_verified(conn, replacement)
    result = dict(case, original=asdict(wrong), replacement=asdict(correct),
                  gated=gate_release("SATISFIED", wrong))
    fixture.evidence.save("collision", result)
    need_oracle(wrong.outcome == MISMATCH and wrong.differences == ("commit_time_us",) and
                correct.outcome == VERIFIED and result["gated"] == MISMATCH,
                "the timestamp alone did not distinguish the original from the replacement COMMIT")
    return result


def retained_record(fixture, seed):
    writer = fixture.init_writer("retention-writer")
    with writer.connection() as conn:
        query(conn, "CREATE ROLE txa_b6_unprivileged NOLOGIN")
        query(conn, "VACUUM (DISABLE_PAGE_SKIPPING) pg_catalog.pg_authid")
    base = fixture.backup(writer, "retention-base")
    standby = fixture.standby(base, "retention-standby", upstream=writer, start=False)
    configure(standby.data, wal_keep_size="0", min_wal_size="2MB", max_wal_size="8MB", archive_mode="off")
    fixture.start(standby)
    fixture.ready(standby)
    lab = Lab(fixture.evidence, writer.data, writer.port, writer.db)

    began = time.monotonic()
    (anchor,) = add_anchors(lab, seed, "retention", 1)
    fixture.await_replay(standby, anchor.end, anchor.timeline)
    segment = standby.data / "pg_wal" / segment_name(anchor.timeline, anchor.start)
    with standby.connection() as conn, writer.connection() as source:
        settings, = query(conn, """
            SELECT current_setting('wal_keep_size'), current_setting('min_wal_size'),
                   current_setting('max_wal_size'), current_setting('checkpoint_timeout'),
                   current_setting('archive_mode'), current_setting('wal_segment_size')
        """)
        query(conn, "SET ROLE txa_b6_unprivileged")
        denied = record_verified(conn, anchor)
        query(conn, "RESET ROLE")
        query(conn, "SET ROLE pg_read_server_files")
        allowed = record_verified(conn, anchor)
        query(conn, "RESET ROLE")
        need_oracle(denied.outcome == PRIVILEGE_UNKNOWN and denied.sqlstate == "42501" and
                    gate_release("SATISFIED", denied) == PRIVILEGE_UNKNOWN and allowed.outcome == VERIFIED,
                    "the privilege control did not distinguish the ordinary and WAL inspection roles")

        costs = []
        for _ in range(64):
            start = time.perf_counter_ns()
            check = record_verified(conn, anchor)
            costs.append((time.perf_counter_ns() - start) // 1000)
            need_oracle(check.outcome == VERIFIED, "retained COMMIT was unreadable before WAL churn")
        latest_readable = dict(elapsed_ms=round((time.monotonic() - began) * 1000), wal_bytes_advanced=0)
        need_oracle(segment.is_file(), "the initial standby WAL segment does not exist")
        for batch in range(1, 17):
            for _ in range(3):
                value(source, "SELECT pg_logical_emit_message(false, 'b6-retention', repeat('w', 524288))")
                value(source, "SELECT pg_switch_wal()")
            query(source, "CHECKPOINT")
            flush = lsn(value(source, FLUSH_SQL))
            fixture.await_replay(standby, flush, anchor.timeline)
            query(conn, "CHECKPOINT")
            present = segment.is_file()
            result = record_verified(conn, anchor)
            sample = dict(batch=batch, elapsed_ms=round((time.monotonic() - began) * 1000),
                          wal_bytes_advanced=flush - anchor.end, wal_segment_present=present,
                          restartpoints_done=value(conn, "SELECT restartpoints_done FROM pg_stat_checkpointer"),
                          record_verified=asdict(result), gated=gate_release("SATISFIED", result))
            fixture.evidence.save("retention", sample)
            if not present:
                need_oracle(result.outcome == WAL_UNKNOWN and sample["gated"] == WAL_UNKNOWN,
                            "missing target WAL was accepted or lacked the typed unknown verdict")
                break
            need_oracle(result.outcome == VERIFIED, "segment remained present but the record could not be verified")
            latest_readable = sample
        else:
            need_oracle(False, "the standby did not recycle the target segment within 16 checkpoint batches")

    return dict(token=anchor.token, settings=dict(zip(
                    ("wal_keep_size", "min_wal_size", "max_wal_size", "checkpoint_timeout",
                     "archive_mode", "wal_segment_size"), settings, strict=True)),
                last_readable=latest_readable, first_missing=sample,
                unprivileged=asdict(denied), read_server_files=asdict(allowed),
                query_latency_us=dict(samples=len(costs), median=statistics.median(costs),
                                      p95=sorted(costs)[60], max=max(costs)))


def run_fixture(root, name, port, function):
    path = root / name
    path.mkdir()
    evidence = Evidence(path)
    fixture = Fixture(path, evidence, port, verify_records=True)
    try:
        return function(fixture)
    finally:
        fixture.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, default=21480)
    args = parser.parse_args()
    check_loopback_ports(args.port, 3)
    args.root.mkdir(parents=True)

    run_fixture(args.root, "b6-named", args.port, lambda fixture: named_cases(fixture, random.Random(41031)))
    collision = run_fixture(args.root, "b6-collision", args.port + PORTS_PER_SEED, same_record_interval)
    retention = run_fixture(args.root, "b6-retention", args.port + 2 * PORTS_PER_SEED,
                            lambda fixture: retained_record(fixture, random.Random(41031)))
    report = dict(result="PASS", collision=collision, retention=retention)
    (args.root / "result.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps(report, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
