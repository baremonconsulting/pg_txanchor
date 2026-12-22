"""TXA-03 seeded PostgreSQL 19 promotion and operator-authority proof."""

import argparse
import gzip
import hashlib
import json
import random
import shutil
import socket
import traceback
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path

from audit_lineage import audit_seed, rows
from capture_oracle import Evidence, FLUSH_SQL, INSERT_SQL, LOW_XID, Lab, lsn, lsn_text, need_oracle, query, require, value, xid
from lineage import Point
from lineage_controls import (
    history_cases, identical_timeline, incarnation_controls, rejoin_control, reused_anchor,
    reused_timeline,
)
from lineage_lab import (
    Fixture, PORTS_PER_SEED, SEGMENT, add_anchors, advance, decode, observational_read, observe,
    replay_breakpoint, segment_name,
)


def initial_writer(fixture, seed, count, losses):
    w = fixture.init_writer("old-writer")
    base = fixture.backup(w, "old-base")
    stale = fixture.standby(base, "old-standby", upstream=w)
    fixture.ready(stale)
    lab = Lab(fixture.evidence, w.data, w.port, w.db)
    prefix = fixture.path / "parent-prefix"
    full = fixture.path / "old-wal"
    with lab.connect() as writer, lab.connect() as observer, lab.connect() as marker_conn:
        lab.warm(writer)
        lab.warm(marker_conn)
        start = value(observer, INSERT_SQL)
        attempts = []
        write_load = getattr(fixture, "write_load", None)
        with (write_load(w) if write_load is not None else nullcontext()):
            for i in range(count - 1):
                attempts.append(lab.positive(writer, observer, "common", f"common-{i:03d}",
                                             savepoints=seed.randrange(2), payload="p" * seed.randrange(13, 420)))
        marker = lab.attempt(marker_conn, "marker", "marker")
        lab.begin(marker_conn, marker)
        lab.write(marker_conn, marker)
        marker.top = xid(marker_conn)
        capture_fork = getattr(fixture, "capture_fork", None)
        if capture_fork is None:
            attempts.append(lab.positive(writer, observer, "common", "fork", payload="fork witness"))
            fork = lsn(value(observer, INSERT_SQL))
        else:
            attempt, fork = capture_fork(lab, writer, observer)
            attempts.append(attempt)
        fixture.await_replay(stale, fork, 1)
        with stale.connection() as conn:
            query(conn, "SELECT pg_wal_replay_pause()")
        fixture.wait(stale, lambda c: value(c, "SELECT pg_get_wal_replay_pause_state()") == "paused",
                     "paused at the inherited prefix")
        with stale.connection() as conn:
            initial = observe(stale, conn)
        need_oracle(initial.completed == Point(fork, 1), "stale standby missed the exact fork barrier")
        fixture.seal(w, prefix, 1, fork)

        query(marker_conn, "COMMIT")
        lab.take(marker_conn, observer, marker)
        lost = [marker]
        for i in range(losses - 1):
            lost.append(lab.positive(writer, observer, "lost", f"lost-{i:03d}",
                                     savepoints=seed.randrange(2), payload="l" * seed.randrange(17, 510)))
        end = value(observer, FLUSH_SQL)
        anchors = decode(lab, observer, attempts + lost, start, end)
        common, excluded = anchors[:count], anchors[count:]
        need_oracle(common[-1].end == fork, "last common COMMIT did not end at the selected cutoff")
        verify_placement = getattr(fixture, "verify_fork_placement", None)
        if verify_placement is not None:
            verify_placement(common[-1])
        first = query(observer, """
            SELECT start_lsn, end_lsn, resource_manager, record_type, xid::text
            FROM pg_get_wal_records_info(%s, %s)
            WHERE start_lsn >= %s ORDER BY start_lsn LIMIT 1
            """, lsn_text(fork), end, lsn_text(fork))
        expected_first = excluded[0]
        need_oracle(len(first) == 1 and tuple(map(lsn, first[0][:2])) ==
                    (expected_first.start, expected_first.end) and
                    first[0][2:] == ("Transaction", "COMMIT", str(expected_first.xid & LOW_XID)),
                    "T35 marker COMMIT is not the first record past the fork")
        watermarks = []
        for _ in common:
            emitted = value(observer, "SELECT pg_logical_emit_message(false,'txa3-watermark',repeat('w',%s))",
                            seed.randrange(19, 110))
            measured = lsn(value(observer, INSERT_SQL))
            need_oracle(measured >= lsn(emitted) and (not watermarks or measured > watermarks[-1]),
                        "watermark did not advance after its independent WAL message")
            watermarks.append(measured)
        value(observer, "SELECT pg_switch_wal()")
        require(lsn(value(observer, FLUSH_SQL)) >= watermarks[-1], "watermark fixture was not flushed")
        fixture.seal(w, full, 1, watermarks[-1])
        fixture.evidence.save("fork-oracle", dict(fork=lsn_text(fork), marker=first[0],
                              lost_end=end, last_watermark=lsn_text(watermarks[-1]),
                              common_tokens=len(common), lost_tokens=len(excluded)))
        fixture.wait(stale, lambda c: lsn(value(c, "SELECT pg_last_wal_receive_lsn()")) >= watermarks[-1],
                     "receipt of the old WAL while paused")
    fixture.stop(w)
    return w, base, stale, prefix, full, common, excluded, watermarks


def fork_proof(fixture, node, prefix, full, child_archive, fork, origin_end, child_end):
    boundary = fork.end
    need_oracle(fork.start // SEGMENT == (boundary - 1) // SEGMENT and boundary % SEGMENT != 0,
                "T12 COMMIT did not end within the fork segment")
    old_name = segment_name(1, fork.start)
    new_name = segment_name(2, fork.start)
    orig = (full / old_name).read_bytes()
    copied = (child_archive / new_name).read_bytes()
    clipped = (prefix / old_name).read_bytes()
    start, stop = fork.start % SEGMENT, boundary % SEGMENT
    need_oracle(len(clipped) == SEGMENT and not any(clipped[stop:]) and orig[stop:] != clipped[stop:],
                "promotion archive did not exclude old post-fork WAL bytes")
    need_oracle(orig[start:stop] == copied[start:stop] == clipped[start:stop],
                "COMMIT bytes in the child segment failed provenance check")
    for tli, path in ((1, full), (2, child_archive)):
        log = f"T12-waldump-tli{tli}.log"
        fixture.programs.run(log, "pg_waldump", "-p", path, "-t", tli, "-s", lsn_text(fork.start),
                             "-x", fork.xid & LOW_XID, "-r", "Transaction", "-n", 1)
        txt = (fixture.evidence.path / log).read_text()
        need_oracle("desc: COMMIT" in txt and f"{fork.start & LOW_XID:08X}" in txt,
                    "archive WAL lacks the decoded inherited COMMIT")
    # Keep these synthetic archive segments with the private observations, outside
    # fixture-data. The independent auditor can rehash the actual bytes after the
    # stopped clusters and their archive directories have been reclaimed.
    proof_dir = fixture.evidence.path / "private-wal"
    proof_dir.mkdir(mode=0o700)
    segments = {}
    for role, archive, name, raw, through in (("origin", full, old_name, orig, origin_end),
                                              ("prefix", prefix, old_name, clipped, boundary),
                                              ("child", child_archive, new_name, copied, child_end)):
        (proof_dir / f"{role}.wal.gz").write_bytes(gzip.compress(raw, compresslevel=1, mtime=0))
        segments[role] = dict(archive=archive.name, segment=name,
                              through=lsn_text(through), sha256=hashlib.sha256(raw).hexdigest())
    fixture.evidence.save("fork-bytes", dict(origin_segment=old_name, child_segment=new_name,
                          start=lsn_text(fork.start), end=lsn_text(boundary), authority=node.name,
                          bytes_sha256=hashlib.sha256(orig[start:stop]).hexdigest(), segments=segments))


def stale_cases(fixture, stale, authority, common, lost):
    fork = common[-1].end
    marker = lost[0]
    matched, _, _ = observational_read(fixture, "T35-inside", stale, authority, common, "SATISFIED")
    require(matched.completed == Point(fork, 1), "stale positive missed the inherited prefix")
    with replay_breakpoint(fixture, stale, "T35", marker.end) as hit:
        def gate():
            with stale.connection() as conn:
                query(conn, "SELECT pg_wal_replay_resume()")
            hit()
        _, after, rows = observational_read(fixture, "T35-race", stale, authority, common,
                                            "TOPOLOGY_CHANGED", gate=gate, marker=marker)
        need_oracle(after.completed == Point(fork, 1) and after.started == Point(marker.end, 1),
                    "T35 did not pause after redo and before completed publication")
        require(all(all(row["baseline"].values()) and row["receipt"] for row in rows),
                "T35 completed-only and other baselines did not accept visible receipts")
        fixture.evidence.save("T35-gate", dict(fork=lsn_text(fork), marker=marker.request,
                              completed=lsn_text(after.completed.end), completed_tli=after.completed.tli,
                              started=lsn_text(after.started.end), started_tli=after.started.tli))
    fixture.await_replay(stale, lost[-1].end, 1)
    _, beyond, rows = observational_read(fixture, "T35-stale", stale, authority, common + lost,
                                         "TOPOLOGY_CHANGED")
    need_oracle(beyond.completed.end > fork and beyond.completed.tli == 1,
                "T35 stale standby did not complete WAL beyond the fork")
    require(all(row["receipt"] and row["baseline"]["numeric"] and row["baseline"]["strict_tli"]
                and row["baseline"]["local_ancestry"] for row in rows), "T35 stale baselines insensitive")
    fixture.evidence.status("T35", count=len(common), completed_and_started=True,
                            stale_count=len(rows), false_completed_only=len(common))
    fixture.stop(stale)


def observe_lossy(fixture, label, reader, authority, common, lost, additions=()):
    gone = {a.request for a in lost}
    expected = lambda a: "DIVERGED" if a.request in gone else "SATISFIED"
    _, _, rows = observational_read(fixture, label, reader, authority,
                                      [*common, *lost, *additions], expected)
    false_numeric = [row for row in rows if row["request"] in gone and row["baseline"]["numeric"]]
    require(len(false_numeric) == len(lost) and not any(row["receipt"] for row in false_numeric),
            f"{label} lacks numeric false acceptance for the lost receipts")
    fixture.evidence.save("negative-baseline", dict(case=label, accepts_missing=len(false_numeric)))


def cascading(fixture, base, prefix, relay, writer, fork, common, lost, new):
    downstream = fixture.standby(base, "cascade", archive=prefix)
    fixture.await_replay(downstream, fork.end, 1)
    authority = fixture.authority(writer, [downstream])
    with writer.connection() as conn:
        start, end, kind = query(conn, """
            SELECT start_lsn, end_lsn, record_type
            FROM pg_get_wal_records_info(%s, %s)
            WHERE start_lsn >= %s ORDER BY start_lsn LIMIT 1
            """, lsn_text(fork.end), value(conn, FLUSH_SQL), lsn_text(fork.end))[0]
    need_oracle(kind in ("END_OF_RECOVERY", "CHECKPOINT_SHUTDOWN"),
                f"first child record is {kind}, expected a timeline switch")
    with replay_breakpoint(fixture, downstream, "T14", lsn(end), preceding_end=fork.end) as hit:
        def gate():
            fixture.reconfigure_standby(downstream, archive=prefix, upstream=relay)
            hit()
        _, after, _ = observational_read(fixture, "T14-before-switch", downstream, authority,
                                          common, "SATISFIED", gate=gate)
        need_oracle(after.receiver_tli == 2 and after.started.tli == after.completed.tli == 1,
                    f"T14 did not separate receive timeline from both replay pairs: {after}")
        with downstream.connection() as conn:
            peer = value(conn, "SELECT sender_port FROM pg_stat_wal_receiver")
        require(peer == relay.port, "T14 did not stream through the relay")
        fixture.evidence.save("T14-gate", dict(switch_start=start, switch_end=end, kind=kind,
                              sender_port=peer, completed=after.completed.tli,
                              started=after.started.tli, received=after.receiver_tli))
    fixture.await_replay(downstream, new[-1].end, 2)
    observe_lossy(fixture, "T14", downstream, authority, common, lost, new)
    return downstream


def promote_lossless(fixture, base, full, last):
    writer = fixture.promote_archive(base, "lossless-writer", full, last)
    identity = fixture.authority(writer, [])
    need_oracle(identity.history.forks == ((1, last.end),), "T10 did not inherit every old COMMIT")
    return writer


def lossless(fixture, base, full, common, lost, seed, *, writer=None, conflicting=None):
    if writer is None:
        writer = promote_lossless(fixture, base, full, lost[-1])
    else:
        fixture.start(writer)
    if conflicting:
        advance(writer, conflicting[1][-1].end)
    lab = Lab(fixture.evidence, writer.data, writer.port, writer.db)
    latest, = add_anchors(lab, seed, "lossless", 1)
    archive = fixture.path / "lossless-archive"
    shutil.copytree(full, archive)
    fixture.seal(writer, archive, 2, latest.end)
    probe = fixture.standby(base, "lossless-standby", archive=archive, upstream=writer)
    fixture.await_replay(probe, latest.end, 2)
    authority = fixture.authority(writer, [probe])
    observational_read(fixture, "T10", probe, authority, common + lost, "SATISFIED")
    if conflicting:
        reused_timeline(fixture, probe, conflicting[0], authority, conflicting[1])
    fixture.stop(probe)
    fixture.stop(writer)


def run_scenario(fixture, random_seed, count, controls):
    seed = random.Random(random_seed)
    _, base, stale, prefix, full, common, lost, watermarks = initial_writer(
        fixture, seed, count + seed.randrange(4), 12 + seed.randrange(5))
    fork = common[-1]
    authority_writer = fixture.promote_archive(base, "authority-writer", prefix, fork)
    authority = fixture.authority(authority_writer, [stale])
    need_oracle(authority.history.tli == 2 and authority.history.forks == ((1, fork.end),),
                "B did not promote at the expected parent COMMIT end")
    stale_cases(fixture, stale, authority, common, lost)
    alternate_writer = foreign = None
    if controls:
        rejoin_control(fixture, stale, authority_writer, authority, common)
        alternate_writer = promote_lossless(fixture, base, full, lost[-1])
        alternate_lab = Lab(fixture.evidence, alternate_writer.data,
                            alternate_writer.port, alternate_writer.db)
        foreign, = add_anchors(alternate_lab, seed, "foreign-origin", 1)
        fixture.stop(alternate_writer)

    # Keep the new history advancing so the old numeric rule demonstrably accepts lost WAL.
    advance(authority_writer, max(watermarks[-1], foreign.end) if foreign else watermarks[-1])
    writer_lab = Lab(fixture.evidence, authority_writer.data, authority_writer.port, authority_writer.db)
    new = add_anchors(writer_lab, seed, "authority", 2)
    archive = fixture.path / "authority-archive"
    shutil.copytree(prefix, archive)
    fixture.seal(authority_writer, archive, 2, new[-1].end)
    reader = fixture.standby(base, "authority-standby", archive=archive, upstream=authority_writer)
    target = fixture.authority(authority_writer, [reader])
    fixture.await_replay(reader, new[-1].end, 2)
    if foreign:
        reused_anchor(fixture, reader, target, foreign)
    observe_lossy(fixture, "T11", reader, target, common, lost)
    fork_proof(fixture, authority_writer, prefix, full, archive, fork, watermarks[-1], new[-1].end)
    observe_lossy(fixture, "T12", reader, target, common, lost)
    _, _, marks = observational_read(fixture, "T27", reader, target,
                                    [replace(a, end=end, watermark=True)
                                     for a, end in zip(common, watermarks, strict=True)],
                                    "NOT_COVERED")
    require(all(r["receipt"] and r["baseline"]["numeric"] for r in marks),
            "T27 watermark control lost the surviving receipt or numeric sensitivity")

    downstream = cascading(fixture, base, prefix, reader, authority_writer, fork, common, lost, new)
    # After catch-up, streaming owns the tail segment. The earlier archive
    # contains bounded snapshots of that segment and must not supply it again.
    fixture.reconfigure_standby(reader, upstream=authority_writer)
    fixture.reconfigure_standby(downstream, upstream=reader)
    fixture.stop(authority_writer)
    fixture.programs.run("cluster.log", "pg_ctl", "-D", reader.data, "-w", "-t", "60", "promote")
    fixture.ready(reader, recovery=False)
    final = fixture.authority(reader, [downstream])
    need_oracle(final.history.tli == 3 and final.history.forks[0] == (1, fork.end) and
                final.history.forks[1][0] == 2 and final.history.forks[1][1] >= new[-1].end,
                "T13 did not inherit both verified parent intervals")
    next_lab = Lab(fixture.evidence, reader.data, reader.port, reader.db)
    latest = add_anchors(next_lab, seed, "grandchild", 2)
    fixture.await_replay(downstream, latest[-1].end, 3)
    observe_lossy(fixture, "T13", downstream, final, common, lost, new + latest)
    if controls:
        history_cases(fixture, downstream, final, common, new)

    fixture.seal(authority_writer, archive, 2, final.history.forks[1][1])
    fixture.seal(reader, archive, 3, latest[-1].end)
    fixture.stop(downstream)
    archive_only = fixture.standby(base, "archive-only", archive=archive)
    final = fixture.authority(reader, [archive_only])
    sample = fixture.await_replay(archive_only, latest[-1].end, 3)
    require(sample.receiver_tli is None, "T15 unexpectedly used a WAL receiver")
    if fixture.verify_records:
        # Keep the archive tail in place while pg_walinspect opens it.
        # Startup can otherwise replace the same tail file between attempts.
        fixture.pause(archive_only)
    observe_lossy(fixture, "T15", archive_only, final, common, lost, new + latest)
    fixture.stop(archive_only)
    fixture.stop(reader)
    lossless(fixture, base, full, common, lost, seed, writer=alternate_writer,
             conflicting=(authority, new) if controls else None)
    if controls:
        identical_timeline(fixture, base, prefix, authority_writer, authority, fork, new[-1], seed)
        incarnation_controls(fixture, authority, common, seed)


def verify_completed_fixture(evidence, identity):
    root = evidence.path
    data = root / "fixture-data"
    physical_root = data.resolve(strict=True)
    stats, mismatches = audit_seed(root, identity, rows(root, "writer")[0], defaultdict(list))
    require(not mismatches and stats["false_satisfied"] == stats["false_diverged"] == 0,
            f"{root.name}: seed audit failed before fixture cleanup")
    sealed = {Path(record["archive"]) / name: digest
              for record in rows(root, "wal-copies") for name, digest in record["files"]}
    need_oracle(sealed, f"{root.name}: sealed archive inventory is empty")
    for path, digest in sealed.items():
        need_oracle(path.resolve(strict=True).is_relative_to(physical_root) and
                    hashlib.sha256(path.read_bytes()).hexdigest() == digest,
                    f"{root.name}: final archive hash mismatch for {path.name}")
    return len(sealed)


def prune_completed_fixture(evidence, identity):
    verified = verify_completed_fixture(evidence, identity)
    root = evidence.path
    free = shutil.disk_usage(root).free
    shutil.rmtree(root / "fixture-data")
    evidence.save("storage", dict(phase="fixture pruned", verified_archive_files=verified,
                                  available_before=free, available_after=shutil.disk_usage(root).free))


def run_seed(root, seed, port, count, controls, prune_successful_fixtures=False, verify_records=False):
    root.mkdir(parents=True)
    e = Evidence(root)
    data = root
    if prune_successful_fixtures:
        data = root / "fixture-data"
        data.mkdir()
    fixture = Fixture(data, e, port, verify_records=verify_records)
    identity = dict(seed=seed, common_minimum=count, first_port=port, controls=controls,
                    verify_records=verify_records)
    e.save("run", identity)
    try:
        try:
            run_scenario(fixture, seed, count, controls)
        finally:
            fixture.close()
        if prune_successful_fixtures:
            prune_completed_fixture(e, identity)
    except Exception as error:
        e.save("failure", dict(error=repr(error), traceback=traceback.format_exc()))
        raise
    result = dict(seed=seed, evidence=str(root), result="PASS")
    print(json.dumps(result), flush=True)
    return result


def check_loopback_ports(first, runs):
    last = first + runs * PORTS_PER_SEED - 1
    require(runs > 0 and 1024 <= first <= last <= 65535, "invalid lab port block")
    port_range = Path("/proc/sys/net/ipv4/ip_local_port_range")
    try:
        low, high = map(int, port_range.read_text().split())
    except (OSError, ValueError) as error:
        raise RuntimeError("BLOCKED: cannot read the Linux ephemeral port range") from error
    need_oracle(last < low or first > high,
                f"loopback port block {first}-{last} overlaps the Linux ephemeral range {low}-{high}")
    for port in range(first, last + 1):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                listener.bind(("127.0.0.1", port))
            except OSError as error:
                raise RuntimeError(f"BLOCKED: loopback port {port} is unavailable: {error.strerror}") from error
    print(f"Checked loopback ports {first}-{last}, Linux ephemeral range {low}-{high}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--port", type=int, default=16500)
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument("--controls", action="store_true", help="run branch-identity controls in every seed")
    parser.add_argument("--verify-records", action="store_true", help="check the retained target WAL for B6")
    parser.add_argument("--prune-successful-fixtures", action="store_true",
                        help="release physical files after a successful seed audit")
    args = parser.parse_args()
    require(args.count >= 100, "G1-C2 requires at least 100 tracked exact tokens")
    require(0 < args.jobs <= args.runs, "invalid worker count")
    check_loopback_ports(args.port, args.runs)
    args.root.mkdir(parents=True)
    with ThreadPoolExecutor(max_workers=args.jobs) as executor:
        futures = []
        for i in range(args.runs):
            seed = args.seed + i
            futures.append(executor.submit(run_seed, args.root / f"s{seed}", seed,
                                           args.port + i * PORTS_PER_SEED, args.count, args.controls,
                                           args.prune_successful_fixtures, args.verify_records))
        results = [f.result() for f in futures]
    with (args.root / "run-summary.json").open("w") as out:
        json.dump(results, out, indent=2)
        out.write("\n")


if __name__ == "__main__":
    main()
