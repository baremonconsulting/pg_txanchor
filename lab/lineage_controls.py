"""TXA-03 history, clone, rejoin and database incarnation controls."""

import hashlib
import shutil
import subprocess
from dataclasses import replace

from capture_oracle import Lab, lsn_text, need_oracle, query, require, value
from lineage import Authority, Point, history_bytes
from lineage_lab import add_anchors, advance, observational_read, recovery_options


def history_cases(fixture, reader, authority, common, new):
    tli = authority.history.tli
    filename = f"{tli:08X}.history"
    raw = history_bytes(reader.data / "pg_wal", tli)
    lines = [line for line in raw.splitlines() if line and not line.startswith(b"#")]
    require(tli == 3 and len(lines) == 2, "T16 requires two independently verified forks")
    root = fixture.path / "history-controls"
    root.mkdir()

    def trial(label, content, want, anchors):
        directory = root / label
        directory.mkdir()
        if content is not None:
            (directory / filename).write_bytes(content)
        before, after, _ = observational_read(fixture, label, reader, authority,
                                               anchors, want, history_dir=directory)
        require(before.backend == after.backend, f"{label} lost physical session")
        fixture.evidence.save("history-controls", dict(case=label, backend=after.backend,
                              files=sorted(p.name for p in directory.iterdir()),
                              history=content.decode() if content is not None else None))

    probes = [common[0], new[0]]
    trial("T16", None, "HISTORY_UNKNOWN", probes)
    trial("T16a-descendant-only", raw, "SATISFIED", probes)
    trial("T16a-unproved", lines[1] + b"\n", "HISTORY_UNKNOWN", probes)
    trial("T16b", b"one\tbroken LSN\n", "HISTORY_UNKNOWN", probes)
    trial("T16c", lines[1] + b"\n" + lines[0] + b"\n", "HISTORY_UNKNOWN", probes)
    wrong = f"1\t{lsn_text(authority.history.forks[0][1] + 8)}\tconflicting switchpoint\n".encode()
    trial("T16d", wrong + lines[1] + b"\n", "HISTORY_UNKNOWN", probes)


def rejoin_control(fixture, stale, writer, authority, common):
    isolated = fixture.copy_node(stale.data, "rejoin-control", **recovery_options(upstream=writer))
    require((isolated.data / "standby.signal").exists(), "old standby evidence does not retain standby mode")
    try:
        # A failed startup is also a negative control when PostgreSQL positively
        # attributes it to the old divergent recovery position.
        fixture.start(isolated)
    except subprocess.CalledProcessError:
        fixture.stop(isolated)
        log = (fixture.evidence.path / "rejoin-control.log").read_text()
        need_oracle(any(phrase in log for phrase in ("not a child of this server's history",
                                                     "requested timeline", "unexpected timeline ID")),
                    "T23 replica stopped without an independently explained timeline failure")
        fixture.evidence.status("T23", outcome="startup rejected divergent rejoin",
                                node=isolated.name)
        return
    before, _, _ = observational_read(fixture, "T23", isolated, authority, common,
                                       "UNSUPPORTED", unsupported=True)
    require(before.completed.tli == 1 and before.completed.end > common[-1].end,
            "T23 control lost the divergent replay witness")
    fixture.stop(isolated)


def reused_timeline(fixture, replica, old_authority, clone_authority, anchors):
    require(old_authority.system == clone_authority.system and
            old_authority.history.tli == clone_authority.history.tli == 2 and
            old_authority.history.forks != clone_authority.history.forks,
            "T17b did not create same-TLI branches with different switchpoints")
    # Exercise conflicting ancestry even if the operator initially recognizes this route.
    mixed = replace(old_authority, endpoints=frozenset({replica.port}))
    _, _, rows = observational_read(fixture, "T17b", replica, mixed, anchors, "HISTORY_UNKNOWN")
    require(all(row["baseline"]["numeric"] and row["baseline"]["strict_tli"] and
                row["receipt"] is None for row in rows), "T17b baselines did not accept the clone")
    fixture.evidence.save("history-conflict", dict(case="T17b", authority=old_authority.history.forks,
                          clone=clone_authority.history.forks, false_numeric=len(rows),
                          false_strict_tli=len(rows)))


def identical_timeline(fixture, base, prefix, original_writer, old_authority, fork, unique, seed):
    clone = fixture.promote_archive(base, "identical-writer", prefix, fork)
    before = fixture.authority(clone, [])
    ours = history_bytes(original_writer.data / "pg_wal", 2)
    theirs = history_bytes(clone.data / "pg_wal", 2)
    require(ours == theirs and before.history == old_authority.history and
            before.system == old_authority.system, "T17c did not reproduce identical history bytes")
    advance(clone, unique.end)
    lab = Lab(fixture.evidence, clone.data, clone.port, clone.db)
    fresh, = add_anchors(lab, seed, "clone-only", 1)
    archive = fixture.path / "identical-archive"
    shutil.copytree(prefix, archive)
    fixture.seal(clone, archive, 2, fresh.end)
    reader = fixture.standby(base, "identical-standby", archive=archive, upstream=clone)
    fixture.await_replay(reader, fresh.end, 2)
    _, _, rows = observational_read(fixture, "T17c", reader, old_authority,
                                      [unique, fork], "AUTHORITY_UNKNOWN")
    require(rows[0]["receipt"] is None and rows[1]["receipt"] is not None and
            rows[0]["baseline"]["numeric"] and rows[0]["baseline"]["strict_tli"],
            "T17c lacked a unique missing commit, shared ancestor or baseline sensitivity")
    fixture.evidence.save("identical-history", dict(case="T17c", sha256=hashlib.sha256(ours).hexdigest(),
                          history=ours.decode(), unique=unique.request, shared=fork.request))
    fixture.stop(reader)
    fixture.stop(clone)


def incarnation_controls(fixture, old_authority, common, seed):
    writer = fixture.init_writer("independent-system")
    with writer.connection() as conn:
        query(conn, "CREATE DATABASE txa3_identity")
    identity_writer = replace(writer, db="txa3_identity")
    with identity_writer.connection() as conn:
        query(conn, "CREATE EXTENSION pg_txanchor")
        query(conn, "CREATE EXTENSION pg_walinspect")
    old_lab = Lab(fixture.evidence, writer.data, writer.port, identity_writer.db)
    identity_token, = add_anchors(old_lab, seed, "same-name", 1)
    old_member = fixture.authority(identity_writer, [])
    with writer.connection() as conn:
        query(conn, "ALTER DATABASE txa3_identity RENAME TO txa3_retained_identity")
        query(conn, "CREATE DATABASE txa3_identity")
    with replace(writer, db="txa3_retained_identity").connection() as conn:
        require(int(value(conn, "SELECT full_xid FROM txanchor.capture_receipts WHERE request_id=%s",
                          identity_token.request)) == identity_token.xid,
                "T34 no retained original database receipt")
    backup = fixture.backup(writer, "identity-base")
    replica = fixture.standby(backup, "identity-standby", upstream=writer)
    fixture.ready(replica)
    replaced = replace(replica, db="txa3_identity")
    before, _, _ = observational_read(fixture, "T34", replaced,
                                      replace(old_member, endpoints=frozenset({replica.port})),
                                      [identity_token], "CLUSTER_MISMATCH", missing_receipts=True)
    require(before.system == old_member.system and before.database != old_member.database,
            "T34 fixture did not replace the database OID")
    observation, _, _ = observational_read(fixture, "T17a", replica, old_authority, common,
                                            "CLUSTER_MISMATCH")
    require(observation.system != old_authority.system, "T17a lacks independent system identifier")
    fixture.stop(replica)

    # A true stopped-data snapshot, restored without recovery.signal, reuses
    # the system identifier, database OID and timeline number across rollback.
    lab = Lab(fixture.evidence, writer.data, writer.port, writer.db)
    shared, = add_anchors(lab, seed, "snapshot-shared", 1)
    fixture.stop(writer)
    restored = fixture.copy_node(writer.data, "snapshot-restored")
    fixture.start(writer)
    original, = add_anchors(lab, seed, "snapshot-lost", 1)
    authority = fixture.authority(writer, [])
    fixture.stop(writer)
    fixture.start(restored)
    rolled_back = fixture.authority(restored, [])
    require((rolled_back.system, rolled_back.database, rolled_back.history) ==
            (authority.system, authority.database, authority.history), "T34b did not reuse identity and TLI")
    advance(restored, original.end)
    snapshot_lab = Lab(fixture.evidence, restored.data, restored.port, restored.db)
    child, = add_anchors(snapshot_lab, seed, "snapshot-replacement", 1)
    replica = fixture.standby(fixture.backup(restored, "snapshot-base"),
                              "snapshot-standby", upstream=restored)
    fixture.await_replay(replica, child.end, authority.history.tli)
    _, _, rows = observational_read(fixture, "T34b", replica, authority, [original, shared],
                                      "UNSUPPORTED", unsupported=True)
    require(rows[0]["baseline"]["numeric"] and rows[0]["baseline"]["strict_tli"] and
            rows[0]["receipt"] is None and rows[1]["receipt"] is not None,
            "T34b lacks numeric sensitivity and retained shared receipt")
    fixture.stop(replica)
    fixture.stop(restored)
