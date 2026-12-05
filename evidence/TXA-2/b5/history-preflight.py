import json
import os
import random
import shutil
import sys
from pathlib import Path

from capture_oracle import Evidence, Lab, NO_TOKEN, query, require, value
from lineage import HISTORY_LIMIT, ancestry_digest, parse_history
from lineage_controls import reused_anchor
from lineage_lab import Fixture, add_anchors, advance
from verify_lineage import check_loopback_ports, initial_writer, promote_lossless


def refused_history(lab, path):
    raw = path.read_bytes()
    correct = parse_history(lab.timeline, raw)
    backup = path.with_suffix(".txa-proof-original")
    path.rename(backup)
    outcomes = {}
    try:
        cases = {
            "missing": lambda: None,
            "oversize": lambda: path.write_bytes(b"#" * (HISTORY_LIMIT + 1)),
            "malformed": lambda: path.write_bytes(b"not a timeline entry\n"),
            "missing-root": lambda: path.write_bytes(b"2\t0/100\n"),
            "unordered": lambda: path.write_bytes(b"1\t0/200\n2\t0/100\n"),
            "zero-switchpoint": lambda: path.write_bytes(b"1\t0/0\n"),
            "embedded-nul": lambda: path.write_bytes(raw + b"\0"),
            "symlink": lambda: path.symlink_to(backup.name),
            "fifo": lambda: os.mkfifo(path),
        }
        with lab.connect() as conn:
            lab.warm(conn)
            for name, create in cases.items():
                create()
                request = f"b5-bad-history-{name}"
                query(conn, "BEGIN")
                arm = value(conn, "SELECT txanchor.arm(%s)", request)
                query(conn, "COMMIT")
                take = value(conn, "SELECT txanchor.take_commit_token(%s)", request)
                require(arm == "UNSUPPORTED:HISTORY_UNKNOWN" and take == NO_TOKEN,
                        f"{name}: history was accepted: {arm}, {take}")
                outcomes[name] = {"arm": arm, "take": take}
                path.unlink(missing_ok=True)
    finally:
        path.unlink(missing_ok=True)
        backup.rename(path)
    require(parse_history(lab.timeline, path.read_bytes()) == correct, "history was not restored")
    return outcomes


def run(root, port):
    check_loopback_ports(port, 1)
    evidence_dir = root / "b5-focused"
    evidence_dir.mkdir()
    evidence = Evidence(evidence_dir)
    fixture = Fixture(root, evidence, port)
    seed = random.Random(41031)
    try:
        _, base, stale, prefix, full, common, lost, _ = initial_writer(
            fixture, seed, 100 + seed.randrange(4), 12 + seed.randrange(5)
        )
        fixture.stop(stale)
        fork = common[-1]
        authority_writer = fixture.promote_archive(base, "authority-writer", prefix, fork)
        alternate = promote_lossless(fixture, base, full, lost[-1])
        alternate_lab = Lab(evidence, alternate.data, alternate.port, alternate.db)
        foreign, = add_anchors(alternate_lab, seed, "foreign-origin", 1)
        fixture.stop(alternate)
        advance(authority_writer, foreign.end)

        writer_lab = Lab(evidence, authority_writer.data, authority_writer.port, authority_writer.db)
        current = add_anchors(writer_lab, seed, "authority", 2)
        archive = root / "authority-archive"
        shutil.copytree(prefix, archive)
        fixture.seal(authority_writer, archive, 2, current[-1].end)
        reader = fixture.standby(base, "authority-standby", archive=archive, upstream=authority_writer)
        authority = fixture.authority(authority_writer, [reader])
        fixture.await_replay(reader, current[-1].end, 2)
        reused_anchor(fixture, reader, authority, foreign)

        fixture.reconfigure_standby(reader, upstream=authority_writer)
        fixture.stop(authority_writer)
        fixture.programs.run("cluster.log", "pg_ctl", "-D", reader.data, "-w", "-t", "60", "promote")
        fixture.ready(reader, recovery=False)
        final = fixture.authority(reader, [])
        require(final.history.tli == 3 and final.history.forks[0] == (1, fork.end) and
                final.history.forks[1][0] == 2 and final.history.forks[1][1] >= current[-1].end,
                "timeline 3 did not inherit both parent intervals")
        grandchild = Lab(evidence, reader.data, reader.port, reader.db)
        later = add_anchors(grandchild, seed, "grandchild", 2)
        for anchor in later:
            require(anchor.timeline == 3 and anchor.ancestry == ancestry_digest(final.history.forks),
                    "timeline 3 token disagrees with writer history")
        outcomes = refused_history(grandchild, reader.data / "pg_wal/00000003.history")
        positive, = add_anchors(grandchild, seed, "restored", 1)
        require(positive.ancestry == later[0].ancestry, "restored history changed the digest")
        report = {"result": "PASS", "timeline_1_exact": len(common) + len(lost),
                  "timeline_2_exact": len(current) + 1, "timeline_3_exact": len(later) + 1,
                  "t17b_anchor": "HISTORY_UNKNOWN", "history_refusals": outcomes,
                  "restored_history_positive": True}
        (root / "verification.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        print(json.dumps(report, sort_keys=True), flush=True)
    finally:
        fixture.close()


if __name__ == "__main__":
    run(Path(sys.argv[1]), int(sys.argv[2]))
