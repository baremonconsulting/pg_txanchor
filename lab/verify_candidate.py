"""Verify the PG19 candidate's installation, client privileges and bounded history."""

import argparse
import hashlib
import json
import re
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from pathlib import Path

from capture_oracle import lsn_text, query, require, value
from direct_stock_cases import caught, read_case
from lineage import COVERED, TOKEN_LIMIT, parse_exact_token, parse_history
from verify_direct_protocol import run_group
from verify_lineage import check_loopback_ports

CONTROL = Path(__file__).resolve().parents[1] / "pg_txanchor.control"


def candidate_version():
    """The candidate is the default_version of the control file in this tree."""
    match = re.search(r"^default_version = '([0-9]+\.[0-9]+\.[0-9]+)'$",
                      CONTROL.read_text(encoding="utf-8"), re.M)
    require(match is not None, f"{CONTROL} names no default_version")
    return match[1]


def install_and_upgrade(fixture, writer):
    version = candidate_version()
    with writer.connection() as conn:
        require(value(conn, "SELECT extversion FROM pg_extension WHERE extname='pg_txanchor'") == version,
                "fresh installation did not select the candidate")
        query(conn, "CREATE DATABASE txa6_upgrade")

    with replace(writer, db="txa6_upgrade").connection() as conn:
        query(conn, "CREATE EXTENSION pg_txanchor VERSION '0.4.0'")
        query(conn, "GRANT EXECUTE ON FUNCTION txanchor.arm(text) TO txanchor_client")
        query(conn, """
            INSERT INTO txanchor.capture_receipts
            VALUES ('pre-upgrade', 'upgrade-witness', 'synthetic', statement_timestamp(), '40')
        """)
        require(value(conn, "SELECT to_regprocedure('txanchor.validate(text)') IS NULL"),
                "0.4.0 already exposes the candidate API")
        query(conn, "ALTER EXTENSION pg_txanchor UPDATE")
        require(value(conn, "SELECT extversion FROM pg_extension WHERE extname='pg_txanchor'") == version,
                "upgrade did not select the candidate")
        require(value(conn, "SELECT has_function_privilege('txanchor_client', 'txanchor.arm(text)', 'EXECUTE')"),
                "upgrade discarded an existing app grant")
        require(not value(conn, """
            SELECT has_function_privilege('txanchor_client', 'txanchor.validate(text)', 'EXECUTE')
        """), "upgrade inherited a public grant for the validator")
        require(not value(conn, """
            SELECT has_function_privilege('public', 'txanchor.arm(text, text)', 'EXECUTE')
        """), "upgrade granted report delivery to PUBLIC")
        require(value(conn, "SELECT op_id FROM txanchor.capture_receipts WHERE request_id='pre-upgrade'")
                == "upgrade-witness", "upgrade changed an existing receipt")
        # capabilities() keeps the identifier of the version that last changed it; the
        # library names its own version in the diagnostics of the negotiation document.
        diagnostics = json.loads(value(conn, "SELECT txanchor.negotiate()"))["diagnostics"]
        require((diagnostics["extension_version"], diagnostics["library_version"]) == (version, version),
                "wrong candidate library")
        query(conn, "DROP EXTENSION pg_txanchor")
        require(value(conn, "SELECT to_regnamespace('txanchor') IS NULL"), "uninstall left the extension schema")

    fixture.evidence.status("T25-install", fresh=version, upgrade=f"0.4.0 to {version}",
                            preserved=["receipt", "existing grant"], uninstall=True)


def check_privileges(fixture, writer, reader, token):
    anchor = parse_exact_token(token)
    with fixture.client.open(reader.name) as session:
        conn = session._connection
        roles = ("pg_read_all_stats", "pg_monitor", "pg_read_server_files", "pg_write_server_files")
        require(not any(value(conn, "SELECT pg_has_role(current_user, %s, 'MEMBER')", role)
                        for role in roles), "client inherited a privileged role")
        forbidden = ("SELECT pg_catalog.pg_control_system()", "SELECT * FROM txanchor.history()",
                     "SELECT payload FROM txanchor.capture_receipts",
                     "DELETE FROM txanchor.capture_receipts WHERE false")
        blockers = [caught(lambda: query(conn, statement), {"42501"}) for statement in forbidden[:-1]]
        # A standby would also reject writes in its read-only transaction. Check the ACL on the writer.
        require(value(conn, "SELECT outcome FROM txanchor.validate(%s)", token) == COVERED,
                "limited reader could not validate the token")
        require(value(conn, "SELECT outcome FROM txanchor.validate(NULL)") == "OBSERVED",
                "NULL did not return observation-only status")
        for forged, expected in (("TXA1:v1:exact:legacy", "UNSUPPORTED"),
                                 ("x" * (TOKEN_LIMIT + 1), "INVALID_TOKEN")):
            require(value(conn, "SELECT outcome FROM txanchor.validate(%s)", forged) == expected,
                    f"SQL did not return {expected}")
            answer = session.protected_read(anchor.request, forged)
            require((answer.outcome, answer.receipt) == (expected, None), answer)

    with reader.connection() as conn:
        query(conn, "SET ROLE txanchor_diagnostics")
        require(value(conn, "SELECT outcome FROM txanchor.history()") == "OBSERVED",
                "diagnostics role could not observe local history")
        caught(lambda: query(conn, "SELECT outcome FROM txanchor.validate(NULL)"), {"42501"})

    with fixture.client.open(writer=True) as session:
        conn = session._connection
        blockers.append(caught(lambda: query(conn, forbidden[-1]), {"42501"}))
        query(conn, "SET search_path TO pg_temp, public, pg_catalog")
        query(conn, "CREATE TEMP TABLE capture_receipts (request_id text)")
        captured = session.capture("qualification-witness", "op-qualification-witness")
        require(captured.outcome == "EXACT", captured)
        require(value(conn, "SELECT count(*) FROM pg_temp.capture_receipts") == 0,
                "capture changed the temporary table")
    witness = parse_exact_token(captured.token)
    fixture.await_replay(reader, witness.end, witness.timeline)
    read_case(fixture, reader, "T25c-qualified-receipt", captured.token)
    fixture.evidence.status("T25a-roles", privileged_memberships=False, denied_sqlstates=blockers,
                            local=COVERED, legacy="UNSUPPORTED", oversize="INVALID_TOKEN")


@contextmanager
def substitute_history(path, raw=None):
    """Temporarily substitute one history file on a paused, disposable standby."""
    saved = path.with_suffix(".saved")
    require(not saved.exists(), "saved history already exists")
    path.rename(saved)
    try:
        if raw is not None:
            path.write_bytes(raw)
        yield
    finally:
        path.unlink(missing_ok=True)
        saved.rename(path)


def history_cases(fixture, reader, ancestor, leaf, confirmed_history):
    data = reader.data / "pg_wal"
    parent = data / f"{ancestor.timeline:08X}.history"
    live = data / f"{leaf.timeline:08X}.history"
    full = parse_history(leaf.timeline, live.read_bytes())
    require(full == confirmed_history and len(full.forks) == 2, "wrong multi-hop history")
    (first_tli, first_stop), (second_tli, second_stop) = full.forks
    require(first_tli == 1 and second_tli == ancestor.timeline,
            "fixture did not use the inherited anchor on timeline 2")

    def interval(tli, end):
        return f"{tli}\t{lsn_text(end)}\n".encode("ascii")

    fixture.pause(reader)
    try:
        absent_parent = substitute_history(parent) if parent.exists() else nullcontext()
        with absent_parent:
            require(not parent.exists(), "standalone ancestor history is present")
            read_case(fixture, reader, "T16a-descendant-only", ancestor.token, isolation="repeatable read")
            require(not parent.exists(), "reader fetched the standalone ancestor history")
            variants = (
                ("T16-missing", None),
                ("T16a-unproved", interval(first_tli, second_stop)),
                ("T16b-malformed", b"invalid timeline history line\n"),
                ("T16c-out-of-order", interval(first_tli, first_stop) + interval(first_tli, second_stop)),
                ("T16d-conflicting", interval(first_tli, first_stop - 1) + interval(second_tli, second_stop)),
                ("T16-over-limit", b"#" * 65537),
            )
            with fixture.client.open(reader.name) as session:
                conn = session._connection
                pid = conn.get_backend_pid()
                for case, raw in variants:
                    with substitute_history(live, raw):
                        local, = query(conn, "SELECT outcome FROM txanchor.validate(%s)", ancestor.token)[0]
                        require(local == "HISTORY_UNKNOWN", (case, local))
                        result = session.protected_read(ancestor.request, ancestor.token, wait_ms=25)
                        require((result.outcome, result.receipt) == ("HISTORY_UNKNOWN", None), (case, result))
                        require(value(conn, "SELECT pg_backend_pid()") == pid, (case, "backend changed"))
                    fixture.evidence.status(case, local=local, receipt=False, backend_survived=True)
                repaired = session.protected_read(ancestor.request, ancestor.token)
                require(repaired.outcome == "SATISFIED", repaired)
            read_case(fixture, reader, "T16-recovered", leaf.token)
    finally:
        fixture.resume(reader)


def candidate(fixture):
    writer = fixture.init_writer("candidate-writer")
    install_and_upgrade(fixture, writer)
    fixture.declare(fixture.authority(writer, []), writer, [])
    first = parse_exact_token(fixture.capture("history-root"))
    child = fixture.standby(fixture.backup(writer, "root-base"), "candidate-child", upstream=writer)
    fixture.ready(child)
    fixture.await_replay(child, first.end)
    fixture.promote(child)
    fixture.declare(fixture.authority(child, []), child, [])
    ancestor = parse_exact_token(fixture.capture("history-ancestor"))
    leaf_writer = fixture.standby(fixture.backup(child, "child-base"), "candidate-leaf", upstream=child)
    fixture.ready(leaf_writer)
    fixture.await_replay(leaf_writer, ancestor.end)
    fixture.promote(leaf_writer)
    fixture.declare(fixture.authority(leaf_writer, []), leaf_writer, [])
    leaf = parse_exact_token(fixture.capture("history-leaf"))
    require((first.timeline, ancestor.timeline, leaf.timeline) == (1, 2, 3),
            "candidate did not make two physical timeline promotions")
    reader = fixture.standby(fixture.backup(leaf_writer, "leaf-base"), "candidate-reader", upstream=leaf_writer)
    fixture.ready(reader)
    fixture.await_replay(reader, leaf.end, leaf.timeline)
    authority = fixture.authority(leaf_writer, [reader])
    fixture.declare(authority, leaf_writer, [reader])
    check_privileges(fixture, leaf_writer, reader, leaf.token)
    history_cases(fixture, reader, ancestor, leaf, authority.history)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--source-manifest", type=Path, required=True)
    args = parser.parse_args()
    require(args.root.is_absolute(), "run root must be a fresh absolute path")
    check_loopback_ports(args.port, 1)
    source_hash = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest()
    run_group(args.root, args.port, candidate, source_hash=source_hash)
    print(f"PASS TXA-6 installation, grants and history, source manifest {source_hash}")


if __name__ == "__main__":
    main()
