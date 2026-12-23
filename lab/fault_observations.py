"""Independent observations for the seeded consistency qualification."""

import time
from dataclasses import asdict

from capture_oracle import LOW_XID, FLUSH_SQL, lsn, lsn_text, need_oracle, query, require, value
from lineage import parse_exact_token
from lineage_lab import observe, read_history
from record_verification import PRIVILEGE_UNKNOWN, VERIFIED, WAL_UNKNOWN, record_verified


def receipt(connection, request):
    return query(connection, """
        SELECT request_id, op_id, full_xid::text FROM txanchor.capture_receipts
        WHERE request_id = %s
    """, request)


def expected_receipt(anchor):
    return [anchor.request, f"op-{anchor.request}", str(anchor.xid)]


def writer_proof(fixture, node, token):
    anchor = parse_exact_token(token)
    with node.connection() as conn:
        record = record_verified(conn, anchor)
        rows = receipt(conn, anchor.request)
        status = value(conn, "SELECT pg_catalog.pg_xact_status(%s::xid8)", str(anchor.xid))
        flush = lsn(value(conn, FLUSH_SQL))
        system, database, filename = query(conn, """
            SELECT (pg_control_system()).system_identifier,
                   (SELECT oid FROM pg_database WHERE datname=current_database()),
                   pg_walfile_name(pg_current_wal_insert_lsn())
        """)[0]
        history = read_history(node.data / "pg_wal", int(filename[:8], 16))
    proof = dict(token=token, record=asdict(record), rows=rows, status=status, flush=flush,
                 system=int(system), database=database, history=asdict(history))
    fixture.evidence.save("fault-origin-proof", proof)
    need_oracle(record.outcome not in {WAL_UNKNOWN, PRIVILEGE_UNKNOWN}, "source WAL evidence unavailable")
    require(record.outcome == VERIFIED and rows == [tuple(expected_receipt(anchor))]
            and status == "committed" and flush >= anchor.end, "independent receipt and COMMIT evidence disagree")
    return proof


def sample(node, request, *, pid=None):
    """Use a separate local observer and retain the actual target state."""
    with node.connection() as conn:
        recovery, replay, observed_pid = query(conn, """
            SELECT pg_is_in_recovery(), pg_last_wal_replay_lsn(), pg_backend_pid()
        """)[0]
        state = asdict(observe(node, conn)) if recovery else None
        rows = receipt(conn, request)
        active = None if pid is None else query(conn, """
            SELECT pid, state, query, wait_event, backend_xid::text
            FROM pg_stat_activity WHERE pid = %s
        """, pid)
    return dict(at_ns=time.monotonic_ns(), recovery=recovery,
                replay=lsn(replay) if replay is not None else None, observation=state,
                observer=observed_pid, rows=rows, activity=active)


def transaction_proof(node, request, xid, start):
    """Record actual transaction status, receipt and transaction WAL interval."""
    with node.connection() as conn:
        rows = receipt(conn, request)
        status = value(conn, "SELECT pg_catalog.pg_xact_status(%s::xid8)", str(xid))
        flush = lsn(value(conn, FLUSH_SQL))
        records = query(conn, """
            SELECT start_lsn, end_lsn, record_type, xid::text
            FROM pg_get_wal_records_info(%s::pg_lsn, %s::pg_lsn)
            WHERE resource_manager = 'Transaction' AND xid::text = %s
              AND record_type IN ('COMMIT', 'ABORT')
        """, lsn_text(start), lsn_text(flush), str(xid & LOW_XID)) if flush > start else []
    return dict(request=request, xid=xid, status=status, rows=rows, flush=flush,
                records=[dict(start=lsn(begin), end=lsn(end), kind=kind, xid=int(owner))
                         for begin, end, kind, owner in records])


def numeric_baseline(sampled, anchor):
    position = sampled["replay"]
    if position is None:
        return "UNKNOWN"
    return "SATISFIED" if position >= anchor.end else "BEHIND"
