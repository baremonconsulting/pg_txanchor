"""Optional checks of retained COMMIT records on the TXA-03 lab standbys."""

import time
from dataclasses import asdict, dataclass

VERIFIED = "VERIFIED"
MISMATCH = "RECORD_MISMATCH"
WAL_UNKNOWN = "WAL_UNKNOWN"
PRIVILEGE_UNKNOWN = "WAL_PRIVILEGE_UNKNOWN"
POSITIVE_CASES = frozenset({
    "T10", "T11", "T12", "T13", "T14", "T14-before-switch", "T15",
    "T16a-descendant-only", "T35-inside",
})
COLLISION_CASES = {
    "T17b-anchor": (False,),
    "T17c": (False, True),
    "T34b": (False, True),
}


@dataclass(frozen=True)
class RecordCheck:
    outcome: str
    observed: dict | None = None
    differences: tuple = ()
    sqlstate: str | None = None


def record_verified(conn, anchor):
    """Verify the decoded header and instant for this exact v2 COMMIT interval."""
    import psycopg2

    from capture_oracle import LOW_XID, lsn, lsn_text, query
    from lineage import wal_commit_time_us

    try:
        rows = query(conn, """
            SELECT start_lsn, end_lsn, xid::text::bigint, resource_manager,
                   record_type, description
            FROM public.pg_get_wal_record_info(%s::pg_lsn)
        """, lsn_text(anchor.start))
    except psycopg2.Error as error:
        if error.pgcode == "42501":
            return RecordCheck(PRIVILEGE_UNKNOWN, sqlstate=error.pgcode)
        message = error.diag.message_primary or ""
        if error.pgcode == "58P01" or message.startswith((
                "requested WAL segment ", "could not find a valid record after ",
                "could not read WAL at ", "WAL input LSN must be less than current LSN",
        )):
            return RecordCheck(WAL_UNKNOWN, sqlstate=error.pgcode)
        raise

    if not rows:
        return RecordCheck(WAL_UNKNOWN)
    (start, end, xid, manager, kind, description), = rows
    actual = dict(start=lsn(start), end=lsn(end), xid=xid, manager=manager, kind=kind)
    expected = dict(start=anchor.start, end=anchor.end, xid=anchor.xid & LOW_XID,
                    manager="Transaction", kind="COMMIT")
    if (manager, kind) == ("Transaction", "COMMIT"):
        try:
            actual["commit_time_us"] = wal_commit_time_us(description or "")
        except ValueError:
            return RecordCheck(WAL_UNKNOWN, actual)
        expected["commit_time_us"] = anchor.commit_time_us
    differences = tuple(field for field in expected if actual[field] != expected[field])
    return RecordCheck(MISMATCH if differences else VERIFIED, actual, differences)


def gate_release(verdict, check):
    """Apply the optional check to a release that already passed the baseline."""
    if verdict == "SATISFIED" and check.outcome != VERIFIED:
        return check.outcome
    return verdict


def expected_records(case, outcomes):
    if case in COLLISION_CASES:
        return COLLISION_CASES[case]
    if case in POSITIVE_CASES:
        return tuple(True if row["expected"] == "SATISFIED" else None for row in outcomes)
    return ()


def observe_records(evidence, case, node, anchors, outcomes):
    from capture_oracle import need_oracle, value

    expected = expected_records(case, outcomes)
    if not expected:
        return
    with node.connection() as conn:
        need_oracle(value(conn, "SELECT pg_is_in_recovery()"), f"{case} record check needs a standby")
        for anchor, row, want in zip(anchors, outcomes, expected, strict=True):
            if want is None:
                continue
            start = time.perf_counter_ns()
            check = record_verified(conn, anchor)
            elapsed_us = (time.perf_counter_ns() - start) // 1000
            evidence.save("record-verification", dict(
                case=case, request=anchor.request, token=anchor.token, target=node.name,
                baseline=row["actual"], gated=gate_release(row["actual"], check),
                expected="verified" if want else "refused", elapsed_us=elapsed_us,
                record_verified=asdict(check),
            ))
            outcomes_allowed = (VERIFIED,) if want else (MISMATCH, WAL_UNKNOWN)
            need_oracle(check.outcome in outcomes_allowed,
                        f"{case} {anchor.request}: expected {outcomes_allowed}, got {check}")
