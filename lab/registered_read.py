"""A registered read: one statement of a workload, with a finite result.

The workload supplies a SELECT.  This module adds the limits and the evidence around it.  The server
looks for one row more than the limit allows and withholds a result that is too long before it sends
it; the client checks both once more.  A result over a limit is refused, never shortened.  The one
result row starts with the document of txanchor.negotiate(), which names the backend that ran the
statement."""

import json
from decimal import Decimal

from outcomes import Refusal

# The snapshot is evidence for the conformance suites.  On a writer its text grows with the running
# transactions.
SNAPSHOT_LIMIT = 8192


def registered_sql(selection, row, order):
    """The statement for a SELECT, the list of its columns that make one row, and their order.

    Its parameters are those of the SELECT and then `limits(...)`."""
    return f"""
    WITH selected AS MATERIALIZED (
        {selection} LIMIT %s
    ), bounded AS (
        SELECT pg_catalog.count(*)::pg_catalog.int4 AS n,
               coalesce(pg_catalog.json_agg(pg_catalog.json_build_array({row}) ORDER BY {order}),
                        '[]'::pg_catalog.json)::pg_catalog.text AS payload
        FROM selected
    ), evidence AS MATERIALIZED (
        SELECT pg_catalog.pg_current_snapshot()::pg_catalog.text AS snapshot,
               pg_catalog.statement_timestamp() AS stamp
    )
    SELECT txanchor.negotiate(),
           CASE WHEN pg_catalog.octet_length(snapshot) OPERATOR(pg_catalog.<=) {SNAPSHOT_LIMIT} THEN snapshot END,
           stamp, n,
           CASE WHEN n OPERATOR(pg_catalog.<=) %s
                 AND pg_catalog.octet_length(pg_catalog.convert_to(payload, 'UTF8')) OPERATOR(pg_catalog.<=) %s
                THEN payload END
    FROM bounded CROSS JOIN evidence
"""


def limits(rows, octets):
    """The last parameters of a registered statement that may return `rows` rows in `octets` bytes of
    UTF-8, whatever encoding the database has."""
    return rows + 1, rows, octets


def decode(columns, *, rows, octets):
    """The snapshot, the statement's time and the rows of a registered read, or a refusal."""
    malformed = Refusal("HISTORY_UNKNOWN", "UNEXPECTED_ANSWER")
    try:
        snapshot, stamp, count, payload = columns
    except (TypeError, ValueError):
        raise malformed from None
    if type(count) is not int or not isinstance(snapshot, str) or not 0 < len(snapshot) <= SNAPSHOT_LIMIT:
        raise malformed
    if count > rows or payload is None or isinstance(payload, str) and len(payload.encode("utf-8", "replace")) > octets:
        raise Refusal("UNSUPPORTED:RESULT_LIMIT")
    try:
        held = json.loads(payload, parse_float=Decimal)
    except (TypeError, ValueError, RecursionError):
        raise malformed from None
    if not isinstance(held, list) or len(held) != count or not all(isinstance(row, list) for row in held):
        raise malformed
    return snapshot, stamp, held
