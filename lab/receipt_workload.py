"""The receipt workload of the laboratory client: a controlled write into the extension's receipt
table, and a read of the receipts.

It is one caller of the protected cycle.  Its own check compares the receipt with the token.  The
check runs after the cycle has decided, so it can only turn a SATISFIED into a refusal."""

from contract_sql import WRITE_CALL_HELD, held_on, role_sql, table_write_held
from outcomes import Refusal, split
from registered_read import decode, limits, registered_sql

TABLE = "txanchor.capture_receipts"
WRITE_SQL = "SELECT txanchor.capture_write(%s, %s, %s)"
# The reasons that capture_write can give for UNAVAILABLE; any other answer is unknown.
WRITE_REFUSALS = frozenset({
    "REQUEST_MISMATCH", "TRANSACTION_INELIGIBLE", "CONTROLLED_CALL_REQUIRED", "CAPTURE_TABLE_INELIGIBLE"})
# The table has one row per request.  A request or operation ID has at most 64 characters.
RECEIPT_OCTETS = 256
RECEIPTS_SQL = registered_sql(
    "SELECT request_id, op_id, full_xid::pg_catalog.text AS xid FROM txanchor.capture_receipts "
    "WHERE request_id OPERATOR(pg_catalog.=) ANY (%s)", "request_id, op_id, xid", "request_id")
READER_ROLE_SQL = role_sql(
    f"{WRITE_CALL_HELD} OR {table_write_held(TABLE)}",
    held_on(TABLE, " AND ".join(f"pg_catalog.has_column_privilege('{TABLE}', '{column}', 'SELECT')"
                                for column in ("request_id", "op_id", "full_xid"))))


class ReceiptWrite:
    # The writer's calls are part of the negotiation result; this workload needs nothing more.
    role = None
    statement = WRITE_SQL

    def __init__(self, request, operation, payload):
        self.parameters = (request, operation, payload)

    def accept(self, row):
        answer = row[0] if row else None
        if answer != "CAPTURED":
            code, reason = split(answer) if isinstance(answer, str) else (None, None)
            known = code == "UNAVAILABLE" and reason in WRITE_REFUSALS
            raise Refusal("WRITE_FAILED", reason if known else "UNKNOWN_ANSWER")


class ReceiptRead:
    role = READER_ROLE_SQL
    statement = RECEIPTS_SQL

    def __init__(self, request, xid, isolation, *, requests, phase):
        self._limits = dict(rows=len(requests), octets=RECEIPT_OCTETS * len(requests))
        self.isolation, self.parameters = isolation, (requests, *limits(**self._limits))
        self._request, self._xid, self._phase = request, xid, phase

    def accept(self, columns):
        snapshot, stamp, rows = decode(columns, **self._limits)
        try:
            receipts = {request: (request, operation, int(xid)) for request, operation, xid in rows}
        except (TypeError, ValueError) as error:
            raise Refusal("HISTORY_UNKNOWN", "UNEXPECTED_ANSWER") from error
        self._phase("snapshot", isolation=self.isolation, snapshot=snapshot, stamp=stamp, receipts=receipts)
        return receipts.get(self._request)

    def check(self, held):
        """The workload's own check, after the decision of the cycle."""
        if held is None or held[2] != self._xid:
            raise Refusal("HISTORY_UNKNOWN", "RECEIPT_MISMATCH")
