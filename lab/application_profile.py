"""Bounded, trusted-origin application-table laboratory profile for TXA-23.

This is a fixed synthetic workload, not an arbitrary SQL or token transport
interface. The receipt laboratory client retains its separate payload check.
"""

from contextlib import contextmanager
from dataclasses import dataclass, field

from contract_sql import RECEIPT_READ_HELD, RECEIPT_WRITE_HELD, WRITE_CALL_HELD, held_on, role_sql, table_write_held
from direct_client import read_result, require_read_options, write_result
from lineage import Observation, TokenError, parse_exact_token
from outcomes import Envelope, Refusal
from registered_read import decode, limits, registered_sql

ROWS_LIMIT = 1
PAYLOAD_LIMIT = 128
INT_MIN = -(2 ** 31)
INT_MAX = 2 ** 31 - 1

TABLE = "txa23.orders"

# The fixed table uses an integer primary key and an integer value.  The test
# snapshot is obtained in this same statement in both isolation levels.  It is
# not a predicate in the protocol's release decision.
APPLICATION_SQL = registered_sql("SELECT id, value FROM txa23.orders WHERE id OPERATOR(pg_catalog.=) %s",
                                 "id, value", "id")

WRITE_SQL = {
    "insert": "INSERT INTO txa23.orders(id, value) VALUES (%s, %s) RETURNING id, value, ctid::pg_catalog.text",
    "update": "UPDATE txa23.orders SET value = %s WHERE id OPERATOR(pg_catalog.=) %s "
              "RETURNING id, value, ctid::pg_catalog.text",
    "delete": "DELETE FROM txa23.orders WHERE id OPERATOR(pg_catalog.=) %s "
              "RETURNING id, value, ctid::pg_catalog.text",
}

# The roles of the profile.  A reader holds no call of the write protocol, reads no receipts and
# changes no table of the profile; the check runs in every read cycle.  A writer has nothing to do
# with receipts; its check rests with the kept negotiation result.
READER_ROLE_SQL = role_sql(f"{WRITE_CALL_HELD} OR {RECEIPT_READ_HELD} OR {table_write_held(TABLE)}",
                           held_on(TABLE, f"pg_catalog.has_table_privilege('{TABLE}', 'SELECT')"))
WRITER_ROLE_SQL = role_sql(f"{RECEIPT_WRITE_HELD} OR {RECEIPT_READ_HELD}",
                           held_on(TABLE, " AND ".join(f"pg_catalog.has_table_privilege('{TABLE}', '{privilege}')"
                                                       for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE"))))


@dataclass(frozen=True)
class _Dependency:
    # The issuer binds this dependency to a trusted in-process capture adapter.
    # It is an assumption about the owning process, not cryptographic proof.
    token: str
    issuer: object
    # The lineage incarnation that the operator's declaration supplied for the
    # token's timeline when the dependency was issued.  The token itself cannot
    # tell two branches with one timeline, switch point and ancestry apart.
    lineage: str


@dataclass(frozen=True)
class ApplicationCapture:
    outcome: str
    dependency: _Dependency | None = None
    reason: str | None = None
    state: str | None = None
    # The deadline passed before the capture returned; see CaptureResult.
    expired: bool = False
    envelope: Envelope | None = field(default=None, compare=False, repr=False)


@dataclass(frozen=True)
class ApplicationRead:
    outcome: str
    rows: tuple | None = None
    revision: tuple | None = None
    validity: Observation | None = None
    reason: str | None = None
    envelope: Envelope | None = field(default=None, compare=False, repr=False)


def _integer(value):
    return type(value) is int and INT_MIN <= value <= INT_MAX


def _write_parameters(operation, key, value):
    if not isinstance(operation, str) or operation not in WRITE_SQL or not _integer(key):
        raise Refusal("UNSUPPORTED")
    if operation == "delete":
        if value is not None:
            raise Refusal("UNSUPPORTED")
        return (key,)
    if not _integer(value):
        raise Refusal("UNSUPPORTED")
    return (key, value) if operation == "insert" else (value, key)


def _rows_of(held, key):
    """The rows of the fixed table that a read of `key` may return."""
    if any(len(row) != 2 or not _integer(row[0]) or row[0] != key or not _integer(row[1]) for row in held):
        raise Refusal("HISTORY_UNKNOWN", "UNEXPECTED_ANSWER")
    return tuple(tuple(row) for row in held)


class _RowWrite:
    """One write of the fixed table, with exactly the row that it changes in its answer."""
    role = WRITER_ROLE_SQL

    def __init__(self, operation, key, value, phase):
        self.parameters = _write_parameters(operation, key, value)
        self.statement = WRITE_SQL[operation]
        self._operation, self._key, self._value, self._phase = operation, key, value, phase

    def accept(self, row):
        if row is None or row[0] != self._key or (self._operation != "delete" and row[1] != self._value):
            raise Refusal("WRITE_FAILED", "UNEXPECTED_ANSWER")
        self._phase("application_write", operation=self._operation, row=row)


class _RowRead:
    """The registered read of the fixed table: one row, its value, and the snapshot it came from."""
    role = READER_ROLE_SQL
    statement = APPLICATION_SQL

    def __init__(self, key, isolation, phase):
        self.isolation = isolation
        self.parameters = (key, *limits(ROWS_LIMIT, PAYLOAD_LIMIT))
        self._key, self._phase = key, phase

    def accept(self, columns):
        snapshot, stamp, held = decode(columns, rows=ROWS_LIMIT, octets=PAYLOAD_LIMIT)
        rows = _rows_of(held, self._key)
        # Private fixture instrumentation records the actual held SELECT, even
        # if the subsequent release check refuses it. No oracle feeds the
        # decision and the caller receives no rows on refusal.
        self._phase("application_snapshot", isolation=self.isolation, snapshot=snapshot, stamp=stamp,
                    key=self._key, rows=rows)
        return rows

    def check(self, held):
        if not isinstance(held, tuple) or len(held) > ROWS_LIMIT:
            raise Refusal("HISTORY_UNKNOWN", "UNEXPECTED_ANSWER")


class ApplicationClient:
    """One trusted capture owner and separate writer/reader direct adapters."""

    def __init__(self, writer, reader):
        self._writer = writer
        self._reader = reader
        self._issuer = object()

    @contextmanager
    def open(self, label=None, *, writer=False, deadline=None):
        with (self._writer if writer else self._reader).open(label, writer=writer, deadline=deadline) as session:
            yield self.on(session)

    def on(self, session):
        """The fixed operations of this profile on a session that one of its clients has opened."""
        return _ApplicationSession(session, self._issuer)

    def capture_once(self, request, operation, key, value=None, *, deadline):
        """One write from its arrival to its result.  A refusal before the session exists is a result
        as well, with the request identifier in its envelope."""
        try:
            with self.open(writer=True, deadline=deadline) as session:
                return session.capture(request, operation, key, value)
        except Refusal as refusal:
            return _capture(self._writer.counted("write", write_result(request, refusal.outcome, refusal.reason)),
                            self._issuer)

    def read_once(self, label, dependency, key, *, deadline, request=None, **options):
        """One read from its arrival to its result; see capture_once."""
        try:
            with self.open(label, deadline=deadline) as session:
                return session.read(dependency, key, request=request, **options)
        except Refusal as refusal:
            return _rows(self._reader.counted("read", read_result(request, refusal.outcome, refusal.reason)))


def _capture(done, issuer):
    exact = done.outcome == "EXACT"
    dependency = _Dependency(done.decision.token, issuer, done.decision.lineage) if exact else None
    return ApplicationCapture(done.outcome, dependency, done.reason, done.envelope.state,
                              not done.envelope.in_time, done.envelope)


def _rows(done):
    named = done.envelope.validity is not None
    return ApplicationRead(done.outcome, done.held, done.envelope.authority,
                           done.decision.observation if named else None, done.reason, done.envelope)


class _ApplicationSession:
    # Composition exposes only the fixed application operations. The receipt
    # methods of the underlying laboratory session do not belong to this lease.
    def __init__(self, session, issuer):
        self._client, self._session, self._issuer = session._client, session, issuer

    def capture(self, request, operation, key, value=None, *, deadline=None, read_transaction_id=True):
        try:
            write = _RowWrite(operation, key, value, self._session._observed)
        except Refusal as refusal:
            return _capture(self._client.counted("write", write_result(request, refusal.outcome, refusal.reason)),
                            self._issuer)
        return _capture(self._session.run_write(write, request, require_lineage=True, deadline=deadline,
                                                read_transaction_id=read_transaction_id), self._issuer)

    def read(self, dependency, key, *, isolation="read committed", wait_ms=None, request=None, deadline=None):
        """Read one row under a dependency.  `request` names this read in its result; without it the
        result names the request that issued the dependency."""
        try:
            anchor = self._anchor(dependency, key, isolation, wait_ms)
        except Refusal as refusal:
            return _rows(self._client.counted("read", read_result(request, refusal.outcome, refusal.reason)))
        return _rows(self._session.run_read(_RowRead(key, isolation, self._session._observed), anchor,
                                            lineage=dependency.lineage, wait_ms=wait_ms, request=request,
                                            deadline=deadline))

    def _anchor(self, dependency, key, isolation, wait_ms):
        if not _integer(key):
            raise Refusal("UNSUPPORTED", "PARAMETER")
        require_read_options(isolation, wait_ms)
        # A value without the binding to its issuing lineage is not a dependency.
        if (not isinstance(dependency, _Dependency) or dependency.issuer is not self._issuer or
                not isinstance(dependency.lineage, str)):
            raise Refusal("INVALID_TOKEN", "BINDING")
        try:
            return parse_exact_token(dependency.token)
        except TokenError as error:
            raise Refusal("INVALID_TOKEN") from error
