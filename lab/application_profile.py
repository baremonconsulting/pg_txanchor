"""Bounded, trusted-origin application-table laboratory profile for TXA-23.

This is a fixed synthetic workload, not an arbitrary SQL or token transport
interface. The receipt laboratory client retains its separate payload check.
"""

import json
from contextlib import contextmanager
from dataclasses import dataclass
from threading import Lock

import psycopg2

from direct_authority import Refusal
from direct_client import MAX_WAIT_MS, READ_SNAPSHOT, REQUEST, _send
from lineage import COVERED, Observation, TokenError, parse_exact_token

PROFILE = "pg_txanchor/0.6.0 txa-v2-exact direct-physical token-report"
ROWS_LIMIT = 1
PAYLOAD_LIMIT = 128
SNAPSHOT_LIMIT = 8192
INT_MIN = -(2 ** 31)
INT_MAX = 2 ** 31 - 1

# The fixed table uses an integer primary key and an integer value. The
# sentinel and byte check apply before transfer, including for an empty row
# set. The test snapshot is obtained in this same statement in both isolation
# levels. It is not a predicate in the protocol's release decision.
APPLICATION_SQL = """
    WITH selected AS MATERIALIZED (
        SELECT id, value FROM txa23.orders WHERE id = %s LIMIT %s
    ), bounded AS (
        SELECT count(*)::pg_catalog.int4 AS n,
             coalesce(pg_catalog.json_agg(pg_catalog.json_build_array(id, value)
                                         ORDER BY id), '[]'::pg_catalog.json)::pg_catalog.text AS payload
        FROM selected
    ), evidence AS MATERIALIZED (
        SELECT pg_catalog.pg_current_snapshot()::pg_catalog.text AS snapshot,
               pg_catalog.statement_timestamp() AS stamp
    )
    SELECT CASE WHEN pg_catalog.octet_length(snapshot) <= %s THEN snapshot END,
           stamp, n,
           CASE WHEN n <= %s AND pg_catalog.octet_length(payload) <= %s THEN payload END
    FROM bounded CROSS JOIN evidence
"""

WRITE_SQL = {
    "insert": "INSERT INTO txa23.orders(id, value) VALUES (%s, %s) RETURNING id, value, ctid::pg_catalog.text",
    "update": "UPDATE txa23.orders SET value = %s WHERE id = %s RETURNING id, value, ctid::pg_catalog.text",
    "delete": "DELETE FROM txa23.orders WHERE id = %s RETURNING id, value, ctid::pg_catalog.text",
}

PROFILE_SQL = """
    SELECT txanchor.capabilities(),
           pg_catalog.has_function_privilege('txanchor.validate(text)', 'EXECUTE'),
           pg_catalog.has_function_privilege('txanchor.arm(text)', 'EXECUTE'),
           pg_catalog.has_function_privilege('txanchor.take_commit_token(text)', 'EXECUTE'),
           pg_catalog.has_function_privilege('txanchor.capture_write(text,text,text)', 'EXECUTE'),
           pg_catalog.has_any_column_privilege('txanchor.capture_receipts', 'SELECT'),
           pg_catalog.has_table_privilege('txa23.orders', 'SELECT'),
           pg_catalog.has_table_privilege('txa23.orders', 'INSERT'),
           pg_catalog.has_table_privilege('txa23.orders', 'UPDATE'),
           pg_catalog.has_table_privilege('txa23.orders', 'DELETE')
"""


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


@dataclass(frozen=True)
class ApplicationRead:
    outcome: str
    rows: tuple | None = None
    revision: tuple | None = None
    validity: Observation | None = None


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


def _decode_rows(payload, count, key):
    if type(count) is not int or count < 0:
        raise Refusal("HISTORY_UNKNOWN")
    if count > ROWS_LIMIT or not isinstance(payload, str) or len(payload.encode("utf-8")) > PAYLOAD_LIMIT:
        raise Refusal("UNSUPPORTED")
    try:
        rows = json.loads(payload)
    except (TypeError, ValueError) as error:
        raise Refusal("HISTORY_UNKNOWN") from error
    if (not isinstance(rows, list) or len(rows) != count or
            any(not isinstance(row, list) or len(row) != 2 or
                not _integer(row[0]) or row[0] != key or not _integer(row[1]) for row in rows)):
        raise Refusal("HISTORY_UNKNOWN")
    return tuple(tuple(row) for row in rows)


class ApplicationClient:
    """One trusted capture owner and separate writer/reader direct adapters."""

    def __init__(self, writer, reader):
        self._writer = writer
        self._reader = reader
        self._issuer = object()

    @contextmanager
    def open(self, label=None, *, writer=False):
        client = self._writer if writer else self._reader
        with client.open(label, writer=writer) as session:
            yield _ApplicationSession(session, self._issuer, writer)


class _ApplicationSession:
    # Composition exposes only the fixed application operations. The receipt
    # methods of the underlying laboratory session do not belong to this lease.
    def __init__(self, session, issuer, writer):
        self._session = session
        self._issuer = issuer
        self._writer = writer
        self._lease = Lock()

    def _negotiate(self):
        session = self._session
        session._idle()
        session._policy()
        row = _send(session._bound(), PROFILE_SQL)
        if row is None:
            raise Refusal("UNSUPPORTED")
        (profile, validate, arm, take, receipt_write, receipt_read,
         select, insert, update, delete) = row
        if profile != PROFILE or not validate or receipt_write or receipt_read or not select:
            raise Refusal("UNSUPPORTED")
        if self._writer:
            if not (arm and take and insert and update and delete):
                raise Refusal("UNSUPPORTED")
        elif arm or take or insert or update or delete:
            raise Refusal("UNSUPPORTED")

    def capture(self, request, operation, key, value=None):
        if not self._writer or not self._lease.acquire(blocking=False):
            return ApplicationCapture("UNSUPPORTED")
        try:
            if not isinstance(request, str) or not REQUEST.fullmatch(request):
                return ApplicationCapture("INVALID_TOKEN")
            params = _write_parameters(operation, key, value)
            self._negotiate()
            session = self._session

            def write():
                row = _send(session._bound(), WRITE_SQL[operation], *params)
                if row is None or row[0] != key or (operation != "delete" and row[1] != value):
                    raise Refusal("WRITE_FAILED")
                session._phase("application_write", operation=operation, row=row)

            result = session._capture_cycle(request, write, bind_lineage=True)
            if result.outcome != "EXACT":
                return ApplicationCapture(result.outcome)
            return ApplicationCapture("EXACT", _Dependency(result.token, self._issuer, result.lineage))
        except Refusal as error:
            return ApplicationCapture(error.outcome)
        except (psycopg2.Error, OSError):
            self._session._original.close()
            return ApplicationCapture("WRITE_FAILED")
        finally:
            self._lease.release()

    def _snapshot(self, key, isolation):
        session = self._session
        session._idle()
        _send(session._bound(), READ_SNAPSHOT[isolation])
        session._phase("transaction_open", isolation=isolation)
        snapshot, stamp, count, payload = _send(
            session._bound(), APPLICATION_SQL, key, ROWS_LIMIT + 1,
            SNAPSHOT_LIMIT, ROWS_LIMIT, PAYLOAD_LIMIT,
        )
        if not isinstance(snapshot, str) or not snapshot or len(snapshot.encode("utf-8")) > SNAPSHOT_LIMIT:
            raise Refusal("HISTORY_UNKNOWN")
        rows = _decode_rows(payload, count, key)
        # Private fixture instrumentation records the actual held SELECT, even
        # if the subsequent release check refuses it. No oracle feeds the
        # decision and the caller receives no rows on refusal.
        session._phase("application_snapshot", isolation=isolation, snapshot=snapshot,
                       stamp=stamp, key=key, rows=rows)
        _send(session._bound(), "COMMIT")
        session._idle()
        return rows

    def read(self, dependency, key, *, isolation="read committed", wait_ms=None):
        if self._writer or not self._lease.acquire(blocking=False):
            return ApplicationRead("UNSUPPORTED")
        try:
            if not _integer(key) or not isinstance(isolation, str) or isolation not in READ_SNAPSHOT:
                return ApplicationRead("UNSUPPORTED")
            if wait_ms is not None and (type(wait_ms) is not int or not 1 <= wait_ms <= MAX_WAIT_MS):
                return ApplicationRead("UNSUPPORTED")
            # A value without the binding to its issuing lineage is not a dependency.
            if (not isinstance(dependency, _Dependency) or dependency.issuer is not self._issuer or
                    not isinstance(dependency.lineage, str)):
                return ApplicationRead("INVALID_TOKEN")
            try:
                anchor = parse_exact_token(dependency.token)
            except TokenError:
                return ApplicationRead("INVALID_TOKEN")
            self._negotiate()
            cycle = self._session._read_cycle(anchor, lambda: self._snapshot(key, isolation),
                                              wait_ms, confirm_divergence=True,
                                              issuing_lineage=dependency.lineage)
            if cycle.outcome != COVERED:
                return ApplicationRead(cycle.outcome, revision=cycle.revision,
                                       validity=cycle.observation)
            if not isinstance(cycle.held, tuple) or len(cycle.held) > ROWS_LIMIT:
                return ApplicationRead("HISTORY_UNKNOWN")
            return ApplicationRead("SATISFIED", cycle.held, cycle.revision, cycle.observation)
        except Refusal as error:
            return ApplicationRead(error.outcome)
        except (psycopg2.Error, OSError):
            self._session._original.close()
            return ApplicationRead("HISTORY_UNKNOWN")
        finally:
            self._lease.release()
