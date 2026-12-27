"""Reference TXA v2 protocol for authenticated direct PostgreSQL sessions."""

import math
import os
import re
import socket
import threading
import time
from contextlib import contextmanager, closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from itertools import count
from pathlib import Path
from threading import Lock

import psycopg2
from psycopg2.extensions import TRANSACTION_STATUS_IDLE

from admission_gate import AdmissionGate
from direct_authority import Refusal
from lineage import (
    COVERED, PG_EPOCH, TOKEN_LIMIT, HistoryError, Observation, Point, TokenError, ancestry_digest,
    coverage, eligibility, parse_exact_token, parse_history, parse_lsn, release,
)
import negotiation
import token_report
from timeout_record import fingerprint

REQUEST = re.compile(r"[A-Za-z0-9_.-]{1,64}")
READ_SNAPSHOT = {
    "read committed": "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY",
    "repeatable read": "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
}
MAX_WAIT_MS = 60000
# TXA-57, experimental (D10): the end-to-end deadline of one logical request.
MAX_BUDGET_S = 3600
CONNECT_TIMEOUT_S = 5
# The watchdog's own short connection that asks the server to cancel a statement.
CANCEL_TIMEOUT_S = 1
# A statement still running this long after the deadline loses its socket.
HARD_GRACE_S = 1.0
# The time a protected read keeps after its WAIT for the snapshot and the release check.
READ_RESERVE_S = 1.0

IDENTITY_FIELDS = """
    system_identifier, database_oid, backend_pid, backend_start, in_recovery
"""
IDENTITY_SQL = "SELECT " + IDENTITY_FIELDS + " FROM txanchor.validate(NULL::pg_catalog.text)"
VALIDATION_SQL = "SELECT " + IDENTITY_FIELDS + """,
    outcome, completed_lsn::pg_catalog.text, completed_timeline,
    started_lsn::pg_catalog.text, started_timeline, history_timeline, history_text
    FROM txanchor.validate(%s::pg_catalog.text)
"""
RECEIPTS_SQL = """
    SELECT pg_catalog.pg_current_snapshot()::text, pg_catalog.statement_timestamp(),
           coalesce(pg_catalog.json_agg(pg_catalog.json_build_array(request_id, op_id, full_xid::text)
                                         ORDER BY request_id), '[]'::json)
    FROM txanchor.capture_receipts
    WHERE request_id = ANY(%s)
"""
WAIT_SQL = "WAIT FOR LSN %s WITH (MODE 'standby_replay', TIMEOUT %s, NO_THROW)"
# The row's backend_start keeps a recycled pid of another session out of reach.
CANCEL_SQL = """
    SELECT pg_catalog.pg_cancel_backend(pid) FROM pg_catalog.pg_stat_activity
    WHERE pid = %s AND backend_start = %s
"""


@dataclass(frozen=True)
class CaptureResult:
    outcome: str
    token: str | None = None
    # The deadline passed before the capture returned.  With EXACT, the
    # client's cancel may have ended COMMIT's wait for a synchronous standby:
    # the transaction committed on the writer, but the standby's
    # acknowledgement is not confirmed.
    expired: bool = False
    # The lineage incarnation that the declaration of the cycle supplied for the
    # token's timeline, where the caller binds its dependencies to it.
    lineage: str | None = None


@dataclass(frozen=True)
class ReadResult:
    outcome: str
    receipt: tuple | None = None


@dataclass(frozen=True)
class _ReadCycle:
    outcome: str
    held: object = None
    revision: tuple | None = None
    observation: Observation | None = None


def _send(connection, sql, *params):
    with connection.cursor() as cursor:
        cursor.execute(sql, params or None)
        return cursor.fetchone() if cursor.description else None


def _socket_identity(connection):
    info = os.fstat(connection.fileno())
    return info.st_dev, info.st_ino


def _identity_fields(row):
    return (int(row[0]), *row[1:5])


def _point(end, tli):
    return Point(parse_lsn(end) if end else 0, tli or 0)


class Deadline:
    """The end-to-end time budget of one logical request (TXA-57, experimental).

    The caller starts it when the request arrives and passes the same object
    to every session of the request, so that it covers the reader queue,
    connection setup, the write, COMMIT, take_commit_token(), the WAIT and the
    snapshot.  It counts on a monotonic clock."""

    def __init__(self, seconds, *, clock=time.monotonic):
        if (type(seconds) not in (int, float) or not math.isfinite(seconds) or
                not 0 < seconds <= MAX_BUDGET_S):
            raise ValueError(f"a budget is a positive number of seconds, at most {MAX_BUDGET_S}")
        self._clock = clock
        self.at = clock() + seconds

    def remaining(self, grace=0.0):
        """The seconds left until the deadline, or until grace seconds after it."""
        return max(0.0, self.at + grace - self._clock())

    def expired(self):
        return self._clock() >= self.at


def _duplicate(connection):
    """A socket object on a duplicate of the connection's descriptor, or None."""
    try:
        descriptor = os.dup(connection.fileno())
    except (OSError, ValueError, psycopg2.Error):
        return None
    try:
        return socket.socket(fileno=descriptor)
    except OSError:
        os.close(descriptor)
        return None


def _quietly(function):
    try:
        function()
    except Exception:
        pass  # A cancel that fails leaves the socket shutdown to bound the operation.


class _Watchdog:
    """Ends the statement of one operation when its deadline passes (TXA-57).

    At the deadline the watchdog asks the server, in a thread of its own and
    on a separate short connection, to cancel the session's statement.  It
    does not use psycopg2's connection.cancel(): psycopg2 sends that cancel
    request with the interpreter lock held, so a server or network that does
    not answer would stop every thread of the client.  If the operation has
    not ended HARD_GRACE_S later, the watchdog shuts the session's socket
    down and the client returns, whatever the server and the network do.  It
    shuts down a duplicate of the descriptor taken when the operation started,
    never a descriptor number that the process may have reused since."""

    def __init__(self, deadline, connection, cancel):
        self._deadline = deadline
        self._cancel = cancel
        self._socket = _duplicate(connection)
        self._stopped = threading.Event()
        self._lock = threading.Lock()
        self.fired = self.shut = False
        self._thread = threading.Thread(target=self._run, name="txa57-deadline", daemon=True)
        self._thread.start()

    def _run(self):
        if self._stopped.wait(self._deadline.remaining()):
            return
        self.fired = True
        if self._cancel is not None:
            threading.Thread(target=_quietly, args=(self._cancel,), name="txa57-cancel", daemon=True).start()
        # HARD_GRACE_S after the deadline, also for an operation that started after it.
        if self._stopped.wait(self._deadline.remaining(HARD_GRACE_S)):
            return
        with self._lock:
            if self._stopped.is_set() or self._socket is None:
                return
            self.shut = True
            try:
                self._socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def stop(self):
        with self._lock:
            self._stopped.set()
        self._thread.join()
        if self._socket is not None:
            self._socket.close()


@contextmanager
def _watching(deadline, connection, cancel):
    if deadline is None:
        yield None
        return
    watchdog = _Watchdog(deadline, connection, cancel)
    try:
        yield watchdog
    finally:
        watchdog.stop()


class DirectClient:
    """Open only explicitly provisioned routes under the operator declaration."""

    def __init__(self, authority_file, *, user, passfile, diagnostics=None, read_limit=None, read_queue=0,
                 read_reserve_s=READ_RESERVE_S, admission_log=False):
        self.authority_file = authority_file
        self.user = user
        self.passfile = Path(passfile).absolute()
        # Off by default; see DirectSession._report_timeout.
        self.diagnostics = diagnostics
        if (type(read_reserve_s) not in (int, float) or not math.isfinite(read_reserve_s) or
                not 0 <= read_reserve_s < MAX_WAIT_MS / 1000):
            raise ValueError("read_reserve_s is at least 0 and shorter than the longest wait")
        self.read_reserve_s = read_reserve_s
        # TXA-57: at most read_limit reader sessions at once, and at most
        # read_queue more waiting for a slot in arrival order.  The limits hold
        # for this client object.
        if read_limit is None:
            if read_queue != 0:
                raise ValueError("read_queue needs read_limit")
            self.admission = None
        else:
            self.admission = AdmissionGate(limit=read_limit, queue_limit=read_queue, record=admission_log)
        self._tickets = count(1)

    def _connect(self, endpoint, declaration, *, timeout=CONNECT_TIMEOUT_S, cancel=False):
        return psycopg2.connect(
            host=endpoint.host, hostaddr=endpoint.address, port=endpoint.port,
            dbname=declaration.database, user=self.user, passfile=str(self.passfile),
            sslmode="verify-full", sslrootcert=str(endpoint.ca), gssencmode="disable",
            channel_binding="require", target_session_attrs="any", connect_timeout=timeout,
            application_name="txa4-cancel" if cancel else "txa4-direct",
            options="-c search_path=pg_catalog -c statement_timeout=" + ("1s" if cancel else "60s"),
        )

    def _cancel_backend(self, endpoint, declaration, pid, started):
        """Ask the server to cancel the statement of one backend of this client.

        PostgreSQL handles it like a cancel request: a COMMIT that waits for a
        synchronous standby returns with a WARNING and stays committed."""
        try:
            with closing(self._connect(endpoint, declaration, timeout=CANCEL_TIMEOUT_S, cancel=True)) as conn:
                conn.autocommit = True
                _send(conn, CANCEL_SQL, pid, started)
        except (psycopg2.Error, OSError):
            pass  # The socket shutdown after HARD_GRACE_S still bounds the operation.

    def _new_session(self, connection, endpoint, declaration, writer):
        return DirectSession(self.authority_file, connection, endpoint, declaration, writer,
                             diagnostics=self.diagnostics)

    @contextmanager
    def open(self, label=None, *, writer=False, deadline=None):
        """A session for one logical request, under its deadline if one is given.

        On a client with read limits a reader session first takes a slot: a
        full queue is REJECTED at once, and the time in the queue counts
        towards the deadline.  A reader leaves the queue with TIMEOUT when
        only read_reserve_s is left, since its WAIT keeps that reserve.
        Without a deadline a reader never queues."""
        if deadline is not None and not isinstance(deadline, Deadline):
            raise Refusal("UNSUPPORTED")
        declaration = self.authority_file.load()
        endpoint = declaration.endpoint(declaration.writer if writer and label is None else label,
                                        writer=writer)
        gate = None if writer else self.admission
        ticket = None
        if gate is not None:
            ticket = next(self._tickets)
            latest = (time.monotonic() + deadline.remaining() - self.read_reserve_s
                      if deadline is not None else -math.inf)
            admission = gate.enter(latest, ticket)
            if admission.status != "admitted":
                raise Refusal("TIMEOUT" if admission.status == "expired" and deadline is not None
                              else "REJECTED")
        try:
            with self._session(endpoint, declaration, writer, deadline) as session:
                yield session
        finally:
            if gate is not None:
                gate.leave(ticket)

    @contextmanager
    def _session(self, endpoint, declaration, writer, deadline):
        if deadline is not None and deadline.expired():
            raise Refusal("TIMEOUT")
        # libpq counts connect_timeout in whole seconds.
        timeout = (CONNECT_TIMEOUT_S if deadline is None else
                   min(CONNECT_TIMEOUT_S, max(1, math.ceil(deadline.remaining()))))
        try:
            connection = self._connect(endpoint, declaration, timeout=timeout)
        except psycopg2.Error as error:
            raise Refusal("TIMEOUT" if deadline is not None and deadline.expired()
                          else "AUTHORITY_UNKNOWN") from error
        if deadline is not None and deadline.expired():
            # The whole seconds of connect_timeout can outlast the deadline.
            connection.close()
            raise Refusal("TIMEOUT")
        with closing(connection):
            try:
                with _watching(deadline, connection, None):
                    session = self._new_session(connection, endpoint, declaration, writer)
            except psycopg2.Error as error:
                if deadline is not None and deadline.expired():
                    raise Refusal("TIMEOUT") from error
                outcome = ("UNSUPPORTED" if error.pgcode in {"3F000", "42501", "42883"}
                           else "AUTHORITY_UNKNOWN")
                raise Refusal(outcome) from error
            except Refusal as refusal:
                if deadline is not None and deadline.expired():
                    raise Refusal("TIMEOUT") from refusal
                raise
            session._deadline = deadline
            session._reserve = self.read_reserve_s
            pid, started = session._identity[2:4]
            session._cancel = lambda: self._cancel_backend(endpoint, declaration, pid, started)
            yield session


class DirectSession:
    # Off unless the client passes diagnostics; see _report_timeout.
    _diagnostics = None
    _waited = None
    # TXA-57: set by DirectClient.open; a session built without it has no deadline.
    _deadline = None
    _cancel = None
    _reserve = READ_RESERVE_S
    # Statements after a COMMIT that returned may run past the deadline, under the watchdog.
    _late = False
    # The capability words that the requests of this session require.  The
    # laboratory workloads require none: every server of the contract delivers
    # by take, and report delivery falls back to take.
    _required = frozenset()
    # The negotiation result that the next cycle may rest on, if any, and the
    # backend incarnation that the session is bound to (TXA-60, experimental).
    _negotiation = None
    _incarnation = None

    def __init__(self, authority_file, connection, endpoint, declaration, writer, *, diagnostics=None):
        self._authority_file = authority_file
        self._diagnostics = diagnostics
        self._connection = self._original = connection
        self._endpoint = endpoint
        self._database = declaration.database
        self._writer = writer
        self._report = None
        # A logical operation owns the physical session through its final
        # outcome. A second caller cannot consume or release its result.
        self._lease = Lock()
        connection.autocommit = True
        if not connection.info.ssl_in_use:
            raise Refusal("AUTHORITY_UNKNOWN")
        self._socket = _socket_identity(connection)
        # The first statement of the session negotiates the contract and loads
        # the library.  The identity statement calls validate, so it comes after.
        self._negotiation = self._negotiate(connection)
        system, database, pid, started, recovery = _identity_fields(_send(connection, IDENTITY_SQL))
        if (system, database) != (declaration.authority.system, declaration.authority.database):
            raise Refusal("CLUSTER_MISMATCH")
        if pid != connection.get_backend_pid() or started is None or recovery == writer:
            raise Refusal("TOPOLOGY_CHANGED")
        self._identity = (system, database, pid, started, recovery)
        # The answer came from the backend that the identity statement names.
        incarnation = self._negotiation.incarnation
        if ((incarnation.system, incarnation.database, incarnation.pid, incarnation.started_us) !=
                (system, database, pid, (started - PG_EPOCH) // timedelta(microseconds=1))):
            raise Refusal("TOPOLOGY_CHANGED")
        self._incarnation = incarnation

    def _negotiate(self, connection):
        """Negotiate the contract on this backend: the result, or a refusal.

        The statement is sent standalone, outside a transaction block and with
        the simple query protocol.  A writer that is answered PROTOCOL_UNPROVED
        sends one more top-level statement and asks once more.  An error of
        these statements ends the session: a cancel and a lost connection keep
        their codes, every other error is UNSUPPORTED with its SQLSTATE.
        """
        repeated = False
        while True:
            try:
                result = negotiation.parse(_send(connection, negotiation.NEGOTIATE_SQL))
                decision = negotiation.decide(result, write=self._writer, required=self._required,
                                              repeated=repeated)
                if decision == negotiation.REPEAT:
                    _send(connection, negotiation.REPEAT_SQL)
            except psycopg2.Error as error:
                connection.close()
                raise Refusal(negotiation.error_outcome(error.pgcode)) from error
            if decision == negotiation.PROCEED:
                break
            if decision != negotiation.REPEAT:
                raise Refusal(decision)
            repeated = True
        # A result is valid only for the backend incarnation that returned it.
        if self._incarnation is not None and result.incarnation != self._incarnation:
            raise Refusal("TOPOLOGY_CHANGED")
        return result

    def _negotiated(self):
        """The negotiation result that the cycle which starts here rests on.

        The session keeps a ready result for its later cycles.  Another
        result serves one cycle, and a refusal of arm or validate with a
        reason of the state list ends a kept one; the next cycle then
        negotiates again before its first statement.
        """
        result = self._negotiation
        if result is None:
            self._idle()
            result = self._negotiate(self._bound())
        self._negotiation = result if result.kept else None
        return result

    def _phase(self, name, **details):
        """A synchronous observation point for the disposable lab driver."""

    def _bound(self):
        if self._deadline is not None and not self._late and self._deadline.expired():
            raise Refusal("TIMEOUT")
        conn = self._connection
        if (conn is not self._original or conn.closed or not conn.info.ssl_in_use or
                _socket_identity(conn) != self._socket or conn.get_backend_pid() != self._identity[2]):
            raise Refusal("TOPOLOGY_CHANGED")
        return conn

    def _idle(self):
        conn = self._bound()
        if not conn.autocommit or conn.info.transaction_status != TRANSACTION_STATUS_IDLE:
            raise Refusal("UNSUPPORTED")

    def _require_identity(self, row):
        if row != self._identity:
            raise Refusal("TOPOLOGY_CHANGED")

    def _policy(self):
        declaration = self._authority_file.load()
        endpoint = declaration.endpoint(self._endpoint.label, writer=self._writer)
        if (endpoint != self._endpoint or declaration.database != self._database or
                (declaration.authority.system, declaration.authority.database) != self._identity[:2]):
            raise Refusal("TOPOLOGY_CHANGED")
        return declaration

    def _same_policy(self, initial):
        if self._authority_file.load().revision != initial.revision:
            raise Refusal("TOPOLOGY_CHANGED")

    def _observe(self, stage, token):
        self._phase("before_history", stage=stage)
        row = _send(self._bound(), VALIDATION_SQL, token)
        self._require_identity(_identity_fields(row))
        outcome, completed, completed_tli, started, started_tli, timeline, raw = row[5:]
        if negotiation.ends_kept_result(outcome):
            self._negotiation = None
        history = None
        if timeline is not None and raw is not None:
            try:
                history = parse_history(timeline, raw.encode("ascii"))
            except (HistoryError, UnicodeError) as error:
                raise Refusal("HISTORY_UNKNOWN") from error
        system, database, pid, _, recovery = self._identity
        observation = Observation(self._endpoint.label, system, database, history,
                                  _point(completed, completed_tli), _point(started, started_tli),
                                  None, recovery, pid)
        self._phase("replay", stage=stage, observation=observation, local_outcome=outcome)
        return observation, outcome

    @contextmanager
    def _guard(self):
        """Run one operation under the session's deadline (TXA-57)."""
        if self._deadline is None:
            yield
            return
        watchdog = _Watchdog(self._deadline, self._original, self._cancel)
        try:
            yield
        finally:
            watchdog.stop()
            self._late = False
            if watchdog.fired:
                # No late cancel can reach a later statement: the session ends here.
                self._original.close()

    def _expired(self):
        return self._deadline is not None and self._deadline.expired()

    def _wait_budget(self, wait_ms):
        """The WAIT's own timeout, which ends the reserve before the deadline."""
        if self._deadline is None:
            return wait_ms
        left = math.floor((self._deadline.remaining() - self._reserve) * 1000)
        if left < 1:
            raise Refusal("TIMEOUT")
        return min(wait_ms, left)

    def _wait(self, end, timeout):
        self._idle()
        begin = f"{end >> 32:X}/{end & 0xFFFFFFFF:X}"
        started = datetime.now(timezone.utc) if self._waited is not None else None
        status, = _send(self._bound(), WAIT_SQL, begin, f"{timeout}ms")
        if started is not None:
            self._waited.update(started=started, ended=datetime.now(timezone.utc), status=status)
        self._phase("wait_finished", status=status)
        if status != "success":
            raise Refusal({"timeout": "TIMEOUT", "not in recovery": "TOPOLOGY_CHANGED"}
                          .get(status, "HISTORY_UNKNOWN"))

    def _snapshot_requests(self, request):
        return [request]

    def _snapshot(self, request, isolation):
        self._idle()
        _send(self._bound(), READ_SNAPSHOT[isolation])
        self._phase("transaction_open", isolation=isolation)
        snapshot, stamp, receipts = _send(self._bound(), RECEIPTS_SQL, self._snapshot_requests(request))
        rows = {req: (req, operation, int(xid)) for req, operation, xid in receipts}
        self._phase("snapshot", isolation=isolation, snapshot=snapshot, stamp=stamp, receipts=rows)
        _send(self._bound(), "COMMIT")
        self._idle()
        return rows.get(request)

    def protected_read(self, request, token, *, isolation="read committed", wait_ms=None):
        """Validate, take a fresh snapshot, and withhold the row until the final check."""
        if not self._lease.acquire(blocking=False):
            return ReadResult("UNSUPPORTED")
        try:
            if self._writer or isolation not in READ_SNAPSHOT:
                return ReadResult("UNSUPPORTED")
            if wait_ms is not None and (type(wait_ms) is not int or not 1 <= wait_ms <= MAX_WAIT_MS):
                return ReadResult("UNSUPPORTED")
            if (isinstance(token, str) and len(token) <= TOKEN_LIMIT and token.isascii()
                    and "\0" not in token and token.startswith("TXA1:v1:")):
                return ReadResult("UNSUPPORTED")
            try:
                anchor = parse_exact_token(token)
            except TokenError:
                return ReadResult("INVALID_TOKEN")
            if anchor.request != request:
                return ReadResult("INVALID_TOKEN")

            with self._guard():
                cycle = self._read_cycle(anchor, lambda: self._snapshot(request, isolation),
                                         wait_ms, confirm_divergence=True)
            if self._waited is not None:
                self._report_timeout(cycle.outcome, request, anchor)
            if self._expired():
                # Nothing decided after the deadline is SATISFIED (TXA-57).
                return ReadResult("TIMEOUT")
            if cycle.outcome != COVERED:
                return ReadResult(cycle.outcome)
            if cycle.held is None or cycle.held[2] != anchor.xid:
                return ReadResult("HISTORY_UNKNOWN")
            return ReadResult("SATISFIED", cycle.held)
        finally:
            self._lease.release()

    def _report_timeout(self, outcome, request, anchor):
        """Hand a TIMEOUT to the diagnostics after the outcome is fixed.

        The diagnostics sample on their own connections in their own thread and
        never change the outcome.  Only the fingerprint of the token leaves the
        session."""
        waited, self._waited = self._waited, None
        if outcome != "TIMEOUT" or waited.get("status") != "timeout":
            return
        try:
            observation = waited["observation"]
            system, database, pid, started, recovery = self._identity
            self._diagnostics.submit(dict(
                request=request, side="read", phase="wait", outcome=outcome, phase_result="timeout",
                started_at=waited["started"], ended_at=waited["ended"],
                node=dict(endpoint=self._endpoint.label, system=system, database=database, backend_pid=pid,
                          backend_start=started, in_recovery=recovery),
                authority_generation=waited["revision"][-1][:16],
                target=dict(kind="exact", lsn=anchor.end, timeline=anchor.timeline,
                            token_sha256=fingerprint(anchor.token)),
                replay=dict(completed=dict(lsn=observation.completed.end, timeline=observation.completed.tli),
                            started=dict(lsn=observation.started.end, timeline=observation.started.tli))))
        except Exception:
            pass  # A diagnostic failure never reaches the caller; the lab audit counts the records.

    def _read_cycle(self, anchor, snapshot, wait_ms, *, confirm_divergence=False, issuing_lineage=None):
        """Complete the physical proof before returning any held read value.

        COVERED here is private protocol evidence. Each laboratory workload
        has its own admission and result contract; the receipt caller still
        verifies its receipt before returning SATISFIED.

        A caller whose dependencies are bound to their issuing lineage passes
        the recorded incarnation.  The receipt workload has no such binding.
        """
        token = anchor.token
        transaction_started = False
        try:
            self._idle()
            initial_policy = self._policy()
            authority = initial_policy.authority
            if issuing_lineage is not None:
                # A dependency of another deployment or database is refused as such, before its
                # lineage is compared.  Neither check uses a position of the token.
                if (anchor.system, anchor.database) != (authority.system, authority.database):
                    return _ReadCycle("CLUSTER_MISMATCH")
                # The declaration that this cycle holds has to supply the same incarnation for
                # the token's timeline.  Two branches can agree in everything that the token
                # carries, so this is decided before any position of the token is used, and
                # it never yields DIVERGED.
                matched = initial_policy.lineage.get(anchor.timeline) == issuing_lineage
                self._phase("issuing_lineage", timeline=anchor.timeline, matched=matched)
                if not matched:
                    return _ReadCycle("AUTHORITY_UNKNOWN")
            self._negotiated()
            before, local_outcome = self._observe("initial", token)
            pre_snapshot = coverage(authority, before, anchor)
            self._phase("preliminary", verdict=pre_snapshot, observation=before)
            if pre_snapshot == "BEHIND" and wait_ms is not None:
                # The origin may be on a future branch of the designated lineage.
                # A known conflicting origin cannot become eligible by waiting.
                future_origin = (local_outcome == "HISTORY_UNKNOWN" and
                                 before.history.branch(anchor.timeline) is None)
                if local_outcome != "BEHIND" and not future_origin:
                    return _ReadCycle("HISTORY_UNKNOWN")
                compatibility = eligibility(authority, before, before.started)
                if compatibility != COVERED:
                    return _ReadCycle(compatibility)
                self._same_policy(initial_policy)
                timeout = self._wait_budget(wait_ms)
                if self._diagnostics is not None:
                    self._waited = dict(observation=before, revision=initial_policy.revision)
                self._wait(anchor.end, timeout)
                self._same_policy(initial_policy)
                before, local_outcome = self._observe("after_wait", token)
                pre_snapshot = coverage(authority, before, anchor)
            if pre_snapshot != COVERED:
                if confirm_divergence and pre_snapshot == "DIVERGED":
                    self._bound()
                    self._same_policy(initial_policy)
                    return _ReadCycle(pre_snapshot, revision=initial_policy.revision,
                                      observation=before)
                return _ReadCycle(pre_snapshot)
            if local_outcome != COVERED:
                if confirm_divergence and local_outcome == "DIVERGED":
                    return _ReadCycle("HISTORY_UNKNOWN")
                return _ReadCycle(local_outcome)

            self._phase("pre_snapshot", observation=before)
            self._same_policy(initial_policy)
            transaction_started = True
            held = snapshot()
            transaction_started = False
            self._phase("before_release")
            after, local_outcome = self._observe("release", token)
            self._bound()
            self._same_policy(initial_policy)
            verdict = release(authority, before, after, anchor, pre_snapshot=pre_snapshot)
            if verdict != "SATISFIED":
                if confirm_divergence and verdict == "DIVERGED":
                    return _ReadCycle(verdict, revision=initial_policy.revision,
                                      observation=after)
                return _ReadCycle(verdict)
            if local_outcome != COVERED:
                if confirm_divergence and local_outcome == "DIVERGED":
                    return _ReadCycle("HISTORY_UNKNOWN")
                return _ReadCycle(local_outcome)
            return _ReadCycle(COVERED, held, initial_policy.revision, after)
        except Refusal as error:
            if transaction_started:
                self._original.close()
            return _ReadCycle(error.outcome)
        except (psycopg2.Error, OSError) as error:
            self._original.close()
            code = getattr(error, "pgcode", None)
            self._phase("read_error", sqlstate=code)
            if code == "57014":
                return _ReadCycle("CANCELLED")
            if code is None or code.startswith("08") or code in {"57P01", "57P02", "40001"}:
                return _ReadCycle("TOPOLOGY_CHANGED")
            return _ReadCycle("HISTORY_UNKNOWN")

    def _report_delivery(self):
        """Whether this session may arm with report delivery, asked once while
        the session is idle (rule 1).  A server or role without it, or a
        negotiation refused for a missing privilege or function, stays with
        take; the session is in autocommit mode, so it stays usable."""
        if self._report is None:
            self._idle()
            try:
                capabilities, allowed = _send(self._bound(), token_report.NEGOTIATE_SQL)
            except psycopg2.Error as error:
                if not token_report.negotiation_refused(error.pgcode):
                    raise
                self._report = False
                self._phase("negotiated", capabilities=None, allowed=None, report=False,
                            refused=error.pgcode)
            else:
                self._report = token_report.report_supported(capabilities, allowed)
                self._phase("negotiated", capabilities=capabilities, allowed=allowed,
                            report=self._report)
        return self._report

    def capture(self, request, operation, payload="txa4-receipt", *, delivery="take"):
        """Take one exact token for an explicitly armed write on the owned session.

        With delivery "report" the token arrives as the reported parameter
        pg_txanchor.commit_token with COMMIT's ReadyForQuery, if the server and
        role offer it; the client pairs it with its own arm by sequence number
        and request ID, compared as strings (design 4.8)."""
        if not self._lease.acquire(blocking=False):
            return CaptureResult("UNSUPPORTED")
        try:
            def write_receipt():
                captured, = _send(self._bound(), "SELECT txanchor.capture_write(%s, %s, %s)",
                                  request, operation, payload)
                if captured != "CAPTURED":
                    raise Refusal(captured)

            with self._guard():
                return self._capture_cycle(request, write_receipt, delivery=delivery)
        finally:
            self._lease.release()

    def _capture_cycle(self, request, write, *, delivery="take", bind_lineage=False):
        """Keep the original backend through the armed write, COMMIT and take.

        With bind_lineage the result names the lineage incarnation of the
        writer's timeline, from the declaration that the cycle holds unchanged
        until the token is issued.
        """
        if not self._writer:
            return CaptureResult("UNSUPPORTED")
        if not isinstance(request, str) or not REQUEST.fullmatch(request):
            return CaptureResult("INVALID_TOKEN")
        if delivery not in ("take", "report"):
            return CaptureResult("UNSUPPORTED")
        commit_sent = committed = write_started = False
        self._late = False
        try:
            self._idle()
            policy = self._policy()
            # The token's timeline is the writer's.  Without an incarnation for it the
            # write does not start.
            incarnation = policy.lineage.get(policy.authority.history.tli) if bind_lineage else None
            if bind_lineage and incarnation is None:
                raise Refusal("AUTHORITY_UNKNOWN")
            # Read before BEGIN; the session's first statement loaded the library.
            self._negotiated()
            self._require_identity(_identity_fields(_send(self._bound(), IDENTITY_SQL)))
            report = delivery == "report" and self._report_delivery()
            _send(self._bound(), "BEGIN")
            write_started = True
            self._phase("before_arm", request=request)
            if report:
                armed, = _send(self._bound(), token_report.ARM_SQL, request)
                sequence = token_report.armed_sequence(armed)
                refused = sequence is None
            else:
                armed, = _send(self._bound(), "SELECT txanchor.arm(%s)", request)
                refused = armed != "ARMED"
            if refused:
                # A refusal with a reason of the state list ends the kept result.
                if negotiation.ends_kept_result(armed):
                    self._negotiation = None
                raise Refusal(armed)
            self._phase("before_write", request=request)
            write()
            xid, = _send(self._bound(), "SELECT pg_catalog.pg_current_xact_id_if_assigned()")
            if xid is None:
                raise Refusal("WRITE_FAILED")
            self._phase("before_commit", request=request, xid=int(xid))
            self._same_policy(policy)
            connection = self._bound()
            commit_sent = True
            with connection.cursor() as cursor:
                cursor.execute("COMMIT")
                if cursor.statusmessage == "ROLLBACK":
                    # PostgreSQL may acknowledge COMMIT with a rollback tag
                    # when the transaction was already aborted.
                    commit_sent = False
                    self._phase("commit_rolled_back", request=request)
                    raise Refusal("WRITE_FAILED")
                if cursor.statusmessage != "COMMIT":
                    raise Refusal("COMMIT_UNKNOWN")
            committed = True
            # A cancel at the deadline may have ended COMMIT's wait for a
            # synchronous standby; the token is still taken, within the grace.
            self._late = True
            self._phase("committed", request=request, xid=int(xid))
            self._idle()
            if report:
                # libpq has read the value with COMMIT's ReadyForQuery.
                value = self._bound().get_parameter_status(token_report.PARAMETER)
                self._phase("reported", request=request, xid=int(xid), sequence=sequence,
                            value=value)
                self._same_policy(policy)
                token = token_report.reported_outcome(value, sequence, request)
                if token is None:
                    raise Refusal("NO_TOKEN")
            else:
                self._phase("before_take", request=request, xid=int(xid))
                self._same_policy(policy)
                # The capture API consumes its result in the first statement after COMMIT.
                token, = _send(self._bound(), "SELECT txanchor.take_commit_token(%s)", request)
            if token.startswith("UNAVAILABLE:"):
                self._phase("report_refused" if report else "take_refused", request=request,
                            outcome=token)
                raise Refusal(token)
            self._require_identity(_identity_fields(_send(self._bound(), IDENTITY_SQL)))
            anchor = parse_exact_token(token)
            authority = policy.authority
            if ((anchor.request, anchor.xid) != (request, int(xid)) or
                    (anchor.system, anchor.database) != (authority.system, authority.database) or
                    anchor.timeline != authority.history.tli or
                    anchor.ancestry != ancestry_digest(authority.history.forks)):
                raise Refusal("INVALID_TOKEN")
            self._same_policy(policy)
            self._phase("captured", request=request, token=token, xid=anchor.xid)
            return CaptureResult("EXACT", token, expired=self._expired(), lineage=incarnation)
        except (Refusal, TokenError, psycopg2.Error, OSError) as error:
            if write_started:
                self._original.close()
            expired = self._expired()
            if committed:
                return CaptureResult("COMMITTED_NO_TOKEN", expired=expired)
            if commit_sent:
                return CaptureResult("COMMIT_UNKNOWN", expired=expired)
            if expired:
                # COMMIT was never sent, so nothing committed.
                return CaptureResult("TIMEOUT", expired=True)
            return CaptureResult(error.outcome if isinstance(error, Refusal) else "WRITE_FAILED")
        finally:
            self._late = False

