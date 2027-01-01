"""The laboratory's reference client over direct, authenticated PostgreSQL sessions.

DirectClient opens sessions on the targets that the operator's declaration designates, under the
bounds of a request: one deadline, a bounded queue for readers, a bounded number of connections.
DirectSession runs a registered operation of a caller through the one protected cycle of
protected_cycle.py.  The receipt workload and the application table of application_profile.py are
callers of the same session and of the same cycle.

What a caller gets back is decided in this order: the cycle, then the workload's own check, then the
last look at the deadline.  The last two can only refuse.  The session belongs to the request until
that look has fixed the result.  Nothing here is a stable interface."""

import math
import os
import re
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass, field, replace
from functools import partial
from itertools import count
from pathlib import Path

import psycopg2
from psycopg2.extensions import libpq_version

from admission_gate import AdmissionGate, Ticket
from backend_lease import VerifiedBackend
from contract_sql import CANCEL_SQL, MAX_WAIT_MS, STATEMENT_TIMEOUT_S, startup_options
from cycle_counters import CycleCounters
from direct_transport import DRIVER_ERRORS, DirectTransport, finish
from lineage import TOKEN_LIMIT, TokenError, parse_exact_token
from negotiation import CONTRACT
from outcomes import NOT_COMMITTED, NOT_STARTED, ActiveProfile, Envelope, Refusal, Validity, refusals_only
from protected_cycle import (
    READ_REFUSALS, UNBOUND, WRITE_REFUSALS, StatementFailed, WriteDecision, read_cycle, write_cycle,
)
from receipt_workload import ReceiptRead, ReceiptWrite
from request_bounds import HARD_GRACE_S, Cancels, ConnectionBound, Deadline, NotWatched, Place, Watchdog
from timeout_record import fingerprint

REQUEST = re.compile(r"[A-Za-z0-9_.-]{1,64}")
ISOLATIONS = ("read committed", "repeatable read")
CONNECT_TIMEOUT_S = 5


def connect_minimum(version):
    """The shortest connect_timeout that libpq really uses: before version 17 it makes two seconds of one."""
    return 1 if version >= 170000 else 2


CONNECT_MINIMUM_S = connect_minimum(libpq_version())
# The whole life of the short connection that asks the server to cancel a statement.
CANCEL_LIMIT_S = 1.0
# The time a protected read keeps after its WAIT for the snapshot and the release check.
READ_RESERVE_S = 1.0
READ_LIMIT, READ_QUEUE = 8, 16
# Connections to one target, cancel requests included.
CONNECTION_LIMIT = 32


def _dates_are_iso():
    """Whether PGDATESTYLE leaves the session with the ISO dates that `options` asks for.

    libpq passes the variable on in a startup parameter of its own, which the server applies after
    `options`.  With another style psycopg2 sends SET datestyle inside connect(), and nothing would
    end that statement at a deadline."""
    style = os.environ.get("PGDATESTYLE", "").lower()
    return style in ("", "default") or style.startswith("iso")


def _in_time(deadline):
    """Whether the deadline of a request has not passed.  A request without one is refused at once."""
    return not isinstance(deadline, Deadline) or not deadline.expired()


class _ObserverFailed(BaseException):
    """An observation point of the lab driver raised: the failed check of a suite, no result."""

    def __init__(self, error):
        super().__init__(error)
        self.error = error


@dataclass(frozen=True)
class DependentRead:
    """What a caller registers for one read: the operation, the anchor of the dependency's token, and
    the lineage incarnation that the token was issued with."""
    operation: object
    anchor: object
    lineage: str | None = None


@dataclass(frozen=True)
class Completed:
    """One finished request, for the caller that registered its operation."""
    outcome: str
    reason: str | None
    envelope: Envelope
    held: object = None
    decision: object = None


@dataclass(frozen=True)
class CaptureResult:
    outcome: str
    token: str | None = None
    # The deadline passed before the capture returned.  With EXACT, the client's cancel may have
    # ended COMMIT's wait for a synchronous standby: the transaction committed on the writer, but the
    # standby's acknowledgement is not confirmed.
    expired: bool = False
    # The lineage incarnation that the declaration of the cycle supplied for the token's timeline.
    lineage: str | None = None
    reason: str | None = None
    state: str | None = None
    envelope: Envelope | None = field(default=None, compare=False, repr=False)


@dataclass(frozen=True)
class ReadResult:
    outcome: str
    receipt: tuple | None = None
    reason: str | None = None
    envelope: Envelope | None = field(default=None, compare=False, repr=False)


def _capture(done):
    decision = done.decision or WriteDecision(done.outcome, NOT_STARTED)
    exact = done.outcome == "EXACT"
    return CaptureResult(done.outcome, decision.token if exact else None, not done.envelope.in_time,
                         decision.lineage if exact else None, done.reason, decision.state, done.envelope)


def _receipt(done):
    return ReadResult(done.outcome, done.held, done.reason, done.envelope)


class DirectSession:
    """One verified backend of a client, for one request at a time."""

    def __init__(self, client, connection, endpoint, declaration, writer, deadline):
        self._client, self._writer = client, writer
        self._endpoint, self._declaration = endpoint, declaration
        # The deadline of the request that opens the session.  It serves no later one.
        self._opening = deadline
        try:
            self._transport = client.transport_class(connection, phase=self._observed, reserve_s=client.read_reserve_s,
                                                     record_waits=client.diagnostics is not None)
        except DRIVER_ERRORS as error:
            raise Refusal("AUTHORITY_UNKNOWN", "CONNECTION") from error
        self._transport.start(deadline)
        try:
            with client.watchdog.watch(deadline, abandon=self._transport.abandon):
                self._backend = VerifiedBackend(self._transport, client.authority_file, endpoint, declaration,
                                                writer=writer)
        except Exception as error:
            self._transport.dispose()
            if isinstance(error, NotWatched):
                raise Refusal("REJECTED", "NOT_WATCHED") from error
            if deadline.expired():
                raise Refusal("TIMEOUT", "DEADLINE") from error
            raise
        except BaseException:
            self._transport.dispose()
            raise

    def dispose(self):
        self._transport.dispose()

    def _phase(self, name, **details):
        """A synchronous observation point for the disposable lab driver."""

    def _observed(self, name, **details):
        """Pass an observation point on.  A driver error or a refusal that the lab driver raises there
        ends the cycle like one of its own; anything else goes through to the suite unchanged."""
        try:
            self._phase(name, **details)
        except DRIVER_ERRORS as error:
            raise self._transport.failed(error) from error
        except (Refusal, StatementFailed):
            raise
        except Exception as error:
            raise _ObserverFailed(error) from error

    def _budget(self, deadline):
        """The deadline of the request that starts now: its own, or for the first one that of `open`."""
        opening, self._opening = self._opening, None
        deadline = deadline or opening
        if not isinstance(deadline, Deadline):
            raise Refusal("UNSUPPORTED:DEADLINE_REQUIRED")
        return deadline

    def _expire(self):
        """At the deadline: ask the server to end the statement that runs."""
        if self._transport.cancellable:
            pid, started = self._backend.identity[2:4]
            self._client.cancels.start(self._endpoint.label, partial(
                self._client._cancel_backend, self._endpoint, self._declaration,
                self._client.user if self._writer else self._client.reader_user, pid, started))

    def _run(self, deadline, prepare, cycle, classify):
        """Lease the backend, run one cycle under the watchdog, and return what `classify` makes of its
        decision.

        The lease ends after that.  As long as the result of this request is open, another one on the
        session is refused with LEASE_BUSY.  The watchdog looks at the cycle alone: afterwards no
        statement runs that it could end."""
        with self._backend.lease(deadline, prepare) as lease:
            watched = None
            try:
                with self._client.watchdog.watch(deadline, expire=self._expire,
                                                 abandon=self._transport.abandon) as watched:
                    decision = cycle(lease)
            except NotWatched as error:
                raise Refusal("REJECTED", "NOT_WATCHED") from error
            except _ObserverFailed as failure:
                raise failure.error
            finally:
                cause = self._transport.cause or lease.cause
                if watched is not None and watched.expired:
                    # A cancel can still be on its way.  This connection serves no other statement.
                    cause = "DEADLINE"
                    self._transport.discard(cause)
                if cause is not None:
                    self._client.counters.add("lease", cause)
            return classify(decision)

    def run_read(self, prepare, request, *, wait_ms=None, deadline=None):
        """Run a registered read through the protected cycle.

        `prepare()` looks at the arguments of the request and returns the DependentRead.  It runs when the
        backend is reserved for the request; see VerifiedBackend.lease.  A token without its issuing
        lineage is no dependency, except for a client of the laboratory (`unbound_tokens`).
        `operation.check` is the workload's own check of the held value.  It runs only after the cycle
        has decided SATISFIED in time, and all it can do is refuse.  Nothing interrupts it: a check that
        does not return keeps the result and the session."""
        read = lineage = None

        def prepared():
            nonlocal read, lineage
            read = prepare()
            # The mode belongs to the client: whoever presents a token cannot ask for it.
            lineage = None if read.lineage is UNBOUND else read.lineage
            if lineage is None and self._client.unbound_tokens:
                lineage = UNBOUND

        def result(outcome, reason, **options):
            binding = None if lineage is None else "none" if lineage is UNBOUND else "issuing-lineage"
            return self._client.read_result(request, outcome, reason, binding=binding, **options)

        def classify(decision):
            outcome, reason = decision.outcome, decision.reason
            if outcome == "SATISFIED" and not deadline.expired():
                try:
                    with refusals_only(READ_REFUSALS):
                        read.operation.check(decision.held)
                except Refusal as refusal:
                    outcome, reason = refusal.outcome, refusal.reason
            # The result is what this look finds.  How late the caller gets it changes nothing any more.
            in_time = not deadline.expired()
            if not in_time:
                outcome, reason = "TIMEOUT", reason or "DEADLINE"
            if outcome != "SATISFIED":
                # Rows that are not released stay with nobody.
                decision = replace(decision, held=None)
            self._report_timeout(decision, request, read.anchor)
            return result(outcome, reason, decision=decision, held=decision.held, in_time=in_time)

        try:
            self._client.require_own_process()
            deadline = self._budget(deadline)
            if self._writer:
                raise Refusal("UNSUPPORTED", "WRITER_SESSION")
            return self._run(
                deadline, prepared,
                lambda lease: read_cycle(lease, read.operation, read.anchor, lineage=lineage, wait_ms=wait_ms,
                                         phase=self._observed),
                classify)
        except Refusal as refusal:
            # No cycle ran.
            return result(refusal.outcome, refusal.reason, in_time=_in_time(deadline))

    def run_write(self, prepare, request, *, report=False, require_lineage=False, read_transaction_id=True,
                  deadline=None):
        """Run a registered write through the protected cycle.

        `prepare()` looks at the arguments of the request and returns the operation; see run_read.  The
        state comes from the cycle alone.  A deadline that passed changes the code of a write that is
        known not to have committed, and nothing else."""
        operation = None

        def prepared():
            nonlocal operation
            if not isinstance(request, str) or not REQUEST.fullmatch(request):
                raise Refusal("INVALID_TOKEN", "REQUEST_ID")
            operation = prepare()

        def classify(decision):
            in_time = not deadline.expired()
            outcome = decision.outcome
            if not in_time and decision.state in {NOT_STARTED, NOT_COMMITTED}:
                outcome = "TIMEOUT"
            return self._client.write_result(request, outcome, decision.reason, decision=decision, in_time=in_time)

        try:
            self._client.require_own_process()
            deadline = self._budget(deadline)
            if not self._writer:
                raise Refusal("UNSUPPORTED", "READER_SESSION")
            return self._run(deadline, prepared, lambda lease: write_cycle(
                lease, operation, request, report=report, require_lineage=require_lineage,
                read_transaction_id=read_transaction_id, phase=self._observed), classify)
        except Refusal as refusal:
            # No cycle ran.
            return self._client.refused_write(request, refusal, deadline)

    def _report_timeout(self, decision, request, anchor):
        """Hand a TIMEOUT to the diagnostics after the outcome is fixed.

        The diagnostics sample on their own connections in their own thread and never change the
        outcome.  Only the fingerprint of the token leaves the session."""
        # A client without diagnostics records no wait.
        waited = self._transport.waited
        if decision.outcome != "TIMEOUT" or not waited or waited["status"] != "timeout":
            return
        try:
            observation = decision.observation
            system, database, pid, started, recovery = self._backend.identity
            self._client.diagnostics.submit(dict(
                request=request, side="read", phase="wait", outcome=decision.outcome, phase_result="timeout",
                started_at=waited["started"], ended_at=waited["ended"],
                node=dict(endpoint=self._endpoint.label, system=system, database=database, backend_pid=pid,
                          backend_start=started, in_recovery=recovery),
                authority_generation=decision.revision[-1][:16],
                target=dict(kind="exact", lsn=anchor.end, timeline=anchor.timeline,
                            token_sha256=fingerprint(anchor.token)),
                replay=dict(completed=dict(lsn=observation.completed.end, timeline=observation.completed.tli),
                            started=dict(lsn=observation.started.end, timeline=observation.started.tli))))
        except Exception:
            pass  # A diagnostic failure never reaches the caller; the lab audit counts the records.

    def _snapshot_requests(self, request):
        return [request]

    def capture(self, request, operation, payload="txa4-receipt", *, delivery="take", **options):
        """Take one exact token for a controlled write into the receipt table.

        With delivery "report" the token arrives as the reported parameter pg_txanchor.commit_token
        with COMMIT's ReadyForQuery, if the server and the role offer it; the client pairs it with its
        own arm by sequence number and request ID, compared as strings."""
        def prepare():
            if delivery not in ("take", "report"):
                raise Refusal("UNSUPPORTED", "DELIVERY")
            return ReceiptWrite(request, operation, payload)

        # Without a lineage the token could not be bound to the branch that issues it.
        return _capture(self.run_write(prepare, request, report=delivery == "report",
                                       require_lineage=not self._client.unbound_tokens, **options))

    def protected_read(self, request, token, *, isolation="read committed", wait_ms=None, lineage=None,
                       deadline=None):
        """Validate, take a fresh snapshot, and withhold the receipt until the final check.

        `lineage` is what the capture named with the token; see run_read."""
        def prepare():
            anchor = self._receipt_anchor(request, token, isolation, wait_ms)
            operation = ReceiptRead(request, anchor.xid, isolation, requests=self._snapshot_requests(request),
                                    phase=self._observed)
            return DependentRead(operation, anchor, lineage)

        return _receipt(self.run_read(prepare, request, wait_ms=wait_ms, deadline=deadline))

    @staticmethod
    def _receipt_anchor(request, token, isolation, wait_ms):
        require_read_options(isolation, wait_ms)
        if (isinstance(token, str) and len(token) <= TOKEN_LIMIT and token.isascii()
                and "\0" not in token and token.startswith("TXA1:v1:")):
            raise Refusal("UNSUPPORTED", "TOKEN_VERSION")
        try:
            anchor = parse_exact_token(token)
        except TokenError as error:
            raise Refusal("INVALID_TOKEN", "MALFORMED") from error
        if anchor.request != request:
            raise Refusal("INVALID_TOKEN", "REQUEST_MISMATCH")
        return anchor

    # The suites reach the parts of a session through these names.
    @property
    def _connection(self):
        return self._transport.connection

    @_connection.setter
    def _connection(self, connection):
        self._transport.connection = connection

    @property
    def _identity(self):
        return self._backend.identity

    @property
    def _negotiation(self):
        return self._backend.kept


def require_read_options(isolation, wait_ms):
    if not isinstance(isolation, str) or isolation not in ISOLATIONS:
        raise Refusal("UNSUPPORTED", "ISOLATION")
    if wait_ms is not None and (type(wait_ms) is not int or not 1 <= wait_ms <= MAX_WAIT_MS):
        raise Refusal("UNSUPPORTED", "WAIT_LIMIT")


class DirectClient:
    """Open only explicitly provisioned routes under the operator declaration.

    `user` is the login of writer sessions and `reader_user` the one of reader sessions.  A reader
    whose role holds a call of the write protocol is refused in every read cycle.

    `unbound_tokens` issues and accepts a receipt token without its issuing lineage.  Two writer
    branches can agree in everything that a token carries, so it is for conformance suites that check
    the content of what they read, and for nothing else.

    A client belongs to the process that made it."""

    session_class, transport_class = DirectSession, DirectTransport

    def __init__(self, authority_file, *, user, passfile, reader_user=None, diagnostics=None, read_limit=READ_LIMIT,
                 read_queue=READ_QUEUE, read_reserve_s=READ_RESERVE_S, connection_limit=CONNECTION_LIMIT,
                 admission_log=False, unbound_tokens=False):
        self._process = os.getpid()
        self.authority_file = authority_file
        self.unbound_tokens = unbound_tokens
        self.user, self.reader_user = user, reader_user or user
        self.passfile = Path(passfile).absolute()
        # Off by default; see DirectSession._report_timeout.
        self.diagnostics = diagnostics
        if type(read_reserve_s) not in (int, float) or not 0 <= read_reserve_s < MAX_WAIT_MS / 1000:
            raise ValueError("read_reserve_s is at least 0 and shorter than the longest wait")
        if read_limit is None:
            raise ValueError("read_limit is a finite number")
        self.read_reserve_s = read_reserve_s
        # At most read_limit reader sessions at once, and at most read_queue more waiting for a slot
        # in arrival order.  Every bound holds for this client object.
        self.admission = AdmissionGate(limit=read_limit, queue_limit=read_queue, record=admission_log)
        self.connections = ConnectionBound(connection_limit)
        self.counters = CycleCounters()
        self.watchdog = Watchdog(counters=self.counters)
        self.cancels = Cancels(self.connections, self.counters)
        self._tickets = count(1)

    @property
    def profile(self):
        """The active profile that every result names.  Whether this combination is qualified for an
        operation is decided in the cycle."""
        return ActiveProfile(CONTRACT, self.transport_class.adapter, self.authority_file.provider)

    def require_own_process(self):
        """Refuse after a fork, before any lock: another thread may have held it, and it stays held."""
        if os.getpid() != self._process:
            raise Refusal("REJECTED", "FORKED")

    def close(self, timeout_s=5.0):
        """End the threads of this client.  Returns False when one still runs after `timeout_s`."""
        if os.getpid() != self._process:
            return True
        return self.watchdog.close(timeout_s) and self.cancels.join(timeout_s)

    def _connect(self, endpoint, declaration, *, user=None, timeout=CONNECT_TIMEOUT_S, writer=False, cancel=False):
        # An asynchronous connection is bounded by the client's own clock, not by connect_timeout.
        kind = (dict(application_name="txa4-cancel", async_=1) if cancel else
                dict(application_name="txa4-direct", connect_timeout=timeout))
        # psycopg2 would send SET datestyle inside connect() when the server's default is not ISO: a
        # statement before the first one of the contract, which no bound of this client covers.
        return psycopg2.connect(
            options=startup_options(CANCEL_LIMIT_S if cancel else STATEMENT_TIMEOUT_S,
                                    isolation=cancel or not writer),
            client_encoding="UTF8", host=endpoint.host, hostaddr=endpoint.address, port=endpoint.port,
            dbname=declaration.database, user=user or self.user, passfile=str(self.passfile),
            sslmode="verify-full", sslrootcert=str(endpoint.ca), gssencmode="disable",
            channel_binding="require", target_session_attrs="any", **kind)

    def _cancel_backend(self, endpoint, declaration, user, pid, started):
        """Ask the server, on a short connection of its own, to cancel the statement of one backend.

        psycopg2's connection.cancel() is no alternative: it sends the request with the interpreter
        lock held, so a server that does not answer would stop every thread of the client.  PostgreSQL
        handles this one like a cancel request: a COMMIT that waits for a synchronous standby returns
        with a warning and stays committed."""
        limit = time.monotonic() + CANCEL_LIMIT_S
        with closing(self._connect(endpoint, declaration, user=user, cancel=True)) as connection:
            finish(connection, limit)
            # The connection itself refers only weakly to the cursor whose answer it waits for.
            cursor = connection.cursor()
            cursor.execute(CANCEL_SQL, (pid, started.isoformat()))
            finish(connection, limit)

    @contextmanager
    def open(self, label=None, *, writer=False, deadline=None):
        """A session for one logical request, under its deadline.

        A reader first takes a slot.  The time in the queue counts towards the deadline.  Once only
        read_reserve_s is left a reader gets TIMEOUT and no slot, on arrival as in the queue: the
        reserve belongs to the checks after its WAIT, whether it waits or not.  A reader that still
        has time is REJECTED at once when the queue is full."""
        self.require_own_process()
        if not isinstance(deadline, Deadline):
            raise Refusal("UNSUPPORTED:DEADLINE_REQUIRED")
        if not _dates_are_iso():
            raise Refusal("UNSUPPORTED", "ENVIRONMENT")
        with refusals_only(WRITE_REFUSALS if writer else READ_REFUSALS):
            declaration = self.authority_file.load()
            endpoint = declaration.endpoint(declaration.writer if writer and label is None else label, writer=writer)
        if writer:
            with self._session(endpoint, declaration, True, deadline) as session:
                yield session
            return
        ticket = Ticket(next(self._tickets), time.monotonic() + deadline.remaining() - self.read_reserve_s)
        try:
            admission = self.admission.admit(ticket)
            self.counters.add("admission", admission.status)
            if admission.status == "late":
                raise Refusal("TIMEOUT", "DEADLINE" if deadline.expired() else "RESERVE")
            if admission.status != "admitted":
                raise Refusal("TIMEOUT" if admission.status == "expired" else "REJECTED", "READ_QUEUE")
            with self._session(endpoint, declaration, False, deadline) as session:
                yield session
        finally:
            # This store gives back what the read had at the gate, whatever an exception stops after it.
            ticket.gone = True
            try:
                self._settle()
            except BaseException:
                # Once more: a read that waits for the slot may not have the time to find it by itself.
                self._settle()
                raise

    def _settle(self):
        """Let the gate look who comes next.  A forked process leaves the gate alone."""
        if os.getpid() == self._process:
            self.admission.settle()

    @contextmanager
    def _session(self, endpoint, declaration, writer, deadline):
        if deadline.expired() or deadline.remaining(HARD_GRACE_S) < CONNECT_MINIMUM_S:
            raise Refusal("TIMEOUT", "DEADLINE")
        place, connection, session = Place(endpoint.label), None, None
        try:
            if not self.connections.take(place):
                self.counters.add("admission", "connection_limit")
                raise Refusal("REJECTED:CONNECTION_LIMIT")
            # An answer that the driver cannot decode is a defect here as well.
            with refusals_only(WRITE_REFUSALS if writer else READ_REFUSALS):
                # libpq counts connect_timeout in whole seconds, so a connect can outlast the deadline.
                timeout = min(CONNECT_TIMEOUT_S, max(1, math.ceil(deadline.remaining())))
                try:
                    connection = self._connect(endpoint, declaration, timeout=timeout, writer=writer,
                                               user=self.user if writer else self.reader_user)
                except (psycopg2.Error, UnicodeError) as error:
                    # UnicodeError: the driver could not decode why the server refused the connection.
                    raise Refusal("TIMEOUT" if deadline.expired() else "AUTHORITY_UNKNOWN", "CONNECTION") from error
                if deadline.expired():
                    raise Refusal("TIMEOUT", "CONNECTION")
                session = self.session_class(self, connection, endpoint, declaration, writer, deadline)
            yield session
        finally:
            # What an exception stops in one of these blocks is done by the next one.
            try:
                if session is not None:
                    session.dispose()
            finally:
                try:
                    # A forked process inherits the session of this one and must leave it alone.
                    if connection is not None and os.getpid() == self._process:
                        connection.close()
                finally:
                    place.gone = True

    def capture_once(self, request, operation, payload="txa4-receipt", *, deadline, **options):
        """One write from its arrival to its result.  A refusal before the session exists is a result
        as well, with the request identifier in its envelope."""
        try:
            with self.open(writer=True, deadline=deadline) as session:
                return session.capture(request, operation, payload, **options)
        except Refusal as refusal:
            return _capture(self.refused_write(request, refusal, deadline))

    def read_once(self, label, request, token, *, deadline, **options):
        """One read from its arrival to its result; see capture_once."""
        try:
            with self.open(label, deadline=deadline) as session:
                return session.protected_read(request, token, **options)
        except Refusal as refusal:
            return _receipt(self.refused_read(request, refusal, deadline))

    def refused_read(self, request, refusal, deadline):
        """The Completed read of a request that no cycle decided."""
        return self.read_result(request, refusal.outcome, refusal.reason, in_time=_in_time(deadline))

    def refused_write(self, request, refusal, deadline):
        """The Completed write of a request that no cycle decided."""
        return self.write_result(request, refusal.outcome, refusal.reason, in_time=_in_time(deadline))

    def read_result(self, request, outcome, reason=None, *, in_time, decision=None, held=None, binding=None):
        """The Completed read with its envelope."""
        # Only a cycle decides these two.
        named = outcome in {"SATISFIED", "DIVERGED"}
        seen = decision.observation if named else None
        return self._completed("read", outcome, held, decision, Envelope.of(
            request, outcome, profile=self.profile, reason=reason, in_time=in_time,
            core=decision.outcome if decision else None, binding=binding,
            authority=decision.revision if named else None,
            validity=Validity(seen.endpoint, seen.incarnation, seen.completed, seen.started) if named else None,
            incarnation=decision.incarnation if decision else None))

    def write_result(self, request, outcome, reason=None, *, in_time, decision=None):
        """The Completed write with its state and envelope."""
        return self._completed("write", outcome, None, decision, Envelope.of(
            request, outcome, profile=self.profile, reason=reason, in_time=in_time,
            core=decision.outcome if decision else None, state=decision.state if decision else NOT_STARTED,
            binding="issuing-lineage" if decision and decision.lineage else None,
            warnings=decision.warnings if decision else (), incarnation=decision.incarnation if decision else None))

    def _completed(self, side, outcome, held, decision, envelope):
        # In a forked process another thread may have held the lock of the counters.
        if os.getpid() == self._process:
            self.counters.add("outcome", side, envelope.code, envelope.reason)
            if envelope.state is not None:
                self.counters.add("state", envelope.state)
        return Completed(outcome, envelope.reason, envelope, held, decision)
