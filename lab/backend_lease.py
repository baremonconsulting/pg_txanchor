"""The backend lease: one verified backend, for one cycle at a time.

A VerifiedBackend belongs to one transport session.  Its node was authenticated against the
identity that the provider declares for the target, before the first statement.  The session then
sets its state, negotiates, and reads who the backend is.  A lease on it serves one cycle.  A second
request while one runs is refused at once, whichever caller it comes from.  A new lease inherits
no proof of an earlier one except a kept negotiation result, which is valid for exactly this
incarnation, session user and current user.

The lease maps what the cycle asks to the statements of the contract.  How a statement travels,
and where it runs, is the transport's business."""

from contextlib import contextmanager
from datetime import timedelta
from threading import Lock

import contract_sql
import negotiation
from lineage import PG_EPOCH, HistoryError, Observation, Point, parse_history, parse_lsn
from outcomes import Refusal, refusals_only
from protected_cycle import READ_REFUSALS, WRITE_REFUSALS, Designation, RoleAnswer, StatementFailed


def _point(end, tli):
    return Point(parse_lsn(end) if end else 0, tli or 0)


def _identity(row):
    return (int(row[0]), *row[1:5])


class VerifiedBackend:
    def __init__(self, transport, provider, endpoint, declaration, *, writer, required=frozenset()):
        self.transport, self._provider = transport, provider
        self.endpoint, self._database, self.writer = endpoint, declaration.database, writer
        # The capability words that the requests of this client require.  The laboratory workloads
        # require none: every server of the contract delivers by take.
        self._required = required
        self.incarnation = self.identity = None
        self._lock = Lock()
        self.node_evidence = transport.node_evidence()
        self._ask(contract_sql.SESSION_SQL)
        self._kept = self._negotiate()
        self._identify(declaration)

    def _ask(self, sql):
        """Send a statement that comes before the cycle.  A cancel and a lost backend have codes of
        their own.  Any other error says that the server does not offer what this client needs."""
        try:
            return self.transport.send(sql)
        except StatementFailed as failure:
            raise Refusal(negotiation.error_outcome(failure.sqlstate), failure.reason) from failure

    def _negotiate(self):
        """Negotiate the contract on this backend: the result, or a refusal.

        A writer that is answered PROTOCOL_UNPROVED sends one more top-level statement and asks once
        more."""
        repeated = False
        while True:
            result = negotiation.parse(self._ask(contract_sql.NEGOTIATE_SQL))
            decision = negotiation.decide(result, write=self.writer, required=self._required, repeated=repeated)
            if decision == negotiation.PROCEED:
                break
            if decision != negotiation.REPEAT:
                raise Refusal(decision)
            self._ask(contract_sql.REPEAT_SQL)
            repeated = True
        # The cycle compares the incarnation of the result with the one of its lease.  The roles that
        # were kept belong to the earlier result.
        self._users, self._roles = (result.session_user, result.current_user), {}
        return result

    def _identify(self, declaration):
        """Tie the identity that validate reports to the incarnation of the negotiation."""
        document, *row = self._ask(contract_sql.IDENTITY_SQL)
        identity = system, database, pid, started, recovery = _identity(row)
        if (system, database) != (declaration.authority.system, declaration.authority.database):
            raise Refusal("CLUSTER_MISMATCH", "BACKEND")
        incarnation = self._kept.incarnation
        if (pid != self.transport.pid or started is None or recovery == self.writer or
                negotiation.incarnation_of(document) != incarnation or
                (incarnation.system, incarnation.database, incarnation.pid, incarnation.started_us) !=
                (system, database, pid, (started - PG_EPOCH) // timedelta(microseconds=1))):
            raise Refusal("TOPOLOGY_CHANGED", "INCARNATION")
        self.incarnation, self.identity = incarnation, identity

    @property
    def provider(self):
        return self._provider.provider

    @property
    def kept(self):
        """The negotiation result that the next cycle starts with, or None when it has to negotiate."""
        return self._kept

    def designated(self):
        """What the provider says now, for the database of this session."""
        declaration = self._provider.load()
        endpoint = declaration.endpoint(self.endpoint.label, writer=self.writer)
        if (declaration.database != self._database or
                (declaration.authority.system, declaration.authority.database) != self.identity[:2]):
            self.transport.discard("DESIGNATION")
            raise Refusal("TOPOLOGY_CHANGED", "DESIGNATION")
        return Designation(declaration.writer, declaration.authority, declaration.lineage, declaration.revision,
                           endpoint)

    def revision(self):
        return self._provider.load().revision

    def negotiated(self):
        """The result that the cycle which starts here rests on.

        A ready result serves later cycles as well.  Any other result serves one cycle."""
        result, self._kept = self._kept, None
        if result is None:
            self.transport.idle()
            result = self._negotiate()
        if result.kept:
            self._kept = result
        return result

    def forget_negotiation(self):
        self._kept = None

    def role(self, statement, kept):
        answer = self._roles.get(statement) if kept else None
        if answer is None:
            document, *users, forbidden, needed = self.transport.one(statement)
            answer = RoleAnswer(negotiation.incarnation_of(document), forbidden, needed)
            if answer.incarnation == self.incarnation and tuple(users) != self._users:
                # The negotiation result belongs to the users that asked for it.
                self.transport.discard("SESSION_USER")
                raise Refusal("TOPOLOGY_CHANGED", "SESSION_USER")
            if kept:
                self._roles[statement] = answer
        return answer

    @contextmanager
    def lease(self, deadline, prepare=lambda: None):
        """The lease of one request.  The session must wait for a statement with no transaction open.

        `prepare()` looks at the request itself.  It runs once the backend is reserved, so that a second
        request is refused as one whatever it asks for, and before the backend is looked at."""
        if not self._lock.acquire(blocking=False):
            raise Refusal("UNSUPPORTED", "LEASE_BUSY")
        try:
            with refusals_only(WRITE_REFUSALS if self.writer else READ_REFUSALS):
                prepare()
                self.transport.start(deadline)
                self.transport.idle(starting=True)
                lease = BackendLease(self)
            yield lease
        finally:
            self._lock.release()


class BackendLease:
    """The Lease of protected_cycle.py on a verified backend."""

    def __init__(self, backend):
        self._backend, self._transport = backend, backend.transport
        self.target, self.incarnation = backend.endpoint.label, backend.incarnation
        self.adapter, self.provider = backend.transport.adapter, backend.provider
        # The certificate of the endpoint proved the node when the session was opened.
        self.node, self.node_evidence = backend.endpoint, backend.node_evidence
        self.write_evidence = backend.transport.write_evidence
        self.carries_report = backend.transport.carries_report
        # Why the lease ended before its cycle did, for the counters.
        self.cause = None

    def designated(self):
        return self._backend.designated()

    def revision(self):
        return self._backend.revision()

    def check(self):
        self._transport.check()

    def negotiated(self):
        return self._backend.negotiated()

    def forget_negotiation(self):
        self._backend.forget_negotiation()

    def role(self, operation, *, kept=False):
        return self._backend.role(operation.role, kept)

    def observe(self, token):
        document, *row = self._transport.one(contract_sql.OBSERVE_SQL, token)
        identity = system, database, pid, _, recovery = _identity(row)
        if identity != self._backend.identity:
            cause = "RECOVERY" if identity[:4] == self._backend.identity[:4] else "INCARNATION"
            self.invalidate(cause)
            raise Refusal("TOPOLOGY_CHANGED", cause)
        outcome, completed, completed_tli, started, started_tli, timeline, raw = row[5:]
        history = None
        if timeline is not None and raw is not None:
            try:
                history = parse_history(timeline, raw.encode("ascii"))
            except (HistoryError, UnicodeError) as error:
                raise Refusal("HISTORY_UNKNOWN", "HISTORY_MALFORMED") from error
        return Observation(self.target, system, database, history, _point(completed, completed_tli),
                           _point(started, started_tli), None, recovery, pid,
                           incarnation=negotiation.incarnation_of(document)), outcome

    def wait(self, position, wait_ms):
        return self._transport.wait(position, wait_ms)

    def read(self, operation, accept):
        return self._transport.read(
            operation.statement, operation.parameters, operation.isolation,
            lambda document, columns: accept(negotiation.incarnation_of(document), columns))

    def ready(self):
        self._transport.idle()

    def begin(self):
        self._transport.begin(contract_sql.BEGIN_SQL)

    def arm(self, request, report):
        return self._transport.send(contract_sql.REPORT_ARM_SQL if report else contract_sql.ARM_SQL, request)[0]

    def write(self, operation):
        return self._transport.send(operation.statement, *operation.parameters)

    def transaction_id(self):
        return self._transport.send(contract_sql.TRANSACTION_ID_SQL)[0]

    def transaction_open(self):
        return self._transport.transaction_open()

    def commit(self):
        return self._transport.commit()

    def take(self, request):
        return self._transport.send(contract_sql.TAKE_SQL, request)[0]

    def reported(self):
        return self._transport.reported()

    def invalidate(self, cause):
        if cause == "GENERATION":
            # The connection is idle and was checked just before.  Every lease verifies it once more,
            # under the declaration that is then in force.
            self.cause = cause
        else:
            self._transport.discard(cause)
