"""The protected cycle: one write sequence and one read sequence for every caller.

This module decides, and it does nothing else.  It reaches a backend only through a lease, and
what a caller writes or reads only through an operation that the caller registered.  It does not
know a driver, a connection, an address, a certificate, the text of a statement, or whether a
statement runs in a transaction of its own: those belong to the transport adapter behind the
lease.  It does not know a time budget, a queue or a record for diagnostics either: a caller puts
those around the cycle.  The physical profile (the token, coverage by completed replay and the
check through the latest started record) is the one of lineage.py.

Every answer that enters a decision names the backend incarnation that gave it, and the cycle
compares each of them with its lease.  A value that this module does not know is a refusal."""

from dataclasses import dataclass
from typing import Protocol

import token_report
from lineage import (
    COVERED, Observation, TokenError, ancestry_digest, coverage, eligibility, parse_exact_token, release,
)
from negotiation import PROCEED, decide, ends_kept_result
from outcomes import (
    READ_OUTCOMES, Refusal, WriteProgress, active_profile, error_reason, failed_statement, failed_write, permitted,
    split,
)

# The refusals of validate, arm and take that the server can give; any other answer is unknown.
VALIDATE_REFUSALS = frozenset({
    "BEHIND", "HISTORY_UNKNOWN", "INVALID_TOKEN", "CLUSTER_MISMATCH", "TOPOLOGY_CHANGED", "UNSUPPORTED"})
ARM_REASONS = frozenset({
    "TOKEN_DELIVERY", "SERVER_VERSION_UNQUALIFIED", "LATE_LOAD", "EXPLICIT_TOP_LEVEL_TRANSACTION_REQUIRED",
    "CONTROLLED_CALL_REQUIRED", "WRITER_REQUIRED", "ALREADY_ARMED", "PROTOCOL_UNPROVED", "ARM_MUST_PRECEDE_EFFECTS",
    "HISTORY_UNKNOWN"})
# These reasons are about the armed transaction itself: it has committed, and it has no token.
COMMITTED_REASONS = frozenset({
    "NO_SUPPORTED_WRITE", "UNSUPPORTED_EFFECT", "SUBXACT_ABORT", "DURABILITY_UNPROVED", "COMMIT_LINKAGE_UNPROVED",
    "HISTORY_UNKNOWN"})
# And these come from a backend that holds no result of a committed transaction of this request.  One
# that was prepared is not committed, and no COMMIT of this cycle can have prepared it.
FOREIGN_REASONS = frozenset({"NO_TOKEN", "REQUEST_MISMATCH", "CONTROLLED_CALL_REQUIRED", "ABORTED", "TWO_PHASE"})
WAIT_REFUSALS = {"timeout": "TIMEOUT", "not in recovery": "TOPOLOGY_CHANGED"}
# What COMMIT warns when the backend had no transaction open.
NO_TRANSACTION = "25P01"
# What an adapter can name as proof that the backend runs on the node of its target: that the target
# was authenticated as the one that the provider declares.
NODE_EVIDENCE = frozenset({"authenticated-target"})
# What an adapter can name as proof that arm, write, COMMIT and delivery ran on the leased backend.
# With an authenticated session the proof is that session, on which the incarnation was read and
# which ends in one backend process, together with the token's request and transaction ID.
WRITE_EVIDENCE = frozenset({"authenticated-session"})
# The codes that a part around the cycle can give: a lease, a workload, a topology provider.  The others
# are for the cycle to find.  A write learns nothing about a dependency.
READ_REFUSALS = READ_OUTCOMES - {"SATISFIED", "DIVERGED"}
WRITE_REFUSALS = READ_REFUSALS - {"BEHIND", "NOT_COVERED"} | {"WRITE_FAILED"}
# In place of a lineage: a token that nobody bound to its issuing lineage.  Two branches can agree in
# everything that such a token carries, so whoever reads one has to check the content of what comes
# back.  Only the laboratory's conformance suites do that.
UNBOUND = object()


class StatementFailed(Exception):
    """A statement ended with an error, or its connection was lost (no SQLSTATE).
    The adapter has already discarded the backend."""

    def __init__(self, sqlstate):
        super().__init__(sqlstate)
        self.sqlstate = sqlstate

    @property
    def reason(self):
        return error_reason(self.sqlstate)


class Found(Refusal):
    """A refusal that follows from what this module compared itself."""


@dataclass(frozen=True)
class Designation:
    """What the topology provider says at one moment: the writer, the expected identity, history and
    readers, the lineage incarnation of each timeline, the node of the leased target, and the
    generation that all of it belongs to.

    `node` is opaque.  It differs whenever the target can have moved to another node, and the cycle
    does nothing but compare it.  How a target is reached is not part of the designation."""
    writer: str
    authority: object
    lineage: object
    revision: object
    node: object


@dataclass(frozen=True)
class RoleAnswer:
    """What the backend says about the role of the lease: whether it holds a privilege that the
    operation forbids, and whether it holds every privilege that the operation needs."""
    incarnation: object
    forbidden: object
    needed: object


@dataclass(frozen=True)
class Acknowledgement:
    """The server's answer to COMMIT: its command tag and the SQLSTATE of each warning, None for one
    that the adapter could not read."""
    tag: object
    warnings: tuple = ()


class Lease(Protocol):
    """One verified backend for one cycle, and what the cycle asks of it.

    The lease supplies evidence and carries statements.  Whether an answer comes from the leased
    backend, whether its node is still the declared one, whether a cycle may rest on the negotiation,
    whether the generation is still the same and whether an adapter may serve an operation is decided
    in this module, never by an adapter.  At its start no transaction is open on the backend.

    Every method raises Refusal, with a code of READ_REFUSALS or for a write of WRITE_REFUSALS, when the
    lease does not hold any more, and StatementFailed when a statement ended with an error.  Two methods
    differ: `reported` and `invalidate`."""

    target: str
    incarnation: object
    # The identifiers of the transport adapter and of the topology provider.
    adapter: str
    provider: str
    # The node that the backend was proved to run on, as the provider named it at that moment, and the
    # proof, a member of NODE_EVIDENCE.  Without them the backend serves no cycle.
    node: object
    node_evidence: object
    # A member of WRITE_EVIDENCE, or None from an adapter that has no such proof.
    write_evidence: object
    # Whether the adapter carries the value that this backend reports with COMMIT.
    carries_report: bool

    def designated(self):
        """The provider's Designation of this moment.  It still designates the target for this role."""

    def revision(self):
        """The generation that is in force at the provider now."""

    def check(self):
        """Refuse unless the backend is still the leased one, as far as the transport can tell."""

    def negotiated(self):
        """The Negotiation that this backend gave to the present users, outside a transaction and before
        its first one.  The cycle judges it."""

    def forget_negotiation(self):
        """The next cycle has to negotiate again."""

    def role(self, operation, *, kept=False):
        """The RoleAnswer for an operation; with `kept`, one that this backend gave before will do."""

    def observe(self, token):
        """One validation of the token: the Observation and the server's own outcome."""

    def wait(self, position, wait_ms):
        """Wait until the backend has replayed `position`: the server's status, which is no evidence."""

    def read(self, operation, accept):
        """Run the registered read once, read-only, on a snapshot that is taken after this call.
        Returns what accept(incarnation, columns) made of its one result row."""

    def ready(self):
        """Refuse unless the backend waits for a statement and has no transaction open."""

    def begin(self):
        """Open the explicit transaction of the write."""

    def arm(self, request, report):
        """Arm the open transaction and return the server's answer."""

    def write(self, operation):
        """Run the registered write in the armed transaction and return its row."""

    def transaction_id(self):
        """The transaction's own ID as the server writes it, or None when it has none."""

    def transaction_open(self):
        """Whether the backend that answered last says that it has a transaction open."""

    def commit(self):
        """Commit and return the Acknowledgement."""

    def take(self, request):
        """The delivery statement, which must be the first one after COMMIT."""

    def reported(self):
        """The value that arrived with the answer to COMMIT, for a transaction armed that way, or None when
        none did.

        A lease that does not hold any more still gives it, because only this value can show that another
        backend acknowledged COMMIT.  A Refusal says that it cannot be read any more."""

    def invalidate(self, cause):
        """The backend serves no further statement of this client.  This never raises."""


@dataclass(frozen=True)
class ReadDecision:
    """The outcome of a read cycle.  `held` is set only with SATISFIED.

    `revision` is the generation that the cycle was bound to, `observation` its last one and
    `incarnation` its leased backend, whatever the outcome."""
    outcome: str
    reason: object = None
    held: object = None
    revision: object = None
    observation: Observation | None = None
    incarnation: object = None


@dataclass(frozen=True)
class WriteDecision:
    """The outcome of a write cycle, its write state, the token of a dependency if there is one, and
    the leased backend."""
    outcome: str
    state: str
    reason: object = None
    token: str | None = None
    lineage: str | None = None
    warnings: tuple = ()
    incarnation: object = None


def _silent(name, **details):
    """No observation point."""


def _confirm(lease, incarnation):
    """The answer came from the leased backend, or the lease ends."""
    if incarnation is None or incarnation != lease.incarnation:
        lease.invalidate("INCARNATION")
        raise Refusal("TOPOLOGY_CHANGED", "INCARNATION")


def _unchanged(lease, designation):
    """The generation is still the one of this cycle, and the backend is still the leased one.

    The backend is checked last, so that nothing lies between its check and the next statement."""
    if lease.revision() != designation.revision:
        lease.invalidate("GENERATION")
        raise Refusal("TOPOLOGY_CHANGED", "GENERATION")
    lease.check()


def _designated(lease):
    """The designation that the cycle is bound to, for a backend that is proved to run on the node that
    the target has under it."""
    designation = lease.designated()
    if lease.node is None or lease.node_evidence not in NODE_EVIDENCE:
        raise Refusal("AUTHORITY_UNKNOWN", "NODE_EVIDENCE")
    if designation.node != lease.node:
        lease.invalidate("DESIGNATION")
        raise Refusal("TOPOLOGY_CHANGED", "DESIGNATION")
    return designation


def _negotiated(lease, operation):
    """The negotiation result of the leased backend, for an operation that this adapter may serve and
    that the backend is ready for."""
    negotiation = lease.negotiated()
    active_profile(operation, negotiation.contract, lease.adapter, lease.provider)
    decision = decide(negotiation, write=operation == "write", repeated=True)
    if decision != PROCEED:
        raise Refusal(decision)
    _confirm(lease, negotiation.incarnation)
    return negotiation


def _ended(lease, failure, known, phase):
    """The code and the reason of what ended the cycle.

    A lease and a workload end it with a Refusal of a code in `known`, and its reason is a word.
    Anything else is a defect of theirs and not an answer of the server.  It has no code, and the cycle
    then ends like any other: with a refusal or with the true write state."""
    if isinstance(failure, Found) or permitted(failure, known):
        return failure.outcome, failure.reason
    lease.invalidate("ERROR")
    phase("internal_error", error=type(failure).__name__)
    return None, "INTERNAL_ERROR"


def _require_role(lease, operation, reason, *, kept=False):
    answer = lease.role(operation, kept=kept)
    _confirm(lease, answer.incarnation)
    if answer.forbidden is not False:
        raise Refusal("UNSUPPORTED:" + reason)
    if answer.needed is not True:
        raise Refusal("UNSUPPORTED:PRIVILEGE_MISSING")


def read_cycle(lease, operation, anchor, *, lineage, wait_ms=None, phase=_silent):
    """Prove that the leased backend covers the token, read, and check once more before the rows go out.

    `lineage` is the lineage incarnation that the dependency was issued with, or UNBOUND."""
    designation = last = None

    def observe(stage):
        nonlocal last
        phase("before_history", stage=stage)
        observation, local = lease.observe(anchor.token)
        _confirm(lease, observation.incarnation)
        if ends_kept_result(local):
            lease.forget_negotiation()
        last = observation
        phase("replay", stage=stage, observation=observation, local_outcome=local)
        return observation, local

    def require_covered(verdict, local, *, wanted=COVERED):
        """Both this module and the server have to find the token covered.  A divergence follows from
        the declared history alone; the server has no answer for it."""
        if verdict != wanted:
            if verdict == "DIVERGED":
                _unchanged(lease, designation)
            raise Found(verdict)
        if local != COVERED:
            if isinstance(local, str) and local in VALIDATE_REFUSALS:
                raise Refusal(local, "VALIDATE")
            raise Refusal("HISTORY_UNKNOWN", "UNKNOWN_ANSWER")

    def decision(outcome, reason=None, held=None):
        return ReadDecision(outcome, reason, held, designation.revision if designation else None, last,
                            lease.incarnation)

    try:
        if lineage is not UNBOUND and (not isinstance(lineage, str) or not lineage):
            raise Refusal("INVALID_TOKEN", "BINDING")
        designation = _designated(lease)
        authority = designation.authority
        if lineage is not UNBOUND:
            # A dependency of another deployment or database is refused as such, before its lineage is
            # compared.  Neither check uses a position of the token.
            if (anchor.system, anchor.database) != (authority.system, authority.database):
                raise Refusal("CLUSTER_MISMATCH", "TOKEN")
            # The designation that this cycle holds has to supply the same incarnation for the token's
            # timeline.  Two branches can agree in everything that the token carries, so this is decided
            # before any position of the token is used, and it never yields DIVERGED.
            matched = designation.lineage.get(anchor.timeline) == lineage
            phase("issuing_lineage", timeline=anchor.timeline, matched=matched)
            if not matched:
                raise Refusal("AUTHORITY_UNKNOWN", "LINEAGE")
        _negotiated(lease, "read")
        _require_role(lease, operation, "READER_ROLE")

        before, local = observe("initial")
        verdict = coverage(authority, before, anchor)
        phase("preliminary", verdict=verdict, observation=before)
        if verdict == "BEHIND" and wait_ms is not None:
            # The origin may be on a future branch of the designated lineage.  A known conflicting
            # origin cannot become eligible by waiting.
            future_origin = local == "HISTORY_UNKNOWN" and before.history.branch(anchor.timeline) is None
            if local != "BEHIND" and not future_origin:
                raise Refusal("HISTORY_UNKNOWN", "VALIDATE")
            compatible = eligibility(authority, before, before.started)
            if compatible != COVERED:
                raise Refusal(compatible)
            _unchanged(lease, designation)
            status = lease.wait(anchor.end, wait_ms)
            phase("wait_finished", status=status)
            if status != "success":
                raise Refusal(WAIT_REFUSALS.get(status, "HISTORY_UNKNOWN"), "WAIT")
            _unchanged(lease, designation)
            before, local = observe("after_wait")
            verdict = coverage(authority, before, anchor)
        require_covered(verdict, local)

        phase("pre_snapshot", observation=before)
        _unchanged(lease, designation)

        def accept(incarnation, columns):
            _confirm(lease, incarnation)
            return operation.accept(columns)

        held = lease.read(operation, accept)
        phase("before_release")
        after, local = observe("release")
        _unchanged(lease, designation)
        require_covered(release(authority, before, after, anchor, pre_snapshot=verdict), local, wanted="SATISFIED")
        return decision("SATISFIED", held=held)
    except StatementFailed as failure:
        phase("read_error", sqlstate=failure.sqlstate)
        return decision(failed_statement(failure.sqlstate, "HISTORY_UNKNOWN"), failure.reason)
    except Exception as failure:
        outcome, reason = _ended(lease, failure, READ_REFUSALS, phase)
        return decision(outcome or "HISTORY_UNKNOWN", reason)
    except BaseException:
        lease.invalidate("ERROR")
        raise


def _inside_transaction(lease):
    if not lease.transaction_open():
        lease.invalidate("TRANSACTION_STATE")
        raise Refusal("TOPOLOGY_CHANGED", "OUTSIDE_TRANSACTION")


def _arm(lease, request, report):
    """Arm the open transaction.  Returns the sequence number of an arm with report delivery."""
    answer = lease.arm(request, report)
    _inside_transaction(lease)
    sequence = token_report.armed_sequence(answer) if report else None
    if sequence is not None or not report and answer == "ARMED":
        return sequence
    if ends_kept_result(answer):
        lease.forget_negotiation()
    code, reason = split(answer) if isinstance(answer, str) else (None, None)
    if code == "UNSUPPORTED" and reason in ARM_REASONS:
        raise Refusal(answer)
    raise Refusal("UNSUPPORTED:UNKNOWN_ANSWER")


def _commit(lease, progress):
    """Send COMMIT and read its acknowledgement.  Returns the warnings of a committed transaction."""
    progress.commit_sent = True
    answer = lease.commit()
    if answer.tag == "ROLLBACK":
        # The server acknowledges COMMIT with a rollback when the transaction was already aborted.
        progress.rolled_back = True
        raise Found("WRITE_FAILED", "ROLLED_BACK")
    reason = ("UNKNOWN_ANSWER" if answer.tag != "COMMIT" else
              "NO_TRANSACTION" if NO_TRANSACTION in answer.warnings else
              "WARNING_UNREADABLE" if None in answer.warnings else None)
    if reason is not None:
        # A backend that had no transaction open acknowledges COMMIT as well.
        lease.invalidate("TRANSACTION_STATE")
        raise Found("COMMIT_UNKNOWN", reason)
    progress.committed = True
    return answer.warnings


def _disown(lease, progress, reason):
    """The backend that acknowledged COMMIT does not know the armed transaction.

    It then is another backend than the armed one.  It acknowledges COMMIT without a warning when it
    has a transaction of its own or keeps its warnings to itself."""
    progress.disowned = True
    lease.invalidate("TRANSACTION_STATE")
    raise Found("COMMIT_UNKNOWN", reason)


def _deliver(lease, progress, authority, request, xid, sequence, phase):
    """The anchor of the armed transaction, by take or by the report that came with COMMIT.

    Every other answer is a refusal.  Its reason tells whether the transaction itself has committed.
    Only this answer can show that another backend acknowledged COMMIT.  So nothing but the end of the
    lease keeps the cycle from asking for a take, and a report that came with the acknowledgement is
    judged after that end as well.  The generation and the backend are compared afterwards."""
    report = sequence is not None
    if report:
        value = lease.reported()
        phase("reported", request=request, xid=xid, sequence=sequence, value=value)
        answer = token_report.reported_outcome(value, sequence, request)
        if answer is None:
            _disown(lease, progress, "NO_REPORT")
    else:
        lease.ready()
        phase("before_take", request=request, xid=xid)
        lease.check()
        answer = lease.take(request)
    if not isinstance(answer, str):
        _disown(lease, progress, "UNKNOWN_ANSWER")
    code, why = split(answer)
    if code == "UNAVAILABLE":
        phase("report_refused" if report else "take_refused", request=request, outcome=answer)
        if why in COMMITTED_REASONS:
            raise Found("COMMITTED_NO_TOKEN", why)
        _disown(lease, progress, why if why in FOREIGN_REASONS else "UNKNOWN_ANSWER")
    try:
        anchor = parse_exact_token(answer)
    except TokenError:
        _disown(lease, progress, "TOKEN_MISMATCH")
    if (anchor.request != request or xid is not None and anchor.xid != xid or
            (anchor.system, anchor.database) != (authority.system, authority.database)):
        _disown(lease, progress, "TOKEN_MISMATCH")
    if (anchor.timeline != authority.history.tli or
            anchor.ancestry != ancestry_digest(authority.history.forks)):
        raise Found("COMMITTED_NO_TOKEN", "TOKEN_MISMATCH")
    return anchor


def write_cycle(lease, operation, request, *, report=False, require_lineage=False, read_transaction_id=True,
                phase=_silent):
    """Run the registered write in an armed transaction, commit it and take its token.

    The write state follows from what was sent and acknowledged, never from a clock.  The decision
    names the lineage incarnation that the designation supplied for the writer's timeline; with
    `require_lineage` a write without one does not start.  `read_transaction_id=False` leaves out the
    one statement of the cycle that the contract does not require."""
    progress, warnings = WriteProgress(), ()
    refusal = reason = None
    try:
        designation = _designated(lease)
        if lease.target != designation.writer:
            raise Refusal("AUTHORITY_UNKNOWN", "DESIGNATION")
        # The token's timeline is the writer's.
        lineage = designation.lineage.get(designation.authority.history.tli)
        if require_lineage and lineage is None:
            raise Refusal("AUTHORITY_UNKNOWN", "LINEAGE")
        negotiation = _negotiated(lease, "write")
        if lease.write_evidence not in WRITE_EVIDENCE:
            raise Refusal("UNSUPPORTED:WRITE_EVIDENCE")
        if report:
            allowed = "report" in negotiation.privileges
            report = lease.carries_report and token_report.report_supported(negotiation.capabilities, allowed)
            phase("negotiated", capabilities=sorted(negotiation.capabilities), allowed=allowed, report=report)
        if operation.role is not None:
            _require_role(lease, operation, "WRITER_ROLE", kept=True)

        lease.ready()
        progress.begun = True
        lease.begin()
        _inside_transaction(lease)
        phase("before_arm", request=request)
        sequence = _arm(lease, request, report)
        phase("before_write", request=request)
        row = lease.write(operation)
        if not lease.transaction_open():
            # The write ran on its own and may have committed.
            progress.escaped = True
            lease.invalidate("TRANSACTION_STATE")
            raise Found("COMMIT_UNKNOWN", "OUTSIDE_TRANSACTION")
        operation.accept(row)
        xid = None
        if read_transaction_id:
            xid = lease.transaction_id()
            _inside_transaction(lease)
            if xid is None:
                raise Found("WRITE_FAILED", "NO_TRANSACTION_ID")
            xid = int(xid)
        phase("before_commit", request=request, xid=xid)
        _unchanged(lease, designation)
        try:
            warnings = _commit(lease, progress)
        finally:
            if progress.rolled_back:
                phase("commit_rolled_back", request=request)
        phase("committed", request=request, xid=xid)
        anchor = _deliver(lease, progress, designation.authority, request, xid, sequence, phase)
        _unchanged(lease, designation)
        phase("captured", request=request, token=anchor.token, xid=anchor.xid)
        return WriteDecision("EXACT", progress.state, token=anchor.token, lineage=lineage, warnings=warnings,
                             incarnation=lease.incarnation)
    except StatementFailed as failure:
        reason = failure.reason
        refusal = None if progress.begun else failed_statement(failure.sqlstate, "HISTORY_UNKNOWN")
    except Exception as failure:
        refusal, reason = _ended(lease, failure, WRITE_REFUSALS, phase)
        if refusal is None and not progress.begun:
            refusal = "HISTORY_UNKNOWN"
    except BaseException:
        lease.invalidate("ERROR")
        raise
    if progress.begun:
        lease.invalidate("ERROR")
    outcome = failed_write(progress.state, refusal)
    return WriteDecision(outcome, progress.state, reason or (refusal if refusal != outcome else None),
                         warnings=warnings, incarnation=lease.incarnation)
