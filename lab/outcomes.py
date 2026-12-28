"""Results of the client contract: the closed outcome set, the write states and the envelope.

This module knows no server, driver, address or workload.  A code is one word; a reason may
follow it after a colon.  Callers decide by the code.  A reason only explains it and may be new
to a caller."""

import re
from contextlib import contextmanager
from dataclasses import dataclass, field

READ_OUTCOMES = frozenset({
    "SATISFIED", "BEHIND", "DIVERGED", "NOT_COVERED", "HISTORY_UNKNOWN", "AUTHORITY_UNKNOWN", "TOPOLOGY_CHANGED",
    "INVALID_TOKEN", "CLUSTER_MISMATCH", "UNSUPPORTED", "TIMEOUT", "CANCELLED", "REJECTED"})
WRITE_OUTCOMES = frozenset({"EXACT", "COMMITTED_NO_TOKEN", "COMMIT_UNKNOWN", "WRITE_FAILED"})

NOT_STARTED, NOT_COMMITTED, UNKNOWN, COMMITTED = "NOT_STARTED", "NOT_COMMITTED", "UNKNOWN", "COMMITTED"
WRITE_STATES = frozenset({NOT_STARTED, NOT_COMMITTED, UNKNOWN, COMMITTED})

PROVENANCE = "trusted-origin"
SQLSTATE = re.compile(r"[0-9A-Z]{5}")
# An outcome and a reason are one word each: they label a counter, and no text of a server fits in one.
WORD = re.compile(r"[A-Za-z0-9_:]{1,64}")


def split(outcome):
    """The code and the reason of an outcome such as UNSUPPORTED:RESULT_LIMIT."""
    code, _, reason = outcome.partition(":")
    return code, reason or None


class Refusal(Exception):
    """The request ends here with this outcome.  No server error text is kept."""

    def __init__(self, outcome, reason=None):
        super().__init__(outcome if reason is None else f"{outcome} ({reason})")
        self.outcome = outcome
        self.reason = reason or split(outcome)[1]


def is_word(value):
    return isinstance(value, str) and WORD.fullmatch(value) is not None


def permitted(failure, codes):
    """Whether this is a refusal with one of these codes.  Its outcome and its reason are a word each."""
    return (isinstance(failure, Refusal) and is_word(failure.outcome) and
            (failure.reason is None or is_word(failure.reason)) and split(failure.outcome)[0] in codes)


@contextmanager
def refusals_only(codes):
    """A part around the cycle runs here: a workload, a topology provider or an adapter.  All it can do is
    refuse, with one of these codes.  Anything else that it raises is its defect, and no answer."""
    try:
        yield
    except Exception as failure:
        if permitted(failure, codes):
            raise
        raise Refusal("HISTORY_UNKNOWN", "INTERNAL_ERROR") from failure


def error_reason(sqlstate):
    """The reason of a result whose statement ended with this SQLSTATE, or with none because its
    connection was lost.  Only a value that is an SQLSTATE is passed on."""
    if sqlstate is None:
        return "CONNECTION_LOST"
    return sqlstate if isinstance(sqlstate, str) and SQLSTATE.fullmatch(sqlstate) else "SQLSTATE_UNKNOWN"


def failed_statement(sqlstate, otherwise):
    """The outcome of a statement that ended with this SQLSTATE, or with none because its connection
    was lost.  A cancel and a lost backend have their own codes; `otherwise` is the one of any other
    error."""
    if sqlstate == "57014":
        return "CANCELLED"
    if sqlstate is None or str(sqlstate).startswith("08") or sqlstate in ("57P01", "57P02", "40001"):
        return "TOPOLOGY_CHANGED"
    return otherwise


@dataclass(frozen=True)
class ActiveProfile:
    """What a result was decided with: physical profile, transport adapter, topology provider."""
    physical: str
    adapter: str
    provider: str


PROFILE = ActiveProfile("txa-physical/1", "direct", "operator-declaration")
# The operations that each combination is qualified for.  A combination that serves reads need not
# serve writes: a write needs other evidence of where its statements ran.
QUALIFIED = {PROFILE: frozenset({"read", "write"})}


def active_profile(operation, physical, adapter, provider):
    """The profile when exactly this combination is qualified for the operation; there is no fallback
    to another one."""
    profile = ActiveProfile(physical, adapter, provider)
    if operation not in QUALIFIED.get(profile, ()):
        raise Refusal("UNSUPPORTED:PROFILE")
    return profile


@dataclass
class WriteProgress:
    """What a write cycle has sent and what the server has acknowledged.

    `escaped` says that the write statement ran on a backend that had no transaction open: it may
    have committed on its own, and nothing that follows can tell.  `disowned` says that the backend
    which acknowledged COMMIT does not know the armed transaction, so that its acknowledgement says
    nothing about it."""
    begun: bool = False
    commit_sent: bool = False
    rolled_back: bool = False
    committed: bool = False
    escaped: bool = False
    disowned: bool = False

    @property
    def state(self):
        if self.escaped or self.disowned:
            return UNKNOWN
        if self.committed:
            return COMMITTED
        if self.commit_sent and not self.rolled_back:
            return UNKNOWN
        return NOT_COMMITTED if self.begun else NOT_STARTED


def failed_write(state, refusal):
    """The outcome of a write that has no dependency.  Its state decides before its refusal does."""
    if state == COMMITTED:
        return "COMMITTED_NO_TOKEN"
    if state == UNKNOWN:
        return "COMMIT_UNKNOWN"
    return refusal or "WRITE_FAILED"


@dataclass(frozen=True)
class Validity:
    """The observation that a SATISFIED or a DIVERGED rests on: the target, its backend, and both
    replay positions at the last check."""
    target: str
    incarnation: object
    completed: object
    started: object


@dataclass(frozen=True)
class Envelope:
    """What every result says about itself.

    `profile` is the active profile of the client, qualified or not.  `core` is the outcome of the
    protected cycle before the workload looked at its rows.  `authority` and `validity` name the
    generation and the observation that a SATISFIED or a DIVERGED rests on; no other outcome has them.
    `binding` says how the caller's token was bound to its issuing lineage, and `incarnation` names
    the backend that served the request, if a cycle ran."""
    request: object
    code: str
    reason: object
    profile: ActiveProfile
    provenance: str
    in_time: bool
    core: object
    binding: object = None
    authority: object = None
    validity: object = field(default=None, repr=False)
    state: object = None
    warnings: tuple = ()
    incarnation: object = field(default=None, repr=False)

    @classmethod
    def of(cls, request, outcome, *, profile, in_time, core, reason=None, binding=None, authority=None,
           validity=None, state=None, warnings=(), incarnation=None):
        code, inline = split(outcome)
        reason = reason or inline
        if code not in READ_OUTCOMES and code not in WRITE_OUTCOMES:
            raise ValueError("a result has a code of the contract")
        if state is not None and state not in WRITE_STATES:
            raise ValueError("a write has one of the four states")
        if (code == "COMMITTED_NO_TOKEN") and reason is None:
            raise ValueError("a committed write without a token says why")
        decided = code in {"SATISFIED", "DIVERGED"}
        if decided and state is not None:
            raise ValueError("a write is never SATISFIED or DIVERGED")
        if decided != (validity is not None) or decided != (authority is not None):
            raise ValueError("SATISFIED and DIVERGED, and only they, name their generation and observation")
        return cls(request, code, reason, profile, PROVENANCE, in_time, core, binding, authority, validity,
                   state, tuple(warnings), incarnation)
