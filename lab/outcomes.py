"""Results of the client contract: the closed outcome set, the write states and the envelope.

This module knows no server, driver, address or workload.  A code is one word; a reason may
follow it after a colon.  Callers decide by the code.  A reason only explains it and may be new
to a caller."""

import re
from dataclasses import dataclass, field

READ_OUTCOMES = frozenset({
    "SATISFIED", "BEHIND", "DIVERGED", "NOT_COVERED", "HISTORY_UNKNOWN", "AUTHORITY_UNKNOWN", "TOPOLOGY_CHANGED",
    "INVALID_TOKEN", "CLUSTER_MISMATCH", "UNSUPPORTED", "TIMEOUT", "CANCELLED", "REJECTED"})
WRITE_OUTCOMES = frozenset({"EXACT", "COMMITTED_NO_TOKEN", "COMMIT_UNKNOWN", "WRITE_FAILED"})

NOT_STARTED, NOT_COMMITTED, UNKNOWN, COMMITTED = "NOT_STARTED", "NOT_COMMITTED", "UNKNOWN", "COMMITTED"
WRITE_STATES = frozenset({NOT_STARTED, NOT_COMMITTED, UNKNOWN, COMMITTED})

PROVENANCE = "trusted-origin"
REASON = re.compile(r"[A-Za-z0-9_]{1,64}(?::[A-Za-z0-9_]{1,64})*")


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


def known_refusal(value):
    """The refusal that a server value stands for.

    A value outside the contract is a refusal as well: a client that does not know a value must
    not pass it on.  SATISFIED is such a value, because only the client can decide it."""
    if isinstance(value, str):
        code, reason = split(value)
        if (code in READ_OUTCOMES and code != "SATISFIED" and
                (REASON.fullmatch(reason) if reason else value == code)):
            return value
    return "HISTORY_UNKNOWN"


@dataclass(frozen=True)
class ActiveProfile:
    """What a result was decided with: physical profile, transport adapter, topology provider."""
    physical: str
    adapter: str
    provider: str


PROFILE = ActiveProfile("txa-physical/1", "direct", "operator-declaration")
QUALIFIED_PROFILES = frozenset({PROFILE})


def active_profile(physical, adapter, provider):
    """The profile when exactly this combination is qualified; there is no fallback to another one."""
    profile = ActiveProfile(physical, adapter, provider)
    if profile not in QUALIFIED_PROFILES:
        raise Refusal("UNSUPPORTED:PROFILE")
    return profile


@dataclass
class WriteProgress:
    """What a write cycle has sent and what the server has acknowledged.

    `escaped` says that the write statement ran on a backend that had no transaction open: it may
    have committed on its own, and nothing that follows can tell."""
    begun: bool = False
    commit_sent: bool = False
    rolled_back: bool = False
    committed: bool = False
    escaped: bool = False

    @property
    def state(self):
        if self.committed:
            return COMMITTED
        if self.escaped:
            return UNKNOWN
        if self.commit_sent and not self.rolled_back:
            return UNKNOWN
        return NOT_COMMITTED if self.begun else NOT_STARTED


def failed_write(state, refusal, *, expired):
    """The outcome of a write that has no dependency, from its state first and the clock last."""
    if state == COMMITTED:
        return "COMMITTED_NO_TOKEN"
    if state == UNKNOWN:
        return "COMMIT_UNKNOWN"
    if expired:
        return "TIMEOUT"
    return refusal or "WRITE_FAILED"


@dataclass(frozen=True)
class Envelope:
    """What every result says about itself.

    `core` is the outcome of the protected cycle before the workload looked at its rows.
    `authority` and `validity` name the generation and the observation that a SATISFIED or a
    DIVERGED rests on; no other outcome has them.  `binding` says how the caller's token was
    bound to its issuing lineage."""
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

    @classmethod
    def of(cls, request, outcome, *, in_time, core, reason=None, binding=None, authority=None, validity=None,
           state=None, warnings=()):
        code, inline = split(outcome)
        reason = reason or inline
        if code not in READ_OUTCOMES and code not in WRITE_OUTCOMES:
            raise ValueError("a result has a code of the contract")
        if state is not None and state not in WRITE_STATES:
            raise ValueError("a write has one of the four states")
        if (code == "COMMITTED_NO_TOKEN") and reason is None:
            raise ValueError("a committed write without a token says why")
        decided = code in {"SATISFIED", "DIVERGED"} and state is None
        if decided != (validity is not None) or decided != (authority is not None):
            raise ValueError("SATISFIED and DIVERGED, and only they, name their generation and observation")
        return cls(request, code, reason, PROFILE, PROVENANCE, in_time, core, binding, authority, validity,
                   state, tuple(warnings))
