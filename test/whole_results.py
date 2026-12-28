"""Whole results for the tests of the audits: what the client records of a request that went well.

Every audit asks a result for its envelope, for the steps of its cycle and, after a write, for a token
of that very write.  A test takes one of them away or changes it."""

SYSTEM, DATABASE = 7, 5
# Where the COMMIT record of a write starts and ends, unless a test puts it elsewhere.
RECORD = 0xB00100, 0xB00128
COMMIT_TIME_US = 8517
# What the client names where it ends a request itself.
REASONS = dict(TIMEOUT="DEADLINE", CANCELLED="57014", REJECTED="READ_QUEUE")


def home(pid):
    """The whole identity of the backend with this process ID."""
    return dict(system=SYSTEM, database=DATABASE, pid=pid, started_us=81, random="ab" * 16)


def token(request, xid, record=RECORD):
    """The token of the write that this transaction made for the request."""
    start, end = (f"{position >> 32:X}/{position & 0xFFFFFFFF:X}" for position in record)
    return f"TXA1:v2:exact:{SYSTEM}:{DATABASE}:1:{xid}:{start}:{end}:{COMMIT_TIME_US}:{'e3' * 16}:{request}"


def envelope(outcome, pid, /, **changes):
    """What a result says about itself once its cycle has run on this backend."""
    return dict(dict(outcome=outcome, core=outcome, reason=REASONS.get(outcome), state=None, in_time=True,
                     binding="issuing-lineage", warnings=[], incarnation=home(pid)), **changes)


def unopened(outcome, /, **changes):
    """The same for a request that never got a session."""
    return dict(dict(outcome=outcome, core=None, reason=REASONS.get(outcome), state=None, in_time=None, binding=None,
                     warnings=[], incarnation=None), **changes)


def observed(stage, answer, pid, /, **observation):
    """The step of a read in which its cycle judged what this backend had replayed."""
    return dict(phase="replay", stage=stage, local_outcome=answer,
                observation=dict(observation, incarnation=home(pid)))


def write_step(name, request, xid, /, **changes):
    known = {} if name in ("before_arm", "before_write") else dict(xid=xid)
    return dict(phase=name, request=request, **known, **changes)
