"""Whole results for the tests of the audits: what the client records of a request that went well.

Every audit asks a result for its envelope, for every step of its cycle in its order and, after a write,
for a token of that very write.  A test takes one of them away or changes it."""

SYSTEM, DATABASE = 7, 5
# Where the COMMIT record of a write starts and ends, unless a test puts it elsewhere.
RECORD = 0xB00100, 0xB00128
COMMIT_TIME_US = 8517
# The digest of a timeline that has no parent.
NO_ANCESTORS = "e3b0c44298fc1c149afbf4c8996fb924"
# The line that a suite with one unchanged declaration keeps of it.
DECLARED = dict(system=SYSTEM, database=DATABASE, timeline=1, forks=[])
# What the client names where it ends a request itself.
REASONS = dict(TIMEOUT="DEADLINE", CANCELLED="57014", REJECTED="READ_QUEUE")
WRITING = ("before_arm", "before_write", "before_commit", "committed", "before_take", "captured")


def home(pid):
    """The whole identity of the backend with this process ID."""
    return dict(system=SYSTEM, database=DATABASE, pid=pid, started_us=81, random="ab" * 16)


def lsn(position):
    return f"{position >> 32:X}/{position & 0xFFFFFFFF:X}"


def token(request, xid, record=RECORD):
    """The token of the write that this transaction made for the request."""
    start, end = map(lsn, record)
    return f"TXA1:v2:exact:{SYSTEM}:{DATABASE}:1:{xid}:{start}:{end}:{COMMIT_TIME_US}:{NO_ANCESTORS}:{request}"


def envelope(outcome, pid, /, **changes):
    """What a result says about itself once its cycle has run on this backend."""
    return dict(dict(outcome=outcome, core=outcome, reason=REASONS.get(outcome), state=None, in_time=True,
                     binding="issuing-lineage", warnings=[], incarnation=home(pid)), **changes)


def unopened(outcome, /, **changes):
    """The same for a request that never got a session."""
    return dict(dict(outcome=outcome, core=None, reason=REASONS.get(outcome), state=None, in_time=None, binding=None,
                     warnings=[], incarnation=None), **changes)


def seen(pid, /, **changes):
    """What this backend of a standby said about it.  It has replayed the COMMIT record to its end."""
    return dict(dict(incarnation=home(pid), endpoint="reader", recovery=True, unsupported=False,
                     completed=dict(tli=1, end=RECORD[1]), history=dict(tli=1, forks=[])), **changes)


def looked(pid, stage="initial", answer="COVERED", /, **changes):
    """One look at the standby, in which its own answer about the dependency was this one."""
    return [dict(phase="before_history", stage=stage),
            dict(phase="replay", stage=stage, local_outcome=answer, observation=seen(pid, **changes))]


def compared(pid, answer="COVERED", verdict=None, /, **changes):
    """A read up to the comparison of its first look with the declared history."""
    look = looked(pid, "initial", answer, **changes)
    return [dict(phase="issuing_lineage", timeline=1, matched=True), *look,
            dict(phase="preliminary", verdict=verdict or answer, observation=look[-1]["observation"])]


def waited(pid, status="success", answer="BEHIND", /, **changes):
    """A read up to the end of its WAIT."""
    return [*compared(pid, answer, "BEHIND", **changes), dict(phase="wait_started", target="0/20", timeout_ms=100),
            dict(phase="wait_finished", status=status)]


def released(pid, snapshot, answer="COVERED", before=None, /, **changes):
    """The rest of a read whose last look was `before`: its row, and the look at the node after it."""
    return [dict(phase="pre_snapshot", observation=before or seen(pid)),
            dict(phase="transaction_open", isolation="read committed"), snapshot, dict(phase="before_release"),
            *looked(pid, "release", answer, **changes)]


def write_step(name, request, xid, /, **changes):
    known = {} if name in ("before_arm", "before_write") else dict(xid=xid)
    return dict(phase=name, request=request, **known, **changes)


def write_steps(request, xid, reached=len(WRITING), record=RECORD, /):
    """The first steps of a write, and all of them where its token was delivered."""
    return [write_step(name, request, xid, **(dict(token=token(request, xid, record)) if name == "captured" else {}))
            for name in WRITING[:reached]]


def short(trace):
    """The same steps as the overload suite keeps them: of each look only its positions, and no history."""
    def positions(look):
        return dict({name: look[name] for name in ("incarnation", "endpoint", "recovery")},
                    backend=look["incarnation"]["pid"], completed=lsn(look["completed"]["end"]),
                    completed_tli=look["completed"]["tli"])
    return [dict(step, observation=positions(step["observation"])) if "observation" in step else step for step in trace]


def timed(trace, *times):
    """The steps with the times at which the driver saw them."""
    assert len(trace) == len(times), (len(trace), len(times))
    return [dict(step, t=t) for step, t in zip(trace, times)]
