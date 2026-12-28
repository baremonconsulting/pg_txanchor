"""What every audit checks about the outcome of the protected cycle, for either caller.

An evidence row keeps what the caller got (`outcome`), what the cycle had decided before the
workload looked at its rows (`core`), and the whole incarnation of the backend that the cycle had
leased.  A read that only the workload's own check refused is a finding: a caller without such a
check would have received those rows.  A write keeps its state, and the state has to agree with the
steps that the cycle took and with what the writer holds.

`trace` holds the observed steps of this one request.  It is empty for a request that was refused
before its cycle began.  Nothing in such a row shows that there was no cycle, so a suite names, as
`early`, the answers with which this request may be refused before it.  A suite that keeps no steps
says so with UNTRACED, and then it has to say which state it expects of a refused write; steps that
the evidence should hold and does not are a finding.  Each function returns its findings as pairs of
a code and a detail.  Nothing here comes from the client or from a driver."""

COMMITTED = {"EXACT", "COMMITTED_NO_TOKEN"}
UNCOMMITTED = {"NOT_STARTED", "NOT_COMMITTED"}
READ_OUTCOMES = {"SATISFIED", "BEHIND", "DIVERGED", "NOT_COVERED", "HISTORY_UNKNOWN", "AUTHORITY_UNKNOWN",
                 "TOPOLOGY_CHANGED", "INVALID_TOKEN", "CLUSTER_MISMATCH", "UNSUPPORTED", "TIMEOUT", "CANCELLED",
                 "REJECTED"}
# What a write can answer is its own outcomes and the refusals, not what a read learns about a write.
WRITE_OUTCOMES = COMMITTED | {"COMMIT_UNKNOWN", "WRITE_FAILED"} | READ_OUTCOMES - {"SATISFIED", "BEHIND", "DIVERGED"}
# The two answers of a read that say something about the write: a workload that only refuses gives neither.
POSITIVE = {"SATISFIED", "DIVERGED"}
# No comparison finds these: a deadline, a cancel or a limit of the client ends the request, and it says which.
ENDED = {"TIMEOUT", "CANCELLED", "REJECTED"}
# What every result carries, whatever became of its request.
ENVELOPE = ("outcome", "core", "reason", "state", "in_time", "incarnation", "binding", "warnings")
# What a node answers about a dependency that it can still reach.  It does not know a timeline before it
# has replayed the switch to it.
REACHABLE = ("BEHIND", "HISTORY_UNKNOWN")
# The observations that a released row rests on, with their answers, in their order.
COVERED = ([("initial", "COVERED"), ("release", "COVERED")],
           *([("initial", before), ("after_wait", "COVERED"), ("release", "COVERED")] for before in REACHABLE))
# What a wait that did not succeed decides, and what a statement that ended with an error does.
ENDED_WAITS = {"timeout": "TIMEOUT", "not in recovery": "TOPOLOGY_CHANGED"}
CANCELLED_STATEMENT = "57014"
# The connection or the backend is gone, or recovery removed what the snapshot needed.
LOST_BACKEND = {None, "57P01", "57P02", "40001"}
NUMBERS = {"system", "database", "pid", "started_us"}
NOT_GIVEN = object()
UNTRACED = object()


def is_whole(incarnation):
    """All five parts of the identity of one backend process."""
    return (isinstance(incarnation, dict) and incarnation.keys() == NUMBERS | {"random"} and
            all(type(incarnation[name]) is int and incarnation[name] > 0 for name in NUMBERS) and
            isinstance(incarnation["random"], str) and incarnation["random"] != "")


def code_of(outcome):
    """The code of an outcome; some suites record it together with its reason."""
    return outcome.partition(":")[0] if isinstance(outcome, str) else outcome


def answer_of(row):
    """The code of a result and its reason, as `early` names them."""
    return f"{code_of(row['outcome'])}:{row['reason']}"


def cycle_findings(row, trace, backend, outcomes, timed, early):
    """A cycle that ran left its decision, and all its observations are of the one backend that the
    record names.  `backend` is the process ID of the suite's own evidence.  The shared-core suite also
    compares when that process began; for the random part of an incarnation there is no second source.
    Only a suite with `timed` requests has results that came late.

    Evidence that does not say what the cycle decided proves nothing about it.  No request learns
    anything about its write without a cycle, and none is refused before one but where its suite names
    that answer."""
    if absent := [name for name in ENVELOPE if name not in row or name == "warnings" and type(row[name]) is not list]:
        return [("no-envelope", f"{row.get('outcome')} without {', '.join(absent)}")]
    outcome, decided, incarnation, in_time = (row[name] for name in ("outcome", "core", "incarnation", "in_time"))
    traced = isinstance(trace, list)
    if not traced and trace is not UNTRACED:
        return [("no-trace", f"{outcome} without the steps that led to it")]
    found = [("unknown-outcome", f"{outcome} after {decided} of the cycle") for one in {outcome, decided or outcome}
             if code_of(one) not in outcomes]
    if in_time is False and not timed:
        found.append(("in-time-untrue", f"{outcome} came late, and no deadline of this suite was near"))
    if decided is None:
        if trace != [] or incarnation is not None or outcome in POSITIVE | {"EXACT"}:
            found.append(("no-decision", f"{outcome} without the decision of the cycle, "
                                         f"{len(trace) if traced else 'unknown'} steps"))
        elif answer_of(row) not in early:
            found.append(("no-cycle", f"{answer_of(row)} before the cycle, where only {sorted(early)} can be"))
        return found
    if type(in_time) is not bool:
        found.append(("no-deadline", f"{outcome} does not say whether it was in time: {in_time}"))
    if not is_whole(incarnation):
        return [*found, ("no-incarnation", f"{outcome} names its backend as {incarnation}")]
    seen = [(event["observation"] or {}).get("incarnation") for event in (trace if traced else [])
            if "observation" in event]
    if any(other != incarnation for other in seen):
        found.append(("foreign-observation", f"{outcome} of {incarnation} with observations of {seen}"))
    if backend is not NOT_GIVEN and incarnation["pid"] != backend:
        found.append(("other-backend", f"{outcome} of {incarnation}, the suite saw process {backend}"))
    return found


def failed_step(last):
    """The decision of a read whose last step failed, or None when that step did not fail."""
    phase, sqlstate = last.get("phase"), last.get("sqlstate")
    if phase == "wait_finished" and last.get("status") != "success":
        return ENDED_WAITS.get(last.get("status"), "HISTORY_UNKNOWN")
    if phase == "read_error":
        return ("CANCELLED" if sqlstate == CANCELLED_STATEMENT else "TOPOLOGY_CHANGED" if
                sqlstate in LOST_BACKEND or sqlstate.startswith("08") else "HISTORY_UNKNOWN")
    return None


def decision_findings(decided, trace, timed):
    """The decision of a read follows from the steps of its cycle.

    A row was covered before it was read and once more after it.  A divergence was found in the history
    of the last observation, and that comparison was the last step.  A node that is behind has said so.
    A step that failed ended the cycle and decided it, and only a wait or a near deadline times out.  No
    suite reads under a declaration that its cycle cannot use, so a cycle that took no step has refused a
    dependency that names no lineage."""
    if not trace:
        return [] if decided == "INVALID_TOKEN" else [("no-trace", f"{decided} of a cycle that took no step")]
    seen = [(event.get("stage"), event.get("local_outcome")) for event in trace if event.get("phase") == "replay"]
    last, answer = trace[-1], seen[-1][1] if seen else None
    failed = failed_step(last)
    if (failed not in (None, decided) or
            decided == "SATISFIED" and seen not in COVERED or
            decided == "DIVERGED" and (answer != "HISTORY_UNKNOWN" or last.get("phase") != "preliminary") or
            decided == "BEHIND" and answer not in REACHABLE or
            decided == "TIMEOUT" and failed is None and not timed):
        return [("steps-differ", f"{decided} after the observations {seen}, last step {last}")]
    return []


def explained(row, trace):
    """A read that is not answered says why.  What the comparison of its dependency with an observation of
    the node found needs no other reason."""
    outcome = row.get("outcome")
    return (outcome in POSITIVE or bool(row.get("reason")) or outcome not in ENDED and
            isinstance(trace, list) and any(event.get("phase") == "replay" for event in trace))


def read_findings(row, trace, *, bound=True, backend=NOT_GIVEN, timed=False, early=()):
    """The result of a read follows from its cycle and from its deadline, and from nothing else."""
    found = cycle_findings(row, trace, backend, READ_OUTCOMES, timed, early)
    outcome, decided, in_time = row.get("outcome"), row.get("core"), row.get("in_time")
    if decided is not None and isinstance(trace, list):
        found += decision_findings(decided, trace, timed)
    if decided is not None and outcome != (decided if in_time else "TIMEOUT"):
        if decided == "SATISFIED" and in_time and outcome not in POSITIVE:
            found.append(("workload-refusal", f"the cycle decided SATISFIED and only the workload's own check "
                                              f"refused the read: {outcome} {row.get('reason')}"))
        else:
            found.append(("core-differs", f"{outcome} after {decided} of the cycle, in time: {in_time}"))
    if outcome != "SATISFIED" and row.get("value") is not None:
        found.append(("value-with-refusal", f"{outcome} came with {row['value']}"))
    if not explained(row, trace):
        found.append(("no-reason", f"{outcome} does not say why"))
    # A cycle that refuses a dependency because it names no lineage has nothing to bind it to.
    if bound and decided not in (None, "INVALID_TOKEN") and row.get("binding") != "issuing-lineage":
        found.append(("unbound-read", f"the dependency was bound to {row.get('binding')}"))
    return found


def timing_findings(row, finished, deadline, slack, reserve):
    """What a result says about its deadline agrees with the clock of the driver, which saw the result
    at `finished`.  The client asks its own clock first, so a result that was in time can reach the driver
    up to `slack` after the deadline.  A read gives up when only `reserve` is left for what follows its
    WAIT, and nothing times out before that in a suite that leaves the length of the WAIT to the client."""
    in_time, found = row.get("in_time"), []
    if in_time is True and finished > deadline + slack or in_time is False and finished < deadline:
        found.append(("in-time-untrue", f"in time: {in_time}, returned {finished - deadline:.3f} s after its deadline"))
    if row.get("outcome") == "TIMEOUT" and finished < deadline - reserve - slack:
        found.append(("early-timeout", f"{deadline - finished:.3f} s before its deadline"))
    return found


def snapshot_value(events, request):
    """What the snapshot of a read held for the request, from the trace of either caller."""
    for event in reversed(events or []):
        if event.get("phase") == "snapshot":
            return (event.get("receipts") or {}).get(request)
        if event.get("phase") == "application_snapshot":
            return event.get("rows") or None
    return None


def own_write_findings(row, trace, effects, xid):
    """A SATISFIED read returned what its snapshot held: the one row that the request's own write left.

    `effects` is what the writer holds for the request, observed apart from the client, and `xid` the
    transaction of its write.  A row names its transaction without the epoch."""
    held, released = snapshot_value(trace, row["request"]), row.get("value")
    found = []
    if "token" in row and token_fields(row["token"])[2:] != (str(xid), row["request"]):
        found.append(("false-satisfied", f"the dependency was {row['token']}, the write was {xid}"))
    if len(effects) != 1:
        found.append(("false-satisfied", f"the writer holds {len(effects)} rows of the request"))
    elif held is None or held != effects[0]["value"]:
        found.append(("false-satisfied", f"the snapshot held {held}, the writer {effects[0]['value']}"))
    elif xid is None or (int(effects[0]["xid"]) - int(xid)) % 2 ** 32:
        found.append(("false-satisfied", f"the row is of transaction {effects[0]['xid']}, the write was {xid}"))
    if released != held:
        found.append(("false-satisfied", f"released {released}, the snapshot held {held}"))
    return found


def token_parts(token):
    fields = token.split(":", 11) if isinstance(token, str) else []
    return fields if len(fields) == 12 else [None] * 12


def token_fields(token):
    """The cluster, the database, the transaction and the request that an exact token names."""
    fields = token_parts(token)
    return fields[3], fields[4], fields[6], fields[11]


def record_findings(token, start, end):
    """An exact token names the place of its COMMIT record in the WAL.  `start` and `end` are the positions
    of the record that the server wrote for the transaction, both None where it wrote none."""
    if start is None or end is None:
        return [("no-record", f"{token} names a COMMIT record that the server did not write")]
    named = token_parts(token)[7:9]
    found = [f"{position >> 32:X}/{position & 0xFFFFFFFF:X}" for position in (start, end)]
    return [] if named == found else [("other-record", f"{token} is about {named}, the record is at {found}")]


def token_findings(row, trace):
    """An exact token is about the write that the cycle made: it names the cluster and the database of its
    backend, the transaction that it was about to commit, and the request.  Its delivery was the last
    step, and it is bound to the lineage that issued it."""
    steps = trace if isinstance(trace, list) else []
    sent = next((event for event in steps if event.get("phase") == "before_commit"), {})
    home = row["incarnation"] if is_whole(row.get("incarnation")) else {}
    expected = (home.get("system"), home.get("database"), sent.get("xid"), sent.get("request", row.get("request")))
    found = [("token-differs", f"{row['token']} is not about {value}")
             for named, value in zip(token_fields(row["token"]), expected) if value is not None and named != str(value)]
    if isinstance(trace, list) and (not trace or trace[-1].get("phase") != "captured"):
        found.append(("no-delivery", f"{row['outcome']} after the last step {trace[-1:]}"))
    if row.get("binding") != "issuing-lineage":
        found.append(("unbound-write", f"the token was bound to {row.get('binding')}"))
    return found


def states_of(outcome):
    """The states that an outcome of a write can go with."""
    return ({"COMMITTED"} if outcome in COMMITTED else {"UNKNOWN"} if outcome == "COMMIT_UNKNOWN" else
            UNCOMMITTED | {None})


def traced_states(trace, reason):
    """The states that a write can have after the steps in its trace.

    BEGIN has been answered before the first step.  Only COMMIT, a write outside its transaction, or an
    answer that does not know the armed transaction leaves the state open."""
    steps = {event.get("phase") for event in trace}
    if "committed" in steps:
        return {"COMMITTED", "UNKNOWN"} if steps & {"before_take", "reported"} else {"COMMITTED"}
    if "commit_rolled_back" in steps:
        return {"NOT_COMMITTED"}
    if "before_commit" in steps:
        return {"NOT_COMMITTED", "UNKNOWN"}
    if "before_write" in steps:
        return {"NOT_COMMITTED", "UNKNOWN"} if reason == "OUTSIDE_TRANSACTION" else {"NOT_COMMITTED"}
    if "before_arm" in steps:
        return {"NOT_COMMITTED"}
    return {*UNCOMMITTED, None}


def write_findings(row, trace, effects, *, state=NOT_GIVEN, backend=NOT_GIVEN, timed=False, early=()):
    """The outcome and the state of a write agree with each other, with the steps of its cycle and with
    what the writer holds.  `state` is the one that the suite's own evidence shows.

    The recorded state is None for a write that never got a session."""
    found = cycle_findings(row, trace, backend, WRITE_OUTCOMES, timed, early)
    outcome, decided, recorded, reason = (row.get(name) for name in ("outcome", "core", "state", "reason"))
    late = row.get("in_time") is False and recorded in UNCOMMITTED
    if decided is not None and outcome != ("TIMEOUT" if late else decided):
        found.append(("core-differs", f"{outcome} after {decided} of the cycle, state {recorded}, late: {late}"))
    allowed = states_of(outcome) & (states_of(decided) if decided is not None else states_of(outcome))
    if state is not NOT_GIVEN:
        allowed &= {state}
    if isinstance(trace, list):
        allowed &= traced_states(trace, reason)
    elif trace is UNTRACED and state is NOT_GIVEN and outcome != "EXACT":
        found.append(("no-trace", f"{outcome} of a suite that keeps no steps and expects no state"))
    if recorded not in allowed:
        found.append(("state-differs", f"{outcome} with the state {recorded}, not one of {sorted(map(str, allowed))}"))
    if recorded == "COMMITTED" and len(effects) != 1 or recorded in UNCOMMITTED | {None} and effects:
        found.append(("state-untrue", f"{outcome} with the state {recorded}, and the writer holds {len(effects)} rows"))
    if outcome != "EXACT" and not reason:
        found.append(("no-reason", f"{outcome} does not say why"))
    if (outcome == "EXACT") != (row.get("token") is not None):
        found.append(("token-differs", f"{outcome} {'with' if row.get('token') is not None else 'without'} a token"))
    elif outcome == "EXACT":
        found += token_findings(row, trace)
    return found
