"""What every audit checks about the outcome of the protected cycle, for either caller.

An evidence row keeps what the caller got (`outcome`), what the cycle had decided before the
workload looked at its rows (`core`), and the whole incarnation of the backend that the cycle had
leased.  A read that only the workload's own check refused is a finding: a caller without such a
check would have received those rows.  A write keeps its state, and the state has to agree with the
steps that the cycle took and with what the writer holds.

`trace` holds the observed steps of this one request, and each of them has to agree with the result: a
cycle takes its steps in one order, a step that failed or refused is its last one, and a row goes out only
between two looks at the node that show its dependency covered.  The trace is empty for a request that was
refused before its cycle began.  Nothing in such a row shows that there was no cycle, so a suite names, as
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
WRITE_OUTCOMES = COMMITTED | {"COMMIT_UNKNOWN", "WRITE_FAILED"} | READ_OUTCOMES - {
    "SATISFIED", "BEHIND", "DIVERGED", "NOT_COVERED"}
# The two answers of a read that say something about the write: a workload that only refuses gives neither.
POSITIVE = {"SATISFIED", "DIVERGED"}
# No comparison finds these: a deadline, a cancel or a limit of the client ends the request, and it says which.
ENDED = {"TIMEOUT", "CANCELLED", "REJECTED"}
# What every result carries, whatever became of its request.
ENVELOPE = ("outcome", "core", "reason", "state", "in_time", "incarnation", "binding", "warnings")
# What a node answers about a dependency that it can still reach.  It does not know a timeline before it
# has replayed the switch to it.
REACHABLE = ("BEHIND", "HISTORY_UNKNOWN")
# What refuses a read before its first step: the dependency names no lineage or another database, or the
# declaration is unreadable or does not designate the node any more.
UNBEGUN = {"INVALID_TOKEN:BINDING", "CLUSTER_MISMATCH:TOKEN", "AUTHORITY_UNKNOWN:DECLARATION",
           "AUTHORITY_UNKNOWN:DESIGNATION", "TOPOLOGY_CHANGED:DESIGNATION"}
# What can follow each step of a cycle, and None is its beginning.  A step has its stage in its name.
READ_STEPS = {
    None: ("issuing_lineage", "before_history initial"),
    "issuing_lineage": ("before_history initial",),
    "before_history initial": ("replay initial",),
    "replay initial": ("preliminary",),
    "preliminary": ("wait_started", "pre_snapshot"),
    "wait_started": ("wait_finished",),
    "wait_finished": ("before_history after_wait",),
    "before_history after_wait": ("replay after_wait",),
    "replay after_wait": ("pre_snapshot",),
    "pre_snapshot": ("transaction_open",),
    "transaction_open": ("snapshot",),
    "snapshot": ("before_release",),
    "before_release": ("before_history release",),
    "before_history release": ("replay release",),
}
WRITE_STEPS = {
    None: ("negotiated", "before_arm"),
    "negotiated": ("before_arm",),
    "before_arm": ("before_write",),
    "before_write": ("application_write", "before_commit"),
    "application_write": ("before_commit",),
    "before_commit": ("committed", "commit_rolled_back"),
    "committed": ("before_take", "reported"),
    "before_take": ("captured", "take_refused"),
    "reported": ("captured", "report_refused"),
}
# A statement that ended with an error and a defect of the client end a cycle after any step.
READ_ENDINGS, WRITE_ENDINGS = ("read_error", "internal_error"), ("internal_error",)
# What the comparison before one of these steps had to find, and what the node had to answer.
GOES_ON = {"wait_started": ("BEHIND", REACHABLE), "pre_snapshot": ("COVERED", ("COVERED",))}
# The steps at which a cycle compares a look at the node with the declaration and with the dependency.
COMPARISONS = ("preliminary", "replay after_wait", "replay release")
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
    """A cycle that ran left its decision, and all its observations are of one node and of the one backend
    that the record names.  `backend` is the process ID of the suite's own evidence.  The shared-core suite also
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
    looks = [step["observation"] or {} for step in (trace if traced else []) if "observation" in step]
    seen = [(look.get("endpoint"), look.get("incarnation")) for look in looks]
    if any(look != (seen[0][0], incarnation) for look in seen):
        found.append(("foreign-observation", f"{outcome} of {incarnation} with observations of {seen}"))
    if backend is not NOT_GIVEN and incarnation["pid"] != backend:
        found.append(("other-backend", f"{outcome} of {incarnation}, the suite saw process {backend}"))
    return found


def step_name(step):
    """A step with its stage.  The two workloads read in one statement each, under a name of its own."""
    name = step.get("phase")
    return "snapshot" if name == "application_snapshot" else f"{name} {step['stage']}" if "stage" in step else name


def misplaced(trace, follows, endings):
    """The first step that a cycle does not take where the trace has it, or None."""
    before = None
    for step in trace:
        name = step_name(step)
        if before in endings or name not in (*follows.get(before, ()), *endings):
            return step
        before = name
    return None


def impassable(trace):
    """The first step of a read that is not about the look before it, or after which its cycle could not
    have gone on as it did, or None."""
    look = answer = None
    for step, after in zip(trace, [*trace[1:], None]):
        phase = step.get("phase")
        if phase == "replay":
            look, answer = step.get("observation"), step.get("local_outcome")
        elif step.get("observation", look) != look:
            return step
        if after is None:
            return None
        verdict, answers = GOES_ON.get(step_name(after), (None, ()))
        if (phase == "issuing_lineage" and step.get("matched") is not True or
                phase == "wait_finished" and step.get("status") != "success" or
                verdict and (answer not in answers or phase == "preliminary" and step.get("verdict") != verdict)):
            return step
    return None


def ended_by(last):
    """The decision of a read whose last step failed or refused it, or None when that step did neither."""
    phase, verdict, status, sqlstate = (last.get(name) for name in ("phase", "verdict", "status", "sqlstate"))
    if phase == "issuing_lineage" and last.get("matched") is not True:
        return "AUTHORITY_UNKNOWN"
    if phase == "preliminary" and verdict not in ("COVERED", "BEHIND", "DIVERGED"):
        return str(verdict)
    if phase == "wait_finished" and status != "success":
        return ENDED_WAITS.get(status, "HISTORY_UNKNOWN")
    if phase == "read_error":
        return ("CANCELLED" if sqlstate == CANCELLED_STATEMENT else "TOPOLOGY_CHANGED" if
                sqlstate in LOST_BACKEND or sqlstate.startswith("08") else "HISTORY_UNKNOWN")
    return "HISTORY_UNKNOWN" if phase == "internal_error" else None


def position(text):
    """A position in the WAL as a number, None for anything else."""
    high, _, low = text.partition("/") if isinstance(text, str) else ("", "", "")
    try:
        return (int(high, 16) << 32) + int(low, 16)
    except ValueError:
        return None


def covers(look, token):
    """Whether a standby of the token's database had replayed its COMMIT record to the end, on a history that
    has the record.  A suite that keeps no history names the timeline of the position, and then it is the
    token's."""
    fields, home, completed = token_parts(token), look.get("incarnation"), look.get("completed")
    timeline, end = fields[5], position(fields[8])
    if is_whole(home) and fields[3:5] != [str(home["system"]), str(home["database"])]:
        return False
    if isinstance(completed, dict):
        replayed, history = completed.get("end"), look.get("history")
    else:
        replayed, history = position(completed), dict(tli=look.get("completed_tli"), forks=[])
    if None in (end, replayed, history) or look.get("recovery") is not True or look.get("unsupported"):
        return False
    switches = {str(parent): switch for parent, switch in history["forks"]}
    return end <= min(replayed, switches.get(timeline, replayed if str(history["tli"]) == timeline else 0))


def decision_findings(row, trace, timed):
    """The decision of a read follows from the steps of its cycle.

    They come in the order of the cycle, which goes on only from a step that lets it, so a step that failed
    or refused was the last one and decided.  The lineage is compared first where the dependency names one.
    A row goes out after the last look at the node, a divergence is what the comparison of the first look
    found, and a node that is behind has said so.  Only a wait or a near deadline times out."""
    decided = row["core"]
    if not trace:
        why = f"{code_of(decided)}:{row.get('reason')}"
        return [] if why in UNBEGUN else [("no-trace", f"{why} of a cycle that took no step")]
    looks = [step for step in trace if step.get("phase") == "replay"]
    last, answer = trace[-1], looks[-1].get("local_outcome") if looks else None
    name, ended = step_name(last), ended_by(last)
    wrong = misplaced(trace, READ_STEPS, READ_ENDINGS) or impassable(trace)
    unwanted = "before_history initial" if row.get("binding") == "issuing-lineage" else "issuing_lineage"
    if (wrong is not None or step_name(trace[0]) == unwanted or ended not in (None, decided) or
            decided == "SATISFIED" and (name, answer) != ("replay release", "COVERED") or
            decided == "DIVERGED" and (last.get("verdict") != "DIVERGED" or answer not in REACHABLE) or
            decided == "BEHIND" and (name not in COMPARISONS or answer not in REACHABLE or
                                     last.get("verdict", "BEHIND") != "BEHIND") or
            decided == "TIMEOUT" and ended is None and not timed):
        return [("steps-differ", f"{decided} after {[step_name(step) for step in trace]}, last step {last}, "
                                 f"first wrong step {wrong}")]
    if decided == "SATISFIED" and not all(covers(step["observation"] or {}, row.get("token")) for step in looks[-2:]):
        return [("not-covered", f"{row.get('token')} is not covered by both {[step['observation'] for step in looks]}")]
    return []


def explained(row, trace):
    """A read that is not answered says why.  What the comparison of a look with the declaration and with the
    dependency found needs no other reason, and the cycle ended with that comparison."""
    return bool(row.get("reason")) or row.get("outcome") in POSITIVE or (
        row.get("outcome") not in ENDED and isinstance(trace, list) and trace != [] and
        step_name(trace[-1]) in COMPARISONS)


def read_findings(row, trace, *, bound=True, backend=NOT_GIVEN, timed=False, early=()):
    """The result of a read follows from its cycle and from its deadline, and from nothing else."""
    found = cycle_findings(row, trace, backend, READ_OUTCOMES, timed, early)
    outcome, decided, in_time = row.get("outcome"), row.get("core"), row.get("in_time")
    if decided is not None and isinstance(trace, list):
        found += decision_findings(row, trace, timed)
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
    if outcome in POSITIVE and row.get("reason") is not None:
        found.append(("reason-differs", f"{outcome} because of {row['reason']}"))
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
    elif not same_transaction(xid, effects[0]["xid"]):
        found.append(("false-satisfied", f"the row is of transaction {effects[0]['xid']}, the write was {xid}"))
    if released != held:
        found.append(("false-satisfied", f"released {released}, the snapshot held {held}"))
    return found


def same_transaction(xid, row_xid):
    """A row names its transaction without the epoch."""
    try:
        return (int(xid) - int(row_xid)) % 2 ** 32 == 0
    except (TypeError, ValueError):
        return False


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


def origin_findings(token, *, system, database, timeline, ancestry):
    """An exact token names the cluster and the database of the suite's own declaration, the timeline of its
    COMMIT record, and the digest of the ancestry that the declaration gives that timeline."""
    fields = token_parts(token)
    return [] if [*fields[3:6], fields[10]] == [str(system), str(database), str(timeline), ancestry] else [
        ("other-origin", f"{token} is not of cluster {system}, database {database}, timeline {timeline} with the "
                         f"ancestry {ancestry}")]


def token_findings(row, effects):
    """An exact token is about the write that the cycle made: it names the cluster and the database of its
    backend, the request, and the transaction of the row that the writer holds.  It is bound to the lineage
    that issued it."""
    home = row["incarnation"] if is_whole(row.get("incarnation")) else {}
    system, database, xid, request = token_fields(row["token"])
    expected = dict(request=(request, row.get("request")))
    if home:
        expected.update(cluster=(system, home["system"]), database=(database, home["database"]))
    found = [("token-differs", f"{row['token']} is not of the {name} {value}")
             for name, (named, value) in expected.items() if named != str(value)]
    found += [("token-differs", f"{row['token']} is not of the transaction {effect['xid']}")
              for effect in effects if not same_transaction(xid, effect["xid"])]
    if row.get("binding") != "issuing-lineage":
        found.append(("unbound-write", f"the token was bound to {row.get('binding')}"))
    return found


def step_findings(row, trace):
    """The steps of a write come in the order of its cycle and are about one request, one transaction and one
    token.  The token comes with COMMIT where the negotiation offered that, and with a take elsewhere.  It is
    exact when its delivery was the last step, and missing for the reason that the server gave."""
    found, names = [], [step_name(step) for step in trace]
    offered = any(step.get("report") is True for step in trace if step.get("phase") == "negotiated")
    wrong = misplaced(trace, WRITE_STEPS, WRITE_ENDINGS)
    named = {key: {step[key] for step in trace if step.get(key) is not None} for key in ("request", "xid", "token")}
    if (wrong is not None or ("before_take" if offered else "reported") in names or
            named["request"] - {row.get("request")} or len(named["xid"]) > 1 or
            row.get("token") is not None and named["token"] - {row["token"]}):
        found.append(("steps-differ", f"{row['outcome']} after {names}, first wrong step {wrong}, about {named}"))
    if (row["core"] == "EXACT") != (names[-1:] == ["captured"]):
        found.append(("no-delivery", f"{row['outcome']} after the last step {trace[-1:]}"))
    if names and names[-1] in ("take_refused", "report_refused"):
        why = str(trace[-1].get("outcome")).partition(":")[2]
        if row["reason"] not in ((why,) if row["outcome"] == "COMMITTED_NO_TOKEN" else (why, "UNKNOWN_ANSWER")):
            found.append(("reason-differs", f"{row['outcome']} because of {row['reason']}, the server said {why}"))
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


def write_findings(row, trace, effects, *, state=NOT_GIVEN, backend=NOT_GIVEN, timed=False, early=(), warnings=()):
    """The outcome and the state of a write agree with each other, with the steps of its cycle and with
    what the writer holds.  `state` is the one that the suite's own evidence shows, and `warnings` are the
    ones with which its server acknowledged this COMMIT.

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
        if decided is not None:
            found += step_findings(row, trace)
    elif trace is UNTRACED and state is NOT_GIVEN and outcome != "EXACT":
        found.append(("no-trace", f"{outcome} of a suite that keeps no steps and expects no state"))
    if recorded not in allowed:
        found.append(("state-differs", f"{outcome} with the state {recorded}, not one of {sorted(map(str, allowed))}"))
    if recorded == "COMMITTED" and len(effects) != 1 or recorded in UNCOMMITTED | {None} and effects:
        found.append(("state-untrue", f"{outcome} with the state {recorded}, and the writer holds {len(effects)} rows"))
    if recorded == "COMMITTED" and isinstance(row.get("warnings"), list) and row["warnings"] != list(warnings):
        found.append(("warning-differs", f"{outcome} came with {row.get('warnings')}, COMMIT with {list(warnings)}"))
    if outcome != "EXACT" and not reason:
        found.append(("no-reason", f"{outcome} does not say why"))
    if outcome == "EXACT" and reason is not None:
        found.append(("reason-differs", f"{outcome} because of {reason}"))
    if (outcome == "EXACT") != (row.get("token") is not None):
        found.append(("token-differs", f"{outcome} {'with' if row.get('token') is not None else 'without'} a token"))
    elif outcome == "EXACT":
        found += token_findings(row, effects)
    return found
