"""What every audit checks about the outcome of the protected cycle, for either caller.

An evidence row keeps what the caller got (`outcome`) and what the cycle had decided before the
workload looked at its rows (`core`).  A read that only the workload's own check refused is a
finding: a caller without such a check would have received those rows.  A write keeps its state, and
the state has to agree with what the writer holds.

Each function returns its findings as pairs of a code and a detail.  Nothing here comes from the
client or from a driver."""

COMMITTED = {"EXACT", "COMMITTED_NO_TOKEN"}
UNCOMMITTED = {"NOT_STARTED", "NOT_COMMITTED"}


def read_findings(row, *, bound=True):
    """The result of a read follows from its cycle and from its deadline, and from nothing else.

    `core` is None for a read that was refused before its cycle began.  Evidence that does not say what
    the cycle decided proves nothing about it."""
    if "core" not in row:
        return [("no-decision", f"{row['outcome']} without the decision of the cycle")]
    outcome, decided, in_time = row["outcome"], row["core"], row.get("in_time")
    found = []
    if decided is None:
        if outcome == "SATISFIED":
            found.append(("core-differs", "SATISFIED without a decision of the cycle"))
    elif outcome != (decided if in_time else "TIMEOUT"):
        if decided == "SATISFIED" and in_time:
            found.append(("workload-refusal", f"the cycle decided SATISFIED and only the workload's own check "
                                              f"refused the read: {outcome} {row.get('reason')}"))
        else:
            found.append(("core-differs", f"{outcome} after {decided} of the cycle, in time: {in_time}"))
    if outcome != "SATISFIED" and row.get("value") is not None:
        found.append(("value-with-refusal", f"{outcome} came with {row['value']}"))
    # A cycle that refuses a dependency because it names no lineage has nothing to bind it to.
    if bound and decided not in (None, "INVALID_TOKEN") and row.get("binding") != "issuing-lineage":
        found.append(("unbound-read", f"the dependency was bound to {row.get('binding')}"))
    return found


def snapshot_value(events, request):
    """What the snapshot of a read held for the request, from the trace of either caller."""
    for event in reversed(events or []):
        if event.get("phase") == "snapshot":
            return (event.get("receipts") or {}).get(request)
        if event.get("phase") == "application_snapshot":
            return event.get("rows") or None
    return None


def own_write_findings(row, effects, xid):
    """A SATISFIED read returned what its snapshot held: the one row that the request's own write left.

    `effects` is what the writer holds for the request, observed apart from the client, and `xid` the
    transaction of its write.  A row names its transaction without the epoch."""
    held, released = snapshot_value(row.get("trace"), row["request"]), row.get("value")
    found = []
    if len(effects) != 1:
        found.append(("false-satisfied", f"the writer holds {len(effects)} rows of the request"))
    elif held is None or held != effects[0]["value"]:
        found.append(("false-satisfied", f"the snapshot held {held}, the writer {effects[0]['value']}"))
    elif xid is None or (int(effects[0]["xid"]) - int(xid)) % 2 ** 32:
        found.append(("false-satisfied", f"the row is of transaction {effects[0]['xid']}, the write was {xid}"))
    if released != held:
        found.append(("false-satisfied", f"released {released}, the snapshot held {held}"))
    return found


def write_findings(row, effects):
    """The state of a write agrees with its outcome and with what the writer holds.

    `state` is None for a write that never got a session."""
    if "state" not in row:
        return [("no-state", f"{row['outcome']} without the state of the write")]
    outcome, state = row["outcome"], row["state"]
    found = []
    allowed = ({"COMMITTED"} if outcome in COMMITTED else {"UNKNOWN"} if outcome == "COMMIT_UNKNOWN" else
               UNCOMMITTED | {None})
    if state not in allowed:
        found.append(("state-differs", f"{outcome} with the state {state}"))
    if state == "COMMITTED" and len(effects) != 1 or state in UNCOMMITTED | {None} and effects:
        found.append(("state-untrue", f"{outcome} with the state {state}, and the writer holds {len(effects)} rows"))
    if (outcome == "EXACT") != (row.get("token") is not None):
        found.append(("token-differs", f"{outcome} {'with' if row.get('token') is not None else 'without'} a token"))
    return found
