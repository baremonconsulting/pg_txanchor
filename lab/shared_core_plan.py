"""The cases of the shared-core suite: where a cycle is disturbed, how, and what it has to answer.

An expected write is its outcome, its state and its reason; an expected read its outcome and its
reason.  The driver and the audit each compare every result with this plan.  Whether a result is true
is not in the plan: that, the audit judges from the server logs and from the data."""

from typing import NamedTuple

CALLERS = ("receipt", "application")
# What a write and a read answer that nothing has kept from its end.
EXACT, RELEASED = ("EXACT", "COMMITTED", None), ("SATISFIED", None)

# --- The session of a cycle is replaced and its adapter can tell. ----------------------------------
# Another live connection takes its place, the connection is lost and opened again, or the socket
# below the same connection object is another one.
WAYS = ("another", "reconnected", "same-object")
# An observation point of the client, or None between two requests.
REPLACED_WRITES = {
    "between-requests": (None, ("TOPOLOGY_CHANGED", "NOT_STARTED", "CONNECTION")),
    "before-arm": ("before_arm", ("TOPOLOGY_CHANGED", "NOT_COMMITTED", "CONNECTION")),
    "before-write": ("before_write", ("TOPOLOGY_CHANGED", "NOT_COMMITTED", "CONNECTION")),
    "before-commit": ("before_commit", ("TOPOLOGY_CHANGED", "NOT_COMMITTED", "CONNECTION")),
    "before-take": ("before_take", ("COMMITTED_NO_TOKEN", "COMMITTED", "CONNECTION")),
}
REPLACED_READS = {"between-requests": None, "before-observation": "before_history", "before-snapshot": "pre_snapshot",
                  "in-transaction": "transaction_open", "after-read": "snapshot", "before-release": "before_release"}

# --- The backend behind the connection is another one, and nothing on the connection tells it. -------
def _refused(reason, outcome="TOPOLOGY_CHANGED"):
    return outcome, "NOT_COMMITTED", reason


def _unknown(reason):
    return "COMMIT_UNKNOWN", "UNKNOWN", reason


class Swap(NamedTuple):
    """Before `statement` is delivered, the client's backend is exchanged for one in the state `other`.

    A result is None where the case does not exist for a caller: the receipt table has one row per
    request, and the application profile does not ask for a report."""
    statement: str
    other: str
    application: tuple | None
    receipt: tuple | None
    # The backends are exchanged again before the next statement.
    back: bool = False
    # The statement whose answer does not arrive.
    lost: str | None = None
    options: dict = {}
    # The client of the other backend goes on: it ends the transaction that it finds with COMMIT.
    commits: bool = False
    # The operator replaces the declaration once COMMIT was acknowledged.
    redeclared: bool = False


# The states of the other backend: `fresh` has run no statement and has not loaded the library, `idle`
# has; `quiet` is fresh and keeps its warnings to itself; `open` is in a transaction without effects,
# `busy` in one with a transaction ID and `aborted` in one that failed; `armed` has armed and written
# for another request, `armed-report` too, for a report, and `twin` for the same request; the last two
# have committed that and hold its token.
STATES = ("fresh", "quiet", "idle", "open", "busy", "aborted", "armed", "armed-report", "twin", "armed-result",
          "twin-result")
_MISMATCH = _refused("REQUEST_MISMATCH", "WRITE_FAILED")
_ROLLED_BACK = _refused("ROLLED_BACK", "WRITE_FAILED")
REPORT = dict(delivery="report")
SWAPPED_WRITES = {
    # The whole transaction and its delivery run on the other backend: the result is true.
    "begin-idle": Swap("begin", "idle", EXACT, EXACT),
    "arm-open": Swap("arm", "open", EXACT, EXACT),
    "begin-fresh": Swap("begin", "fresh", *2 * (_refused("LATE_LOAD", "UNSUPPORTED:LATE_LOAD"),)),
    "begin-open": Swap("begin", "open", _refused("FOREIGN_TRANSACTION"), _refused("FOREIGN_TRANSACTION")),
    "arm-fresh": Swap("arm", "fresh", _refused("OUTSIDE_TRANSACTION"), _refused("OUTSIDE_TRANSACTION")),
    "arm-busy": Swap("arm", "busy", *2 * (_refused("ARM_MUST_PRECEDE_EFFECTS",
                                                   "UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS"),)),
    "write-fresh": Swap("write", "fresh", _unknown("OUTSIDE_TRANSACTION"), _unknown("OUTSIDE_TRANSACTION")),
    "write-fresh-once": Swap("write", "fresh", _unknown("OUTSIDE_TRANSACTION"), _unknown("OUTSIDE_TRANSACTION"),
                             back=True),
    "write-busy": Swap("write", "busy", _unknown("NO_TOKEN"), _MISMATCH),
    "write-armed": Swap("write", "armed", _unknown("REQUEST_MISMATCH"), _MISMATCH),
    "write-busy-once": Swap("write", "busy", _refused("NO_TRANSACTION_ID", "WRITE_FAILED"), _MISMATCH, back=True),
    "id-fresh": Swap("transaction_id", "fresh", _refused("OUTSIDE_TRANSACTION"), _refused("OUTSIDE_TRANSACTION")),
    "id-busy": Swap("transaction_id", "busy", _unknown("NO_TOKEN"), _unknown("NO_TOKEN")),
    # COMMIT is acknowledged by a backend that had no transaction: only its warning says so.
    "commit-fresh": Swap("commit", "fresh", _unknown("NO_TRANSACTION"), _unknown("NO_TRANSACTION")),
    "commit-quiet": Swap("commit", "quiet", _unknown("NO_TOKEN"), _unknown("NO_TOKEN")),
    "commit-busy": Swap("commit", "busy", _unknown("NO_TOKEN"), _unknown("NO_TOKEN")),
    # The server acknowledged ROLLBACK, although of another transaction.
    "commit-aborted": Swap("commit", "aborted", _ROLLED_BACK, _ROLLED_BACK),
    "commit-armed": Swap("commit", "armed", _unknown("REQUEST_MISMATCH"), _unknown("REQUEST_MISMATCH")),
    # A new declaration alone would leave a committed write without its token.
    "commit-busy-redeclared": Swap("commit", "busy", _unknown("NO_TOKEN"), _unknown("NO_TOKEN"), redeclared=True),
    "commit-twin": Swap("commit", "twin", _unknown("TOKEN_MISMATCH"), None),
    "take-fresh": Swap("take", "fresh", _unknown("NO_TOKEN"), _unknown("NO_TOKEN")),
    "take-armed": Swap("take", "armed-result", _unknown("REQUEST_MISMATCH"), _unknown("REQUEST_MISMATCH")),
    "take-twin": Swap("take", "twin-result", _unknown("TOKEN_MISMATCH"), None),
    # A report comes with the answer to COMMIT, so no later statement could tell the backends apart.
    "report-arm-open": Swap("arm", "open", None, EXACT, options=REPORT),
    "report-commit-busy": Swap("commit", "busy", None, _unknown("NO_REPORT"), options=REPORT),
    "report-commit-armed": Swap("commit", "armed-report", None, _unknown("NO_REPORT"), options=REPORT),
    "report-commit-redeclared": Swap("commit", "busy", None, _unknown("NO_REPORT"), options=REPORT, redeclared=True),
}
# What the answers alone do not show.  Each of these results is untrue, and only the authenticated
# session of the direct adapter keeps such an exchange away from the cycle.
WITNESSES = {
    # The write ran on its own on the other backend, and its answer was lost.
    "witness-write-lost": Swap("write", "fresh", _refused("CONNECTION_LOST", "WRITE_FAILED"), None, lost="write"),
    # The armed transaction was left open for another client, and that client committed it.
    "witness-other-commits": Swap("transaction_id", "fresh", _refused("OUTSIDE_TRANSACTION"),
                                  _refused("OUTSIDE_TRANSACTION"), commits=True),
    # From the transaction ID on, everything belongs to another transaction of the same request.
    "witness-twin": Swap("transaction_id", "twin", EXACT, None),
    # The same before COMMIT, without the comparison of the transaction ID.
    "witness-twin-without-id": Swap("commit", "twin", EXACT, None, options=dict(read_transaction_id=False)),
    # A backend with a transaction of its own acknowledged COMMIT, and the answer to take_commit_token(),
    # which would have shown that it does not know the armed one, was lost.
    "witness-take-lost": Swap("commit", "busy", *2 * (("COMMITTED_NO_TOKEN", "COMMITTED", "CONNECTION_LOST"),),
                              lost="take"),
}

# The answer to one statement is lost with the connection; the statement itself ran.
LOST_WRITES = {
    "lost-begin": ("begin", _refused("CONNECTION_LOST", "WRITE_FAILED")),
    "lost-arm": ("arm", _refused("CONNECTION_LOST", "WRITE_FAILED")),
    "lost-write": ("write", _refused("CONNECTION_LOST", "WRITE_FAILED")),
    "lost-id": ("transaction_id", _refused("CONNECTION_LOST", "WRITE_FAILED")),
    "lost-commit": ("commit", _unknown("CONNECTION_LOST")),
    "lost-take": ("take", ("COMMITTED_NO_TOKEN", "COMMITTED", "CONNECTION_LOST")),
}

# One statement of a read runs on another backend, and the next one on the leased backend again.
# `skip` counts the statements of the same kind that stay where they are.
MOVED = ("TOPOLOGY_CHANGED", "INCARNATION")
SWAPPED_READS = {
    "role": ("role", 0, MOVED),
    "observation": ("observe", 0, MOVED),
    "begin": ("begin", 0, ("TOPOLOGY_CHANGED", "OUTSIDE_TRANSACTION")),
    "read": ("read", 0, MOVED),
    "release": ("observe", 1, MOVED),
    # The statement has returned on the leased backend; only the end of its transaction is lost.
    "commit": ("commit", 0, RELEASED),
    # The answer of WAIT is no evidence: the observation after it decides.
    "wait": ("wait", 0, RELEASED),
    "wait-elsewhere": ("wait", 0, ("BEHIND", None)),
    "observation-after-wait": ("observe", 1, MOVED),
    "read-elsewhere": ("read", 0, MOVED),
}
# In these cases the other backend belongs to another standby, which has replayed more.
ELSEWHERE = ("wait-elsewhere", "read-elsewhere")
WAITING = ("wait", "wait-elsewhere", "observation-after-wait")

# --- Nothing proves that the backend runs on the node of its target. --------------------------------
UNPROVED = {
    # The target presents another certificate than the declared one.
    "other-certificate": "CONNECTION",
    # The certificate is the declared one, for another name.
    "other-name": "CONNECTION",
    # The declared address leads to another node.
    "moved-address": "CONNECTION",
    # The server offers no TLS.
    "tls-off": "CONNECTION",
    # The connection was made without TLS, to a server that accepts it.
    "tls-skipped": "NODE_EVIDENCE",
}

# --- How the library gets into the backend of a first write. -----------------------------------------
# The number of negotiation statements that the client then needs.  A statement in the extended
# protocol leaves the backend unproved until the next simple one.  The client's own first statement,
# which sets the session, is simple, so the negotiation after it is answered at once.  A driver that
# also negotiates in the extended protocol has to ask twice.
LOADING = {"by-negotiation": 1, "extended-protocol": 1, "extended-negotiation": 2, "session-preload": 1,
           "shared-preload-extended": 1}

# --- Requests that share a session. --------------------------------------------------------------------
REQUESTS = 5
KEPT = ("kept-writes", "kept-reads")
# The workloads whose requests a session of each caller can serve.
SERVED = {"receipt": ("receipt",), "application": ("application", "receipt")}
# What "at once" may take: the answer to a request that is refused without a statement, and the return of an
# interrupted caller.  Neither of them waits for anybody.
AT_ONCE_SECONDS = 1.0
# A session may outlive the close of its client by this much on the server.
LINGER_SECONDS = 0.5

# --- The cycle has decided, and its caller does not have the result yet. --------------------------------
class Stop(NamedTuple):
    """A request stands still and another one asks for its session.

    A read stands in the workload's own check, and a write before the client looks at the deadline for the
    last time.  With `fixed` either stands right after that look, which fixes the result.  With `ends` its
    time ends meanwhile."""
    fixed: bool
    ends: bool
    read: tuple
    write: tuple


STOP_BUDGET = 2.0
STOPPED = {
    "open-result": Stop(False, False, RELEASED, EXACT),
    # The row stays with nobody, and the write is committed all the same.
    "open-result-expired": Stop(False, True, ("TIMEOUT", "DEADLINE"), EXACT),
    # It was decided in time, however late it comes.
    "fixed-result-late": Stop(True, True, RELEASED, EXACT),
}

# --- Readers wait for the only slot of their client. ------------------------------------------------------
QUEUE_LIMITS = dict(read_limit=1, read_queue=3)
# The requests in the order of their arrival, the seconds that each has beyond the reserve of a read, and
# what it gets.  The one of a case waits at the head of the queue.  Its time ends, or its caller is
# interrupted and gets nothing, while the first request gives its slot back.
QUEUED = {"expired-in-queue": (2.0, ("TIMEOUT", "READ_QUEUE")), "interrupted-in-queue": (60.0, None)}
QUEUE_BEHIND = {"next": (60.0, RELEASED), "last": (60.0, RELEASED), "reserve-left": (-0.5, ("TIMEOUT", "RESERVE")),
                "nothing-left": (-1.0, ("TIMEOUT", "DEADLINE")), "one-too-many": (60.0, ("REJECTED", "READ_QUEUE"))}
# These come once all others have gone.  A free slot changes nothing for a read without time.
QUEUE_AFTER = {"free-slot-reserve-left": (-0.5, ("TIMEOUT", "RESERVE")),
               "free-slot-nothing-left": (-1.0, ("TIMEOUT", "DEADLINE")), "free-slot": (60.0, RELEASED)}


def queue(case):
    """Every request of a queue case, in the order of arrival."""
    return {"first": (60.0, RELEASED), case: QUEUED[case], **QUEUE_BEHIND, **QUEUE_AFTER}


# --- Changed roles, users and settings. ---------------------------------------------------------------------
# What a reader may not hold, and what it needs, granted or revoked between two reads of one session.
# The check answers for the current role and what it inherits: a role that the login may only switch to
# is not seen.
SWITCH = "may-switch"
ROLES = {
    "truncate": "UNSUPPORTED:READER_ROLE", "insert-column": "UNSUPPORTED:READER_ROLE",
    "update-column": "UNSUPPORTED:READER_ROLE", "arm": "UNSUPPORTED:READER_ROLE",
    "take": "UNSUPPORTED:READER_ROLE", "no-select": "UNSUPPORTED:PRIVILEGE_MISSING",
    SWITCH: "SATISFIED",
}
# The session runs as another user, which may do nothing, or everything that a write needs.  A read
# compares the users.  A write does not: nothing outside the client can use its session.
ABLE_USER = "txa61_able"
USERS = {"reader-user": ("TOPOLOGY_CHANGED", "SESSION_USER"), "writer-user": ("WRITE_FAILED", "NOT_COMMITTED", "42501"),
         "writer-user-able": EXACT}
# What a login, its database or the environment of the client can set for a session, and what the
# client sends itself in spite of it.
LOGIN_SETTINGS = {"DateStyle": "German", "client_encoding": "LATIN1", "statement_timeout": "1ms"}
READER_SETTINGS = {"default_transaction_isolation": "serializable"}
ENVIRONMENTS = {"other-settings": {}, "other-environment": dict(
    PGDATESTYLE="ISO, DMY", PGCLIENTENCODING="LATIN1", PGTZ="Asia/Kolkata", PGOPTIONS="-c statement_timeout=1ms")}
# A write that waits for a lock until its deadline, for a login whose search path names other
# functions, types and operators first.
HOSTILE, HOSTILE_BUDGET = ("TIMEOUT", "NOT_COMMITTED", "57014"), 2.0
AFTER_CHECKPOINT = 5
# As many writes as the client admits at once, all of them behind a lock when their deadline passes: on
# the table that they write, or on the catalog that already their first statement needs.  Only two of
# their cancels find a place at a time.
EXPIRED, EXPIRED_BUDGET = 30, 4.0
# The state of each of these writes, and what it can name as its reason: the cancel that ended its
# statement, or the connection that the client gave up.  An opening ends before there is either.
EXPIRED_WRITES = {"expired-writes": ("NOT_COMMITTED", {"57014", "CONNECTION_LOST"}),
                  "expired-openings": ("NOT_STARTED", {"DEADLINE"})}

# --- The upstream of a cascading standby is promoted. --------------------------------------------------
# Whether the operator designated the promoted node, whether its history is the designated one, and
# whether it happens before the read or while the read runs.  A read then stands at one of two
# observation points: its coverage is proved and it has read nothing, or it holds its row.
MOMENTS = {"during": "pre_snapshot", "at-release": "before_release"}
TOPOLOGY = {
    "cascade": RELEASED,
    "several-standbys": RELEASED,
    "designated-during": ("TOPOLOGY_CHANGED", "GENERATION"),
    "designated-at-release": ("TOPOLOGY_CHANGED", "GENERATION"),
    "designated-before": RELEASED,
    "designated-after": RELEASED,
    # The node has not replayed the promotion yet and does not know the timeline of the dependency.
    "designated-awaited": RELEASED,
    "undesignated-during": ("HISTORY_UNKNOWN", None),
    "undesignated-at-release": ("HISTORY_UNKNOWN", None),
    "undesignated-before": ("HISTORY_UNKNOWN", None),
    "equal-history-shared": RELEASED,
}
# A promotion that nobody designated, with the history of the designated one: nothing that a token or
# a declaration carries tells the two apart.
EQUAL_HISTORY = "equal-history-lost"

# The writes and the reads that have to succeed: nothing disturbs them.
UNDISTURBED_WRITES = {*(f"load-{name}" for name in LOADING), *(f"kept-{number}" for number in range(REQUESTS)),
                      *(f"after-checkpoint-{number}" for number in range(AFTER_CHECKPOINT)),
                      *ENVIRONMENTS, "with-transaction-id", "without-transaction-id", "writer-user-before",
                      "writer-user-able-before", "writer-user-able", "after-stops"}
UNDISTURBED_READS = {*(f"kept-{number}" for number in range(REQUESTS)), *(f"before-{name}" for name in ROLES),
                     *ENVIRONMENTS, "second-request", "after-stops", "reader-user-before", f"role-{SWITCH}"}


def _exchanged(swaps, caller):
    return {name: getattr(swap, caller) for name, swap in swaps.items() if getattr(swap, caller) is not None}


def write_cases(caller):
    """Every write of the suite for one caller, with what it has to answer."""
    return {**{f"{way}-{boundary}": expected for way in WAYS for boundary, (_, expected) in REPLACED_WRITES.items()},
            **_exchanged(SWAPPED_WRITES, caller), **{name: expected for name, (_, expected) in LOST_WRITES.items()},
            **{name: stop.write for name, stop in STOPPED.items()},
            **dict.fromkeys(UNDISTURBED_WRITES, EXACT), "writer-user": USERS["writer-user"], "hostile-path": HOSTILE}


def witness_cases(caller):
    return _exchanged(WITNESSES, caller)


def read_cases():
    """Every read of the sessions, with what it has to answer: both callers get the same."""
    return {**{f"{way}-{boundary}": ("TOPOLOGY_CHANGED", "CONNECTION") for way in WAYS for boundary in REPLACED_READS},
            **{f"moved-{name}": expected for name, (_, _, expected) in SWAPPED_READS.items()},
            **{name: stop.read for name, stop in STOPPED.items()},
            **{f"role-{name}": (outcome, outcome.partition(":")[2] or None) for name, outcome in ROLES.items()},
            **dict.fromkeys(UNDISTURBED_READS, RELEASED), "reader-user": USERS["reader-user"],
            "lost-read": ("TOPOLOGY_CHANGED", "CONNECTION_LOST")}


def topology_cases(caller):
    """Every read on a cascading standby.  Only the receipt that a write leaves tells the client that a
    node with an equal history does not hold the write."""
    lost = ("HISTORY_UNKNOWN", "RECEIPT_MISMATCH") if caller == "receipt" else RELEASED
    return {**TOPOLOGY, EQUAL_HISTORY: lost}
