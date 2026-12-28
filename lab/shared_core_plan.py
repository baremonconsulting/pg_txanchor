"""The cases of the shared-core suite: where a cycle is disturbed, how, and what it has to answer.

An expected write is its outcome, its state and its reason; an expected read its outcome and its
reason.  The driver compares every result with this plan.  The audit takes only the names from here:
what a result claims, it judges from the server logs and from the data."""

from typing import NamedTuple

CALLERS = ("receipt", "application")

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
EXACT = ("EXACT", "COMMITTED", None)


def _refused(reason, outcome="TOPOLOGY_CHANGED"):
    return outcome, "NOT_COMMITTED", reason


def _unknown(reason):
    return "COMMIT_UNKNOWN", "UNKNOWN", reason


class Swap(NamedTuple):
    """Before `statement` is delivered, the client's backend is exchanged for one in the state `other`."""
    statement: str
    other: str
    application: tuple
    # None: the case does not exist for the receipt table, which has one row per request.
    receipt: tuple | None
    # The backends are exchanged again before the next statement.
    back: bool = False
    # The answer to the statement does not arrive.
    lost: bool = False
    options: dict = {}
    # The client of the other backend goes on: it ends the transaction that it finds with COMMIT.
    commits: bool = False


# The states of the other backend: `fresh` has run no statement and has not loaded the library, `idle`
# has; `quiet` is fresh and keeps its warnings to itself; `open` is in a transaction without effects
# and `busy` in one with a transaction ID; `armed` has armed and written for another request, `twin`
# for the same one; the last two have committed that and hold its token.
STATES = ("fresh", "quiet", "idle", "open", "busy", "armed", "twin", "armed-result", "twin-result")
_MISMATCH = _refused("REQUEST_MISMATCH", "WRITE_FAILED")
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
    "commit-armed": Swap("commit", "armed", _unknown("REQUEST_MISMATCH"), _unknown("REQUEST_MISMATCH")),
    "commit-twin": Swap("commit", "twin", _unknown("TOKEN_MISMATCH"), None),
    "take-fresh": Swap("take", "fresh", _unknown("NO_TOKEN"), _unknown("NO_TOKEN")),
    "take-armed": Swap("take", "armed-result", _unknown("REQUEST_MISMATCH"), _unknown("REQUEST_MISMATCH")),
    "take-twin": Swap("take", "twin-result", _unknown("TOKEN_MISMATCH"), None),
}
# What the answers alone do not show.  Each of these results is untrue, and only the authenticated
# session of the direct adapter keeps such an exchange away from the cycle.
WITNESSES = {
    # The write ran on its own on the other backend, and its answer was lost.
    "witness-write-lost": Swap("write", "fresh", _refused("CONNECTION_LOST", "WRITE_FAILED"), None, lost=True),
    # The armed transaction was left open for another client, and that client committed it.
    "witness-other-commits": Swap("transaction_id", "fresh", _refused("OUTSIDE_TRANSACTION"),
                                  _refused("OUTSIDE_TRANSACTION"), commits=True),
    # From the transaction ID on, everything belongs to another transaction of the same request.
    "witness-twin": Swap("transaction_id", "twin", EXACT, None),
    # The same before COMMIT, without the comparison of the transaction ID.
    "witness-twin-without-id": Swap("commit", "twin", EXACT, None, options=dict(read_transaction_id=False)),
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
    "commit": ("commit", 0, ("SATISFIED", None)),
    # The answer of WAIT is no evidence: the observation after it decides.
    "wait": ("wait", 0, ("SATISFIED", None)),
    "wait-elsewhere": ("wait", 0, ("BEHIND", None)),
    "read-elsewhere": ("read", 0, MOVED),
}
# In these cases the other backend belongs to another standby, which has replayed more.
ELSEWHERE = ("wait-elsewhere", "read-elsewhere")
WAITING = ("wait", "wait-elsewhere")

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
# What a reader may not hold, and what it needs, granted or revoked between two reads of one session.
ROLES = {
    "truncate": "UNSUPPORTED:READER_ROLE", "insert-column": "UNSUPPORTED:READER_ROLE",
    "update-column": "UNSUPPORTED:READER_ROLE", "arm": "UNSUPPORTED:READER_ROLE",
    "take": "UNSUPPORTED:READER_ROLE", "no-select": "UNSUPPORTED:PRIVILEGE_MISSING",
}
USERS = {"reader-user": ("TOPOLOGY_CHANGED", "SESSION_USER"), "writer-user": ("WRITE_FAILED", "NOT_COMMITTED", "42501")}
# A write that waits for a lock until its deadline, for a login whose search path names other
# functions, types and operators first.
HOSTILE, HOSTILE_BUDGET = ("TIMEOUT", "NOT_COMMITTED", "57014"), 1.0
AFTER_CHECKPOINT = 5

# --- The upstream of a cascading standby is promoted. --------------------------------------------------
# Whether the operator designated the promoted node, whether its history is the designated one, and
# whether it happens before the read or while the read runs.  A read then stands at one of two
# observation points: its coverage is proved and it has read nothing, or it holds its row.
MOMENTS = {"during": "pre_snapshot", "at-release": "before_release"}
TOPOLOGY = {
    "cascade": ("SATISFIED", None),
    "several-standbys": ("SATISFIED", None),
    "designated-during": ("TOPOLOGY_CHANGED", "GENERATION"),
    "designated-at-release": ("TOPOLOGY_CHANGED", "GENERATION"),
    "designated-before": ("SATISFIED", None),
    "designated-after": ("SATISFIED", None),
    "undesignated-during": ("HISTORY_UNKNOWN", None),
    "undesignated-at-release": ("HISTORY_UNKNOWN", None),
    "undesignated-before": ("HISTORY_UNKNOWN", None),
    "equal-history-shared": ("SATISFIED", None),
}
# A promotion that nobody designated, with the history of the designated one: nothing that a token or
# a declaration carries tells the two apart.
EQUAL_HISTORY = "equal-history-lost"

# The writes and the reads that have to succeed: nothing disturbs them.
UNDISTURBED_WRITES = {*(f"load-{name}" for name in LOADING), *(f"kept-{number}" for number in range(REQUESTS)),
                      *(f"after-checkpoint-{number}" for number in range(AFTER_CHECKPOINT)),
                      "with-transaction-id", "without-transaction-id", "writer-user-before"}
UNDISTURBED_READS = {*(f"kept-{number}" for number in range(REQUESTS)), *(f"before-{name}" for name in ROLES),
                     "second-request", "reader-user-before"}


def write_cases(caller):
    """The names of all writes of the suite for one caller."""
    swaps = [name for name, swap in SWAPPED_WRITES.items() if getattr(swap, caller) is not None]
    return {*(f"{way}-{boundary}" for way in WAYS for boundary in REPLACED_WRITES), *swaps, *LOST_WRITES,
            *UNDISTURBED_WRITES, "writer-user", "hostile-path"}


def witness_cases(caller):
    return {name for name, swap in WITNESSES.items() if getattr(swap, caller) is not None}


def read_cases():
    return {*(f"replaced-{boundary}" for boundary in REPLACED_READS), *(f"moved-{name}" for name in SWAPPED_READS),
            *UNDISTURBED_READS, *(f"role-{name}" for name in ROLES), "lost-read", "reader-user"}
