#!/usr/bin/env python3
"""Audit the shared-core suite from the server logs, the rows and the WAL records.

The plan gives the audit the cases, what each of them disturbs and what it has to answer.  A case that
answered otherwise does not show what it is there for, which is a finding.  Whether a result is true,
the audit judges without the plan and without the client: it reads which backend ran which statement
from the logs of the servers, and what is committed from the rows that are there once no backend of
the case is left.  Two things no server can tell, and the audit takes them from the client: what its gate
and its counters say about a queue, and the times.

A write that returned a token has to have run as one transaction on one backend, from BEGIN to the
delivery of that token, and the row, its transaction and the decoded COMMIT record have to be the ones
that the token names.  Every write has to report the one state that the logged statements of its cycle
give it: NOT_STARTED without BEGIN, NOT_COMMITTED without COMMIT, COMMITTED after a COMMIT that ended
the armed transaction, and UNKNOWN where the answer to COMMIT was lost or where a statement ran on a
backend that cannot answer for that transaction.  The state also has to be true: NOT_STARTED and
NOT_COMMITTED mean that no row of the request exists, COMMITTED means that one does, and UNKNOWN
claims nothing; the report says what was true.  The rows also have to follow from the logged
statements, so that an observation which missed a row does not pass as a proof.

A read that returned a row has to have run its role statement, every observation and the registered
read on the leased backend, the read inside its own READ ONLY transaction and an observation after it.
The row has to be the one that the write of its dependency left.  The designated writer holds that
write in every case, so no read may answer DIVERGED.

Each case also has to be what its name says: the statement that was moved to another backend ran
there, a replacement was made at its boundary and nothing was sent to the new backend, an endpoint
without proof was reached and received no statement.

A request owns its session until its result is fixed.  The driver stops a request between the last step of
its cycle and its result, and every other request of that time has to be refused before its first statement.
The result has to say what the last look at the deadline found, however late the caller got it.  Readers
that wait for the only slot of a client have to be served one after another in the order of their arrival,
none of them at or after the end of its time, and each slot has to come back exactly once: so says the
gate of the client.  The servers have to agree: they let in the readers that were served and nobody else,
each of them after the last statement of the one before it, and at most half a second after such a reader
had its session no other session of that login was left.

Some disturbances are invisible in the answers of the servers.  The plan names them as witnesses: only
the authenticated session of the direct adapter keeps them away from the cycle.  They are reported
apart, and a witness that no longer shows its limitation is a finding.  So is any refusal that only
the workload's own check made, except for the one witness of an undesignated promotion.
"""

import argparse
import hashlib
import re
from collections import Counter, defaultdict
from functools import partial
from pathlib import Path
from typing import NamedTuple

import shared_core_plan as plan
from audit_application_profile import need
from audit_core import (
    UNTRACED, own_write_findings, read_findings, record_findings, token_parts, write_findings,
)
from audit_lineage import audit_command, check, read_json, required_bytes, rows
from record_verification import VERIFIED
from statement_log import entries, statement

LOW_XID = 0xFFFFFFFF
# How the statements on the connection of a client begin.  The group is what the statement names: a
# request, the key of a row or a token.
STATEMENTS = tuple((kind, re.compile(pattern)) for kind, pattern in (
    ("settings", r"SELECT pg_catalog\.set_config\(.*\)()"),
    ("negotiation", r"WITH answer AS MATERIALIZED \(SELECT txanchor\.negotiate\(\) AS document\) SELECT .*()"),
    ("repeat", r"SELECT 1()"),
    ("identity", r"SELECT txanchor\.negotiate\(\), system_identifier, .* FROM txanchor\.validate\(NULL::.*\)()"),
    ("observation", r"SELECT txanchor\.negotiate\(\), system_identifier, .* FROM txanchor\.validate\('([^']*)'::.*\)"),
    ("role", r"SELECT txanchor\.negotiate\(\), session_user::pg_catalog\.text, current_user::pg_catalog\.text, .*()"),
    ("wait", r"WAIT FOR LSN .*()"),
    ("read-begin", r"BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY()"),
    ("read", r"WITH selected AS MATERIALIZED \( SELECT .* WHERE request_id OPERATOR\(pg_catalog\.=\) "
             r"ANY \(ARRAY\['([^']*)'\]\) .*"),
    ("read", r"WITH selected AS MATERIALIZED \( SELECT .* WHERE id OPERATOR\(pg_catalog\.=\) ([0-9]+) .*"),
    ("begin", r"BEGIN()"),
    ("arm", r"SELECT txanchor\.arm\('([^']*)'(?:, 'report')?\)"),
    ("write", r"SELECT txanchor\.capture_write\('([^']*)', .*\)"),
    ("write", r"INSERT INTO txa23\.orders ?\(id, value\) VALUES \(([0-9]+), [0-9]+\).*"),
    ("transaction-id", r"SELECT pg_catalog\.pg_current_xact_id_if_assigned\(\)()"),
    ("commit", r"COMMIT()"),
    ("take", r"SELECT txanchor\.take_commit_token\('([^']*)'\)"),
    # What only the driver sends, as another client.
    ("transaction-id-assigned", r"SELECT pg_catalog\.pg_current_xact_id\(\)()"),
    ("quiet", r"SET client_min_messages = error()"),
    ("failing", r"SELECT 1/0()"),
))
NEGOTIATION = "txanchor.negotiate() AS document"
CANCEL = re.compile(r"SELECT pg_catalog\.pg_cancel_backend\(pid\) FROM pg_catalog\.pg_stat_activity "
                    r"WHERE pid OPERATOR\(pg_catalog\.=\) ([0-9]+) AND .*")
# How the server ends the statement of a client that asks for it, and of one that is gone.
CANCELLED, LOST = "canceling statement due to user request", "connection to client lost"
WRITE_CHAIN = ("begin", "arm", "write", "transaction-id", "commit", "take")
READ_CHAIN = ("role", "observation", "read-begin", "read", "commit", "observation")
# The statement of a cycle that a boundary follows: the last one that the replaced backend ran.
LAST_WRITE = {"between-requests": None, "before-arm": "begin", "before-write": "arm",
              "before-commit": "transaction-id", "before-take": "commit"}
LAST_READ = {"between-requests": None, "before-observation": "role", "before-snapshot": "observation",
             "in-transaction": "read-begin", "after-read": "read", "before-release": "commit"}
# The statement that the plan names, as the audit names it.
MOVED = {"transaction_id": "transaction-id", "observe": "observation"}
# The answers of a backend that say which backend it is.  The others decide nothing.
DECIDING = {"role", "observation", "read"}
OPENING = {"settings", "negotiation", "repeat", "identity"}
# The node that the endpoint of an unproved target leads to, where it is not the target.
REACHED = {"moved-address": "second"}
# How long a client may stay after its deadline, as in the deadline suite.
RETURN_SECONDS = 1.25
# The requests that the plan ends by their deadline.
TIMED = {"hostile-path", *(name for name, stop in plan.STOPPED.items() if stop.ends and not stop.fixed)}
# How long the server may need after that to end the statements of closed connections: it looks for the
# client of a running statement twice a second.
GONE_SECONDS = 2.0


class Logged(NamedTuple):
    node: str
    backend: int
    kind: str | None
    names: str
    text: str
    # It was logged between the call of the write and its answer.
    cycle: bool
    failed: bool = False


class Connection(NamedTuple):
    node: str
    backend: int
    message: str
    # How many statements the case had logged by then.
    before: int


class Case:
    """One row of the evidence, with what the servers logged while its case ran."""

    def __init__(self, logs, row):
        self.row, self.found = row, []
        self.statements, self.extended, self.connections, self.errors = [], [], [], []
        for node, (begin, end) in row["logs"].items():
            first, last = row.get("cycle", {}).get(node, (begin, begin))
            need(0 <= begin <= first <= last <= end <= len(logs[node]),
                 f"{row['case']}: the log of {node} is incomplete")
            latest = {}
            for start, stop, cycle in ((begin, first, False), (first, last, True), (last, end, False)):
                self._read(node, logs[node][start:stop].decode("utf-8"), cycle, latest)

    def _read(self, node, text, cycle, last):
        for backend, severity, message in entries(text):
            sql = statement(severity, message)
            if sql is not None:
                kind, names = next(((kind, match[1]) for kind, pattern in STATEMENTS
                                    if (match := pattern.fullmatch(sql))), (None, ""))
                last[backend] = len(self.statements)
                self.statements.append(Logged(node, backend, kind, names, sql, cycle))
            elif severity in ("ERROR", "FATAL"):
                self.errors.append((backend, message))
                if severity == "ERROR" and backend in last:
                    self.statements[last[backend]] = self.statements[last[backend]]._replace(failed=True)
            elif message.startswith("execute <unnamed>: "):
                self.extended.append((backend, message))
            elif message.startswith("connection "):
                self.connections.append(Connection(node, backend, message, len(self.statements)))

    def report(self, code, detail):
        self.found.append((code, detail))

    def require(self, condition, code, detail):
        if not condition:
            self.report(code, detail)

    def of(self, backend):
        return [item for item in self.statements if item.backend == backend]

    def kinds(self, backend):
        """The statements of the cycle on one backend, without those that opened the session."""
        return [item.kind for item in self.of(backend) if item.kind not in OPENING]

    def elsewhere(self):
        """What ran on the other backends of the case, whoever sent it."""
        return [item for item in self.statements if item.backend in self.row["others"]]

    def second_requests(self, judge):
        """What other requests got on the session: each was refused at once, before its first statement."""
        busy, second = ("UNSUPPORTED", "LEASE_BUSY", None, None), self.row["second"]
        answers = [tuple(answer[name] for name in ("outcome", "reason", "core", "incarnation")) for answer in second]
        # Without a stop the driver asked once.  It asks for each workload that the session can serve.
        asked, seconds = len(self.row.get("asked", [None])), self.row["second_seconds"]
        self.require(asked > 0 and answers == [busy] * asked * len(plan.SERVED[self.row["caller"]]) and
                     asked == len(seconds) and max(seconds) <= plan.AT_ONCE_SECONDS, "second-request",
                     f"{answers} after {seconds} s")
        for answer in second:
            for code, detail in judge(answer, []):
                self.report(code, f"the second request: {detail}")

    def recognised(self, home):
        """Every statement on the backends of the case is known, and no other backend served the request."""
        row = self.row
        names = {str(row["key"]), row["request"], row["token"]} - {None}
        for item in self.statements:
            if item.backend in (row["leased"], *row["others"]):
                self.require(item.kind is not None, "unknown-statement", item.text)
            else:
                self.require(item.names not in names, "unknown-backend", f"backend {item.backend} ran {item.text}")
            if item.backend == row["leased"]:
                self.require(item.node == home, "unknown-backend", f"the leased backend is on {item.node}")
        # The lease refuses a session that was replaced between two requests, before a cycle begins.  In
        # every other case a cycle ran.
        self.require((row["core"] is None) == row["case"].endswith("-between-requests"), "no-decision",
                     f"{row['outcome']} with the decision {row['core']} of the cycle")


# --- transactions ----------------------------------------------------------------------------------------


class Block:
    """One transaction block of a backend, as the logged statements describe it."""

    def __init__(self):
        self.armed, self.writes, self.failed = None, 0, False


def controlled(item):
    """The write of the extension takes effect only in a transaction that is armed for its request.
    Outside a block every other write commits on its own."""
    return "capture_write" in item.text


def placed(statements, request, key):
    """Each statement with the transaction block in which it ran, or None outside of one.  BEGIN is part
    of the block that it opens, and COMMIT of the one that it ends."""
    blocks, found = {}, []
    for item in statements:
        block = blocks.get(item.backend)
        if item.kind in ("begin", "read-begin"):
            block = blocks.setdefault(item.backend, Block())
        elif item.kind == "commit":
            blocks.pop(item.backend, None)
        elif item.kind == "arm" and block is not None and not item.failed:
            block.armed = item.names
        elif item.kind == "write" and item.names == str(key) and block is not None and not item.failed:
            block.writes += not controlled(item) or block.armed == request
        if block is not None and item.failed:
            block.failed = True
        found.append((item, block))
    return found


def committed_writes(statements, request, key):
    """How many writes of the request the logged statements commit."""
    committed = 0
    for item, block in placed(statements, request, key):
        if item.kind == "commit" and block is not None and not block.failed:
            committed += block.writes
        elif item.kind == "write" and item.names == str(key) and block is None and not item.failed:
            committed += not controlled(item)
    return committed


# --- writes ----------------------------------------------------------------------------------------------


def logged_state(case):
    """The state that the statements of the cycle give the write.

    An acknowledged ROLLBACK is NOT_COMMITTED by the letter of the contract.  Any other answer to COMMIT
    is one about the write only where it ended the transaction that was armed for the request and that
    holds its write, and where the token was then asked for on the same backend."""
    row, ran = case.row, {}
    for item, block in placed(case.statements, row["request"], row["key"]):
        if item.cycle and item.kind in WRITE_CHAIN and item.backend in (row["leased"], *row["others"]):
            case.require(item.kind not in ran, "broken-chain", f"the cycle ran {item.kind} twice")
            ran[item.kind] = item, block
    if "begin" not in ran:
        return "NOT_STARTED"
    (write, inside), (commit, ended), (take, _) = (ran.get(kind, (None, None)) for kind in ("write", "commit", "take"))
    if write is not None and inside is None and not write.failed:
        return "UNKNOWN"
    if commit is None:
        return "NOT_COMMITTED"
    lost = plan.LOST_WRITES.get(row["case"], (None,))[0] == "commit"
    if lost or ended is None:
        return "UNKNOWN"
    if ended.failed:
        return "NOT_COMMITTED"
    foreign = (ended.armed, ended.writes) != (row["request"], 1)
    return "UNKNOWN" if foreign or take is not None and take.backend != commit.backend else "COMMITTED"


def exact_chain(case):
    """The token belongs to one transaction, which one backend ran from its BEGIN to the delivery.  A
    report is delivered with the answer to COMMIT, and take_commit_token() by a statement after it."""
    row, options = case.row, OPTIONS.get(case.row["case"], {})
    report = options.get("delivery") == "report"
    chain = [kind for kind in WRITE_CHAIN if not (kind == "take" and report or kind == "transaction-id" and
                                                  options.get("read_transaction_id") is False)]
    named = dict(arm=row["request"], write=str(row["key"]), take=row["request"])
    deliveries = {item.backend for item in case.statements if item.kind == chain[-1] and item.names ==
                  named.get(chain[-1], "") and item.backend in (row["leased"], *row["others"])}
    if len(deliveries) != 1:
        return case.report("broken-chain", f"the token was asked for on {len(deliveries)} backends")
    own = [item for item in case.of(deliveries.pop()) if item.kind not in OPENING]
    while own[-1].kind != chain[-1]:
        own.pop()
    tail = own[-len(chain):]
    case.require([item.kind for item in tail] == chain and not any(item.failed for item in tail) and
                 all(item.names == named.get(item.kind, "") for item in tail) and
                 ("'report'" in tail[1].text) == report and not (report and any(
                     item.kind == "take" for item in case.statements)),
                 "broken-chain", f"the delivering backend ran {[(item.kind, item.names) for item in own]}")


def token_record(case):
    """The COMMIT record at the token's position, its transaction and the row are one write."""
    row, commit = case.row, case.row.get("commit")
    if commit is None:
        return case.report("no-record", "the COMMIT record of the token was not decoded")
    decoded = commit["observed"] or dict(start=None, end=None, commit_time_us=None)
    for code, detail in record_findings(row["token"], decoded["start"], decoded["end"]):
        case.report(code, detail)
    case.require(decoded["commit_time_us"] is None or token_parts(row["token"])[9] == str(decoded["commit_time_us"]),
                 "other-record", f"{row['token']} is of another moment than {decoded}")
    case.require(commit["outcome"] == VERIFIED and commit["status"] == "committed" and
                 commit["request"] == row["request"] and row["token"].endswith(f":{row['request']}"),
                 "untrue-token", f"{commit}")
    case.require(len(row["effects"]) == 1 and
                 (int(row["effects"][0]["xid"]) - commit["xid"]) & LOW_XID == 0,
                 "untrue-token", f"the token names transaction {commit['xid']}, the rows are {row['effects']}")


def disturbed_write(case):
    """What the case did to the session, seen from the servers."""
    row, name = case.row, case.row["case"]
    own, moved = case.kinds(row["leased"]), case.elsewhere()
    if name in REPLACEMENTS:
        case.require(row["replaced"] and row["token"] is None, "replacement", "a replaced session returned a token")
        case.require(not moved, "replacement", f"the replacing backend ran {[item.text for item in moved]}")
        last = [kind for kind in own if kind != "role"][-1:]
        case.require(last == [kind for kind in [LAST_WRITE[REPLACEMENTS[name]]] if kind], "other-case",
                     f"the last statement on the replaced backend was {last}")
    elif name in SWAPS:
        swap = SWAPS[name]
        kind = MOVED.get(swap.statement, swap.statement)
        case.require(kind not in own, "other-case", f"{kind} ran on the leased backend")
        case.require(any(item.kind == kind for item in moved), "other-case", f"{kind} did not run elsewhere")
        case.require(swap.lost is None or moved[-1:] and moved[-1].kind == swap.lost, "other-case",
                     f"the last statement elsewhere was {moved[-1:]}")
        case.require(row.get("redeclared", False) == swap.redeclared, "other-case", "when the declaration was replaced")
    elif name in plan.LOST_WRITES:
        kind = MOVED.get(plan.LOST_WRITES[name][0], plan.LOST_WRITES[name][0])
        case.require(own[-1:] == [kind] and not moved, "other-case", f"the last statement was {own[-1:]}")
        case.require(row["token"] is None, "other-case", "the lost answer was not needed")
    elif name.startswith("load-"):
        loading = name.removeprefix("load-")
        negotiations = [item.kind for item in case.of(row["leased"])].count("negotiation") + sum(
            NEGOTIATION in message for _, message in case.extended)
        case.require(negotiations == plan.LOADING[loading], "other-case", f"{negotiations} negotiations")
        case.require(row["first_block"] == ("ARMED" if "preload" in loading else "UNSUPPORTED:LATE_LOAD"),
                     "other-case", f"a first transaction block answered {row['first_block']}")
        case.require(("extended" in loading) == any(backend == row["leased"] for backend, _ in case.extended),
                     "other-case", "the protocol of the first statement")
    elif name == "hostile-path":
        cancels = [match for item in case.statements if (match := CANCEL.fullmatch(item.text))]
        case.require([int(match[1]) for match in cancels] == [row["leased"]], "other-case",
                     f"{len(cancels)} cancel statements")
        case.require((row["leased"], CANCELLED) in case.errors, "other-case",
                     "the server did not cancel the statement")
        case.require("search_path=hostile, pg_catalog" in row["login"], "other-case", f"login {row['login']}")
        case.require(row["seconds"] <= plan.HOSTILE_BUDGET + RETURN_SECONDS, "late", f"{row['seconds']} s")
    elif name == "writer-user":
        case.require(any(backend == row["leased"] and message.startswith("permission denied")
                         for backend, message in case.errors), "other-case", "the server refused nothing")
    elif name == "writer-user-able":
        case.require(row["user"] == plan.ABLE_USER, "other-case", f"the session ran as {row['user']}")
    elif name in plan.STOPPED:
        stopped(case, [kind for kind in own if kind != "role"] == list(WRITE_CHAIN))
        case.second_requests(partial(write_findings, effects=row["another_effects"], state="NOT_STARTED",
                                     early={"UNSUPPORTED:LEASE_BUSY"}))
    elif name in plan.ENVIRONMENTS:
        other_settings(case, plan.LOGIN_SETTINGS)


def stopped(case, whole):
    """The request stood still between its cycle and its result, on the planned side of its last look at the
    deadline, and the result says what that look found."""
    row, planned, budget = case.row, plan.STOPPED[case.row["case"]], plan.STOP_BUDGET
    case.require(whole, "other-case", f"the leased backend ran {case.kinds(row['leased'])}")
    (looked, ended), (begun, over) = row["looks"][-1], row["stopped"] or (None, None)
    case.require(row["in_time"] is (not ended) and ended == (looked >= budget), "in-time-untrue",
                 f"in time: {row['in_time']}, the last look after {looked} s of {budget} found {ended}")
    case.require(begun is not None and row["steps"] == len(row["trace"]) and
                 (looked <= begun if planned.fixed else over <= looked) and
                 [begun, *row["asked"], over] == sorted([begun, *row["asked"], over]) and
                 all((moment >= budget) == planned.ends for moment in (row["asked"][-1], over, row["returned"])),
                 "other-case", f"it stood still at {row['stopped']} after {row['steps']} of {len(row['trace'])} steps, "
                 f"others asked at {row['asked']}, it looked at its deadline at {looked} and returned at "
                 f"{row['returned']}")


def other_settings(case, settings):
    """The login and the environment of the client had settings that the client does not want."""
    row = case.row
    missing = {f"{name}={value}" for name, value in settings.items()} - set(row["login"])
    case.require(not missing and row["environment"] == plan.ENVIRONMENTS[row["case"]], "other-case",
                 f"without {sorted(missing)}, environment {row['environment']}")


def not_served(case, replacements):
    """How the client refuses this case before its cycle: only a session that lost its connection between
    two requests is refused so."""
    between = replacements.get(case.row["case"]) == "between-requests"
    return {"TOPOLOGY_CHANGED:CONNECTION"} if between else set()


def same_process(case):
    """The process of the result began when another connection saw the leased one begin."""
    row, incarnation = case.row, case.row["incarnation"]
    case.require(not incarnation or incarnation.get("started_us") == row["leased_since"], "other-backend",
                 f"a result of {incarnation}, the leased process began at {row['leased_since']}")


def audit_write(case, lineages):
    """Judge one write; the answer says whether its claims are true."""
    row = case.row
    case.recognised("writer")
    same_process(case)
    for code, detail in write_findings(row, row["trace"], row["effects"], state=logged_state(case),
                                       backend=row["leased"], timed=row["case"] in TIMED,
                                       early=not_served(case, REPLACEMENTS)):
        case.report(code, detail)
    committed = committed_writes(case.statements, row["request"], row["key"])
    case.require(committed == len(row["effects"]), "log-and-rows",
                 f"the logged statements commit {committed} writes, the writer holds {row['effects']}")
    if row["token"] is not None:
        exact_chain(case)
        token_record(case)
        declared = lineages.get(row["token"].split(":")[5])
        case.require(declared is not None and row.get("lineage") == declared, "other-lineage",
                     f"the token came with {row.get('lineage')}, the operator declared {lineages}")
    disturbed_write(case)


REPLACEMENTS = {f"{way}-{boundary}": boundary for way in plan.WAYS for boundary in plan.REPLACED_WRITES}
SWAPS = {**plan.SWAPPED_WRITES, **plan.WITNESSES}
# How a case asks for its write, where that changes the statements of the cycle.
OPTIONS = {"without-transaction-id": dict(read_transaction_id=False),
           **{name: swap.options for name, swap in SWAPS.items()}}

# --- reads -----------------------------------------------------------------------------------------------


def released_chain(case):
    """What a released row rests on ran on the leased backend, in the order of the contract."""
    row = case.row
    own = [item for item in case.of(row["leased"]) if item.kind not in OPENING]
    kinds = [item.kind for item in own]
    case.require(not any(item.failed for item in own), "broken-chain", "a statement of the read failed")
    if kinds.count("read") != 1:
        return case.report("broken-chain", f"the leased backend ran {kinds}")
    place = kinds.index("read")
    # The coverage that the snapshot follows is the last thing observed, also after a wait.
    case.require(kinds[0] == "role" and kinds.count("role") == 1 and
                 kinds[1:place][-2:] == ["observation", "read-begin"] and kinds[-1] == "observation",
                 "broken-chain", f"the leased backend ran {kinds}")
    case.require(own[place].names == str(row["key"]), "broken-chain", f"the read was for {own[place].names}")
    case.require(all(item.names == row["token"] for item in own if item.kind == "observation"), "broken-chain",
                 "an observation of another dependency")


def audit_read(case, home, effects):
    """Judge one read against the row that the write of its dependency left."""
    row = case.row
    case.recognised(home)
    same_process(case)
    for code, detail in read_findings(row, row["trace"], backend=row["leased"], timed=row["case"] in TIMED,
                                      early=not_served(case, REPLACED_READS)):
        case.report(code, detail)
    case.require("DIVERGED" not in (row["outcome"], row["core"]), "false-diverged",
                 "the designated writer holds the write of the dependency")
    foreign = sorted({item.kind for item in case.elsewhere()} & DECIDING)
    case.require(not foreign or row["outcome"] == "TOPOLOGY_CHANGED", "foreign-answer",
                 f"{row['outcome']} although {foreign} ran on another backend")
    if row["outcome"] == "SATISFIED":
        released_chain(case)
        for code, detail in own_write_findings(row, row["trace"], effects, row["xid"]):
            case.report(code, detail)


REPLACED_READS = {f"{way}-{boundary}": boundary for way in plan.WAYS for boundary in plan.REPLACED_READS}


def disturbed_read(case):
    row, name = case.row, case.row["case"]
    own, moved = case.kinds(row["leased"]), case.elsewhere()
    if name in REPLACED_READS:
        case.require(row["replaced"] and row["outcome"] != "SATISFIED", "replacement",
                     "a replaced session released a row")
        case.require(not moved, "replacement", f"the replacing backend ran {[item.text for item in moved]}")
        last = LAST_READ[REPLACED_READS[name]]
        case.require(own[-1:] == ([last] if last else []), "other-case", f"the last statement was {own[-1:]}")
    elif name.startswith("moved-"):
        statement_name, skip, _ = plan.SWAPPED_READS[name.removeprefix("moved-")]
        kind = {"begin": "read-begin"}.get(statement_name, MOVED.get(statement_name, statement_name))
        case.require([item.kind for item in moved] == [kind] and own.count(kind) == skip, "other-case",
                     f"elsewhere ran {[item.kind for item in moved]}, on the leased backend {own}")
    elif name == "lost-read":
        case.require(own[-1:] == ["read"] and row["outcome"] != "SATISFIED", "other-case", f"{own}")
    elif name == "second-request" or name in plan.STOPPED:
        case.second_requests(partial(read_findings, early={"UNSUPPORTED:LEASE_BUSY"}))
        if name in plan.STOPPED:
            stopped(case, own == list(READ_CHAIN))
        else:
            case.require(own == list(READ_CHAIN), "second-request", f"the leased backend ran {own}")
    elif name == f"role-{plan.SWITCH}":
        case.require(row["membership"] == dict(switch=True, inherit=False), "other-case", f"{row['membership']}")
    elif name == "reader-user" or name.startswith("role-"):
        case.require(own == ["role"] and row["outcome"] != "SATISFIED", "refused-role", f"the session ran {own}")
    elif name in plan.ENVIRONMENTS:
        other_settings(case, {**plan.LOGIN_SETTINGS, **plan.READER_SETTINGS})


# --- the reader queue ------------------------------------------------------------------------------------

# What each entry in the log of the gate changes: how many readers hold a slot, and how many wait.
GATE = dict(admit=(1, 0), enqueue=(0, 1), late=(0, 0), reject=(0, 0), expire=(0, -1), withdraw=(0, -1),
            handoff=(0, -1), leave=(-1, 0))
# What the client counts for each answer.  A request without one was interrupted.
COUNTED = {plan.RELEASED: "admitted", ("TIMEOUT", "READ_QUEUE"): "expired", ("TIMEOUT", "RESERVE"): "late",
           ("TIMEOUT", "DEADLINE"): "late", ("REJECTED", "READ_QUEUE"): "rejected"}


def gate_logs(name):
    """What the gate may have logged in a queue case: each entry with its request and the one whose slot it got.

    The request at the head of the queue ends while the first one gives its slot back.  An expired one is out
    of the queue before the slot passes on.  An interrupted one may have got the slot already, and then it
    passes it on itself."""
    out = "withdraw" if plan.QUEUED[name][1] is None else "expire"
    ways = [[(out, name, None), ("handoff", "next", "first")]]
    if out == "withdraw":
        ways.append([("handoff", name, "first"), ("handoff", "next", name)])
    return [[("admit", "first", None), *(("enqueue", waiting, None) for waiting in (name, "next", "last")),
             ("late", "reserve-left", None), ("late", "nothing-left", None), ("reject", "one-too-many", None), *way,
             ("handoff", "last", "next"), ("leave", "last", None), ("late", "free-slot-reserve-left", None),
             ("late", "free-slot-nothing-left", None), ("admit", "free-slot", None), ("leave", "free-slot", None)]
            for way in ways]


def audit_gate(case, reads):
    """The gate served the requests in their order, and nobody at or after the end of its time.  Each slot
    passed on once, whoever got it was told before its time ended, and no refusal waited for one."""
    row, holds, found, own = case.row, (0, 0), [], defaultdict(list)
    # The gate numbers the requests as they arrive.
    numbers = dict(enumerate(reads, 1))
    for event in row["events"]:
        kind, request, released = event["event"], *(numbers.get(event.get(name)) for name in ("request", "released"))
        holds = tuple(map(sum, zip(holds, GATE.get(kind, (0, 0)))))
        case.require((event["active"], event["queued"]) == holds, "gate-log", f"{event} leaves {holds}")
        found.append((kind, request, released))
        for name in (request, released):
            own[name].append(event["t"])
        latest = reads[request]["latest"] if request in reads else event["t"]
        if kind in ("admit", "enqueue", "handoff"):
            case.require(event["t"] < latest, "expired-admission", f"{request} at {event['t']}, its time was {latest}")
        elif kind in ("expire", "late"):
            case.require(event["t"] >= latest, "early-refusal", f"{request} at {event['t']}, its time was {latest}")
    times = [event["t"] for event in row["events"]]
    case.require(found in gate_logs(row["case"]) and times == sorted(times), "gate-log", f"the gate logged {found}")
    # The driver kept when each request came and when it had its result.  The gate decided in between.
    came = [read["arrived"] for read in reads.values()]
    case.require(came == sorted(came), "other-times", f"the requests came at {came}")
    for name, read in reads.items():
        case.require(read["arrived"] <= min(own[name], default=0) and max(own[name], default=0) <= read["returned"],
                     "other-times", f"{name} came at {read['arrived']} and had its result at {read['returned']}, the "
                     f"gate logged it at {own[name]}")
    passed = min((event["t"] for event in row["events"] if event["event"] == "handoff"), default=0)
    for kind, request, _ in found:
        read = reads.get(request)
        if kind in ("late", "reject") and read is not None:
            case.require(read["returned"] - read["arrived"] <= plan.AT_ONCE_SECONDS and
                         (request not in plan.QUEUE_BEHIND or read["returned"] < passed), "late",
                         f"{request} came at {read['arrived']} and had its result at {read['returned']}, the first "
                         f"slot came back at {passed}")
        elif kind == "expire" and read is not None:
            case.require(read["returned"] - read["latest"] <= RETURN_SECONDS, "late",
                         f"{request} had its result at {read['returned']}, its time was {read['latest']}")
    for name, read in reads.items():
        if read["outcome"] is None:
            case.require(read["returned"] - passed <= plan.AT_ONCE_SECONDS, "late",
                         f"{name} was interrupted when the first slot came back at {passed}, and returned at "
                         f"{read['returned']}")
        elif read["outcome"] == "SATISFIED":
            # In these cases no read looks for a slot by itself.  Without a word it sleeps until its time ends.
            case.require(read["returned"] < read["latest"], "late",
                         f"{name} had its result at {read['returned']}, its time was {read['latest']}")


def audit_queue(case):
    """One slot and readers that wait for it, as the client answered, as its gate decided and as the server
    saw them: one after another, and no connection for a request that the gate did not let in."""
    row = case.row
    planned, reads = plan.queue(row["case"]), {read["request"]: read for read in row["reads"]}
    need(list(reads) == list(planned), f"{row['case']}: reads {list(reads)}")
    answers = {name: read["outcome"] and (read["outcome"], read["reason"]) for name, read in reads.items()}
    expected = {name: answer for name, (_, answer) in planned.items()}
    case.require(answers == expected, "not-planned", f"{answers}")
    served = []
    for name, read in reads.items():
        if read["outcome"] is None:
            continue
        early = {":".join(expected[name])} if expected[name] not in (None, plan.RELEASED) else ()
        read = dict(read, request=row["request"], token=row["token"])
        for code, detail in read_findings(read, read["trace"], early=early):
            case.report(code, f"{name}: {detail}")
        if read["outcome"] == "SATISFIED":
            served.append((read["incarnation"] or {}).get("pid"))
            case.require(read["others"] == [] and read["alone_after"] <= plan.LINGER_SECONDS, "connections",
                         f"{name}: {read['alone_after']} s after it had its session the server still had "
                         f"{read['others']} of the same login")
            for code, detail in own_write_findings(read, read["trace"], row["effects"], row["xid"]):
                case.report(code, f"{name}: {detail}")
    entered = [item for item in case.connections
               if item.message.startswith(f"connection authorized: user={row['user']} ")]
    case.require([(item.node, item.backend) for item in entered] == [("reader", backend) for backend in served],
                 "connections", f"reads of {served}, the servers let in {entered}")
    # One slot is one session: a reader comes in after the last statement of the one before it.
    ended = {item.backend: place for place, item in enumerate(case.statements, 1)}
    for before, item in zip(served, entered[1:]):
        case.require(ended.get(before, 0) <= item.before, "connections",
                     f"{item.backend} came in while {before} still sent statements")
    ran = [(item.node, item.backend, item.kind) for item in case.statements
           if item.kind in {*READ_CHAIN} - {"commit"} or item.backend in served and item.kind not in OPENING]
    case.require(ran == [("reader", backend, kind) for backend in served for kind in READ_CHAIN], "broken-chain",
                 f"for reads of {served} the servers ran {ran}")
    case.require(all(item.names in ("", str(row["key"]), row["token"]) for item in case.statements
                     if item.backend in served), "broken-chain", "a statement of another read")
    audit_gate(case, reads)
    case.require(set(row["left"].values()) == {0}, "slot-left", f"{row['left']}")
    counted = Counter(COUNTED[answer] for answer in expected.values() if answer is not None)
    case.require(row["counted"] == counted, "counters", f"the client counted {row['counted']}")


# --- sessions and endpoints ------------------------------------------------------------------------------


def audit_session(case):
    """Requests that share a session: one negotiation, and every other statement once per request."""
    row = case.row
    count, reads = row["requests"], row["case"] == "kept-reads"
    expected = Counter({"settings": 1, "negotiation": 1, "identity": 1})
    expected.update({kind: count * n for kind, n in Counter(READ_CHAIN if reads else WRITE_CHAIN).items()})
    if not reads and row["caller"] == "application":
        # Its role is asked for once for each negotiation that the session keeps.
        expected["role"] = 1
    found = Counter(item.kind for item in case.of(row["leased"]))
    case.require(count == plan.REQUESTS and found == expected, "kept", f"the session ran {dict(found)}")


def audit_unproved(case):
    """The node was reached and received nothing."""
    row = case.row
    case.require((row["outcome"], row["reason"], row["core"], row["incarnation"]) ==
                 ("AUTHORITY_UNKNOWN", plan.UNPROVED[row["case"]], None, None), "unproved",
                 f"{row['outcome']} {row['reason']}")
    for code, detail in read_findings(row, [], early={f"AUTHORITY_UNKNOWN:{plan.UNPROVED[row['case']]}"}):
        case.report(code, detail)
    case.require(not case.statements and not case.extended, "unproved",
                 f"the server ran {[item.text for item in case.statements] or case.extended}")
    node = REACHED.get(row["case"], row["target"])
    received = {item.node for item in case.connections if item.message.startswith("connection received")}
    authorized = [item.message for item in case.connections if item.message.startswith("connection authorized")]
    case.require(received == {node}, "other-case", f"connections were received on {sorted(received)}")
    case.require(len(authorized) == (row["case"] == "tls-skipped") and not any("SSL" in text for text in authorized),
                 "other-case", f"{authorized}")


def audit_expired(case):
    """Many writes behind one lock: each ended at its deadline, and the server ended every backend.

    A result that says that its statement was cancelled is of a backend that the server cancelled.  Of
    the others the client gave up the connection.  A cancel that fails shows in no result, so the client
    has to have counted none; it sends none while a session is being opened, which has no backend yet."""
    row, (state, reasons) = case.row, plan.EXPIRED_WRITES[case.row["case"]]
    results, opened = row["results"], state != "NOT_STARTED"
    case.require([result["request"] for result in results] == row["requests"] and
                 len(set(row["requests"])) == plan.EXPIRED and
                 {result["outcome"] for result in results} == {"TIMEOUT"}, "expired",
                 f"{len(results)} results: {dict(Counter(result['outcome'] for result in results))}")
    # The driver opens and ends each session inside one call.  A write that never got one took no step.
    trace, early = (UNTRACED, ()) if opened else ([], {"TIMEOUT:DEADLINE"})
    for result in results:
        for code, detail in write_findings(result, trace, row["effects"], state=state, timed=True, early=early):
            case.report(code, f"{result['request']}: {detail}")
        case.require(result["in_time"] is False, "in-time-untrue", f"{result['request']} says {result['in_time']}")
        case.require(0 <= result["late"] <= RETURN_SECONDS, "late",
                     f"{result['request']} came {result['late']:.3f} s after its deadline")
    case.require(row["waiting"] == plan.EXPIRED, "other-case", f"{row['waiting']} backends waited for the lock")
    backends = {backend: message.partition(" at character ")[0] for backend, message in case.errors}
    leased = [(result["incarnation"] or {}).get("pid") for result in results]
    case.require(not opened or len(set(leased)) == len(leased) and set(leased) == set(backends), "other-backend",
                 f"results of {leased}, the server ended {sorted(backends)}")
    ended, named = Counter(backends.values()), Counter(result["reason"] for result in results)
    case.require(set(named) <= reasons and all(
        backends.get(backend) == CANCELLED for backend, result in zip(leased, results)
        if result["reason"] == "57014"), "expired",
                 f"the results name {dict(named)}, the server ended the backends with {dict(ended)}")
    counted = Counter(row["actions"])
    skipped = counted.pop("cancel_skipped", 0)
    given_up = plan.EXPIRED - named["57014"]
    case.require(counted == Counter(expired=plan.EXPIRED, abandoned=given_up) and
                 (ended[CANCELLED] <= plan.EXPIRED - skipped if opened else skipped == 0),
                 "actions", f"the client counted {row['actions']}, {given_up} connections were given up, "
                            f"the server ended the backends with {dict(ended)}")
    case.require(ended[LOST] and ended[LOST] + ended[CANCELLED] == ended.total() == plan.EXPIRED, "other-case",
                 f"the server ended the backends with {dict(ended)}")
    case.require(row["left"] <= GONE_SECONDS, "backends-left", f"backends stayed for {row['left']} s")


# --- the cascading standby -------------------------------------------------------------------------------


def branches(history):
    """The timelines and fork points of a history file."""
    return [tuple(line.split("\t")[:2]) for line in history.splitlines() if line.strip()]


def audit_topology(case):
    """Judge a read by what its own node holds, not by what the declaration says of it."""
    row, held = case.row, case.row["held"]
    audit_read(case, row["reader"], row["effects"])
    present = held["effects"] == row["effects"]
    need(len(row["effects"]) == 1, f"{row['case']}: the write of the dependency left no row")
    case.require(present or not held["effects"], "log-and-rows", f"the node holds {held['effects']}")
    case.require(present == (held["record"]["outcome"] == VERIFIED), "log-and-rows",
                 f"the rows and the WAL of the node disagree: {held['record']['outcome']}")
    case.require(row["outcome"] != "SATISFIED" or present, "false-satisfied", "the node does not hold the commit")
    own, designated = branches(row["histories"]["reader"]), branches(row["histories"]["designated"])
    name = row["case"]
    foreign = own != designated[:len(own)]
    case.require(foreign == name.startswith("undesignated-"), "other-case", f"histories {own} and {designated}")
    case.require(not foreign or row["outcome"] == "HISTORY_UNKNOWN", "foreign-history", f"{row['outcome']}")
    moment = next((moment for moment in plan.MOMENTS if name.endswith(f"-{moment}")), None)
    if moment is not None:
        timelines = [event["observation"]["completed"]["tli"] for event in row["trace"] if event["phase"] == "replay"]
        case.require((timelines[0], held["completed"]["tli"]) == (1, 2), "other-case",
                     "the promotion was not during the read")
        case.require(row["outcome"] != "SATISFIED", "false-satisfied", "a read across a promotion was released")
    if name == "designated-awaited":
        # The node did not know the timeline of the dependency when the read started.
        steps = [(event["local_outcome"], event["observation"]["completed"]["tli"])
                 for event in row["trace"] if event["phase"] == "replay"]
        case.require(steps == [("HISTORY_UNKNOWN", 1), ("COVERED", 2), ("COVERED", 2)], "other-case",
                     f"the node did not follow its writer during the wait: {steps}")
    if moment == "at-release":
        # The row was there before the promotion, and an observation after it was not.
        steps = [event["observation"]["completed"]["tli"] if event["phase"] == "replay" else "row"
                 for event in row["trace"] if event["phase"] in ("replay", "snapshot", "application_snapshot")]
        case.require(steps[-2:] == ["row", 2] and set(steps[:-2]) == {1}, "other-case",
                     f"the promotion was not between the read and its release: {steps}")
    return present


# --- the run ---------------------------------------------------------------------------------------------


def complete(found, expected, kind):
    """Every planned case is there exactly once for each caller, and nothing else is."""
    count = Counter(found)
    need(not (missing := expected - set(count)), f"missing {kind}: {sorted(missing)}")
    check(set(count) == expected and set(count.values()) == {1}, f"unplanned or repeated {kind}: "
          f"{sorted([item for item in count if item not in expected or count[item] > 1])}")


def load(path, source_hash, kinds, binaries):
    build, = rows(path, "build")
    check(build["version"] == "postgres (PostgreSQL) 19.0" and build["mode"] == "stock", f"{path.name}: other server")
    check(build["source_manifest_sha256"] == source_hash, f"{path.name}: evidence of another source")
    binaries.add((build["postgres_sha256"], build["extension_sha256"]))
    logs = {file.stem: required_bytes(file) for file in path.glob("*.log")}
    return {kind: [Case(logs, row) for row in rows(path, kind)] for kind in kinds}


def names(cases):
    return [(case.row["case"], case.row["caller"]) for case in cases]


def both(found):
    return {(name, caller) for caller in plan.CALLERS for name in found}


def as_planned(case, planned, fields=("outcome", "reason")):
    """A true result of a case that answered something else shows not what the case is there for."""
    answered = tuple(case.row[name] for name in fields)
    case.require(answered == planned[case.row["caller"]][case.row["case"]], "not-planned", f"{answered}")


def audit(root, manifest):
    source_hash = hashlib.sha256(manifest.read_bytes()).hexdigest()
    result = read_json(root / "result.json")
    need(result["result"] == "COMPLETE" and result["parts"] == ["sessions", "topology"], "the run is not complete")
    check(result["source_manifest_sha256"] == source_hash, "evidence of another source")
    binaries = set()
    sessions = load(root / "sessions", source_hash,
                    ("core-writes", "core-reads", "core-queues", "core-sessions", "core-unproved", "core-expired"),
                    binaries)
    topology = load(root / "topology", source_hash, ("core-topology",), binaries)["core-topology"]
    writes, reads = sessions["core-writes"], sessions["core-reads"]
    witnesses = {(name, caller) for caller in plan.CALLERS for name in plan.witness_cases(caller)}
    lineages = read_json(root / "sessions/operator/authority.json")["lineage"]
    planned = {caller: {**plan.write_cases(caller), **plan.witness_cases(caller)} for caller in plan.CALLERS}
    read_plan = {caller: {**plan.read_cases(), **plan.topology_cases(caller)} for caller in plan.CALLERS}
    complete(names(writes), {(name, caller) for caller, cases in planned.items() for name in cases}, "writes")
    complete(names(reads), both(plan.read_cases()), "reads")
    complete(names(sessions["core-queues"]), both(plan.QUEUED), "queues")
    complete(names(sessions["core-sessions"]), both(plan.KEPT), "sessions")
    complete([(*name, case.row["target"]) for name, case in zip(names(sessions["core-unproved"]),
                                                              sessions["core-unproved"])],
             {(*name, target) for name in both(plan.UNPROVED) for target in ("writer", "reader")}, "endpoints")
    complete(names(sessions["core-expired"]), both(plan.EXPIRED_WRITES), "expired writes")
    need(set(names(topology)) == both({*plan.TOPOLOGY, plan.EQUAL_HISTORY}), "missing topology cases")

    for case in writes:
        audit_write(case, lineages)
        as_planned(case, planned, ("outcome", "state", "reason"))
    for case in reads:
        audit_read(case, "reader", case.row["effects"])
        disturbed_read(case)
    for case in sessions["core-queues"]:
        audit_queue(case)
    for case in sessions["core-sessions"]:
        audit_session(case)
    for case in sessions["core-unproved"]:
        audit_unproved(case)
    for case in sessions["core-expired"]:
        audit_expired(case)
    for case in topology:
        audit_topology(case)
    for case in (*reads, *topology):
        as_planned(case, read_plan)

    findings, shown = [], []
    for case in (*(case for kind in sessions.values() for case in kind), *topology):
        row = case.row
        label = dict(case=row["case"], caller=row["caller"])
        witness = (row["case"], row["caller"]) in witnesses or row["case"] == plan.EQUAL_HISTORY
        if witness:
            limitation = LIMITATION if row["case"] == plan.EQUAL_HISTORY else {"state-untrue"}
            if limitation & {code for code, _ in case.found}:
                shown.append(dict(label, outcome=row["outcome"], state=row["state"], core=row["core"]))
                case.found = [item for item in case.found if item[0] not in WITNESSED]
            else:
                case.report("witness", f"no longer shows its limitation: {row['outcome']}")
        findings += [dict(label, code=code, detail=detail) for code, detail in case.found]

    unknown = [case.row for case in writes if case.row["state"] == "UNKNOWN"]
    return dict(
        result="FAIL" if findings else "PASS", findings=findings, source_manifest_sha256=source_hash,
        binaries=[dict(postgres_sha256=postgres, extension_sha256=extension)
                  for postgres, extension in sorted(binaries)],
        writes=dict(Counter(case.row["outcome"] for case in writes)),
        reads=dict(Counter(case.row["outcome"] for case in reads)),
        queued_reads=sum(len(case.row["reads"]) for case in sessions["core-queues"]),
        topology=dict(Counter(case.row["outcome"] for case in topology)),
        endpoints_without_proof=len(sessions["core-unproved"]),
        expired_writes=sum(len(case.row["results"]) for case in sessions["core-expired"]),
        unknown_writes=dict(committed=sum(bool(row["effects"]) for row in unknown),
                            not_committed=sum(not row["effects"] for row in unknown)),
        limitation_witnesses=shown,
        untrue_results=sum(item["code"] in UNTRUE for item in findings),
        core_disagreements=sum(item["code"] in {"workload-refusal", "core-differs"} for item in findings))


# What a witness of an undesignated promotion shows: the cycle released a row that its node does not hold.
LIMITATION = {"false-satisfied", "workload-refusal"}
# What follows from the limitation that a witness shows.
WITNESSED = {"state-untrue", "state-differs", "false-satisfied", "workload-refusal", "broken-chain", "untrue-token"}
UNTRUE = {"state-untrue", "state-differs", "false-satisfied", "false-diverged", "untrue-token", "foreign-answer",
          "foreign-history", "broken-chain", "log-and-rows"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--source-manifest", type=Path, required=True)
    args = parser.parse_args(argv)
    return audit_command(lambda: audit(args.root, args.source_manifest))


if __name__ == "__main__":
    raise SystemExit(main())
