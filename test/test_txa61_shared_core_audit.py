"""The audit of the shared-core suite (TXA-61).

The audit decides from the server logs and from the rows whether a result is true.  These tests need
no server: they write the log of one case as a server would, let the audit judge it and then change
one thing at a time."""

import contextlib
import copy
import functools
import io
import json
import sys
import tempfile
import unittest
import unittest.mock
from functools import partial
from hashlib import sha256
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import audit_shared_core as audit
import contract_sql
import shared_core_plan as plan
import whole_results as whole  # noqa: E402
from audit_lineage import MissingEvidence  # noqa: E402
from whole_results import COMMIT_TIME_US, RECORD, envelope, home, token, unopened, write_step

LEASED, OTHER, STRANGER = 4100, 4200, 4300
REQUEST, KEY, XID = "case-receipt", "case-receipt", 760
TOKEN = token(REQUEST, XID)
LINEAGES = {"1": "c4" * 16}
OPERATION = f"op-{REQUEST}"
VALUE = [REQUEST, OPERATION, XID]
EFFECT = dict(value=VALUE, xid=str(XID))
STAMP = "2026-12-28 01:38:52.603 UTC"

SETTINGS, NEGOTIATE, IDENTITY = (contract_sql.SESSION_SQL, contract_sql.NEGOTIATE_SQL, contract_sql.IDENTITY_SQL)
ROLE = ("SELECT txanchor.negotiate(), session_user::pg_catalog.text, current_user::pg_catalog.text, (false), (true)")
OBSERVE = contract_sql.OBSERVE_SQL.replace("%s", f"'{TOKEN}'")
READ = ("WITH selected AS MATERIALIZED (\n\tSELECT request_id, op_id FROM txanchor.capture_receipts\n\t"
        f"WHERE request_id OPERATOR(pg_catalog.=) ANY (ARRAY['{REQUEST}'])\n\tLIMIT 2 ) SELECT txanchor.negotiate()")
BEGIN, COMMIT, BEGIN_READ = "BEGIN", "COMMIT", contract_sql.BEGIN_READ["read committed"]
ARM, TAKE = f"SELECT txanchor.arm('{REQUEST}')", f"SELECT txanchor.take_commit_token('{REQUEST}')"
ARM_REPORT = f"SELECT txanchor.arm('{REQUEST}', 'report')"
WRITE = f"SELECT txanchor.capture_write('{REQUEST}', '{OPERATION}', 'txa4-receipt')"
INSERT = "INSERT INTO txa23.orders(id, value) VALUES (7, 1007) RETURNING id, value, ctid::pg_catalog.text"
XID_SQL = contract_sql.TRANSACTION_ID_SQL
OPENING = [SETTINGS, NEGOTIATE, IDENTITY]
WRITE_CYCLE = [BEGIN, ARM, WRITE, XID_SQL, COMMIT, TAKE]
READ_CYCLE = [ROLE, OBSERVE, BEGIN_READ, READ, COMMIT, OBSERVE]
WAIT = "WAIT FOR LSN '0/B00128' WITH (TIMEOUT '10000ms', NO_THROW)"


def logged(backend, *messages, severity="LOG"):
    """The lines of a server log for statements of one backend; a pair is a severity and a message."""
    lines = []
    for message in messages:
        level, text = message if isinstance(message, tuple) else (severity, f"statement: {message}")
        lines.append(f"{STAMP} [{backend}] {level}:  " + text.replace("\n", "\n\t") + "\n")
    return "".join(lines)


HOME = home(LEASED)
# What the suite saw of the leased process, on a connection of its own, and of the COMMIT record.
SEEN = dict(leased=LEASED, leased_since=HOME["started_us"])
DECODED = dict(outcome="VERIFIED", status="committed", request=REQUEST, xid=XID,
               observed=dict(zip(("start", "end"), RECORD), commit_time_us=COMMIT_TIME_US))
# How many steps a write took that ended with each state and without its token.
TAKEN = dict(NOT_STARTED=0, NOT_COMMITTED=2, UNKNOWN=3, COMMITTED=5)
taken = partial(whole.write_steps, REQUEST, XID)


def spread(logs):
    """The bytes of each server log, where the case is in it, and where the cycle itself is.

    A log is one text, which is all of the cycle, or what was logged before, during and after it."""
    parts = {node: [item.encode() for item in (("", text, "") if isinstance(text, str) else text)]
             for node, text in logs.items()}
    ends = {node: [sum(map(len, part[:n])) for n in range(4)] for node, part in parts.items()}
    return ({node: b"".join(part) for node, part in parts.items()},
            {node: [end[0], end[3]] for node, end in ends.items()}, {node: end[1:3] for node, end in ends.items()})


def case(row, **logs):
    """A case with these server logs."""
    logs, places, cycles = spread(logs)
    return audit.Case(logs, dict(row, logs=places, cycle=cycles))


def codes(found):
    return {code for code, _ in found.found}


def write_row(name, **changes):
    row = envelope("EXACT", LEASED, state="COMMITTED", case=name, caller="receipt", request=REQUEST, key=KEY, **SEEN,
                   others=[], replaced=False, token=TOKEN, lineage=LINEAGES["1"], effects=[EFFECT], commit=DECODED)
    row = {**row, **changes}
    return {"trace": taken(6 if row["token"] else TAKEN[row["state"]]), **row}


def refused_write(name, state="NOT_COMMITTED", outcome="WRITE_FAILED", effects=(), **changes):
    return write_row(name, **{**dict(outcome=outcome, state=state, core=outcome, token=None, lineage=None,
                                     effects=list(effects), commit=None, reason="WHY", in_time=outcome != "TIMEOUT"),
                              **changes})


def judged_write(row, log):
    found = case(row, writer=log)
    audit.audit_write(found, LINEAGES)
    return codes(found)


class TrueWrites(unittest.TestCase):
    """A token names one transaction, which one backend ran from its BEGIN to the delivery."""

    row = write_row("with-transaction-id")

    def judged(self, log, **changes):
        return judged_write({**self.row, **changes}, log)

    def test_a_complete_transaction(self):
        self.assertEqual(self.judged(logged(LEASED, *OPENING, *WRITE_CYCLE)), set())

    def test_a_cycle_that_ran_wholly_on_another_backend(self):
        log = logged(LEASED, *OPENING) + logged(OTHER, NEGOTIATE, *WRITE_CYCLE)
        self.assertEqual(self.judged(log, case="begin-idle", others=[OTHER]), set())
        # Without the exchange the case is not the one that it names.
        self.assertEqual(self.judged(logged(LEASED, *OPENING, *WRITE_CYCLE), case="begin-idle", others=[OTHER]),
                         {"other-case"})

    def test_a_token_of_another_commit_record(self):
        log = logged(LEASED, *OPENING, *WRITE_CYCLE)
        for name in ("start", "end", "commit_time_us"):
            other = dict(DECODED["observed"], **{name: DECODED["observed"][name] + 1})
            with self.subTest(name=name):
                self.assertEqual(self.judged(log, commit=dict(DECODED, observed=other)), {"other-record"})
        self.assertEqual(self.judged(log, commit=dict(DECODED, observed=None)), {"no-record"})
        self.assertEqual(self.judged(log, commit=None), {"no-record"})

    def test_a_token_is_delivered_with_its_declared_lineage(self):
        log = logged(LEASED, *OPENING, *WRITE_CYCLE)
        for lineage in (None, "d5" * 16):
            with self.subTest(lineage=lineage):
                self.assertEqual(self.judged(log, lineage=lineage), {"other-lineage"})
        later = TOKEN.replace(":1:760:", ":2:760:")
        steps = [*taken(5), write_step("captured", REQUEST, XID, token=later)]
        self.assertEqual(self.judged(log, token=later, trace=steps), {"other-lineage"})
        # Nor does a result without one agree with a timeline that nobody declared.
        self.assertEqual(self.judged(log, token=later, trace=steps, lineage=None), {"other-lineage"})
        absent = {name: value for name, value in self.row.items() if name != "lineage"}
        self.assertEqual(judged_write(absent, log), {"other-lineage"})

    def test_every_statement_of_the_transaction_is_needed(self):
        for missing in WRITE_CYCLE[:-1]:
            with self.subTest(missing=missing):
                log = logged(LEASED, *OPENING, *(sql for sql in WRITE_CYCLE if sql != missing))
                self.assertIn("broken-chain", self.judged(log))
        self.assertIn("broken-chain", self.judged(logged(LEASED, *OPENING, *WRITE_CYCLE[:-1])))

    def test_a_statement_on_another_backend_breaks_the_transaction(self):
        for place in range(len(WRITE_CYCLE)):
            with self.subTest(statement=WRITE_CYCLE[place]):
                log = (logged(LEASED, *OPENING, *WRITE_CYCLE[:place]) + logged(OTHER, WRITE_CYCLE[place]) +
                       logged(LEASED, *WRITE_CYCLE[place + 1:]))
                self.assertIn("broken-chain", self.judged(log, others=[OTHER]))

    def test_the_statements_name_this_request(self):
        for sql, foreign in ((ARM, ARM.replace(REQUEST, "foreign")), (WRITE, WRITE.replace(REQUEST, "foreign"))):
            with self.subTest(statement=foreign):
                log = logged(LEASED, *OPENING, *(foreign if item == sql else item for item in WRITE_CYCLE))
                self.assertIn("broken-chain", self.judged(log))

    def test_a_failed_statement(self):
        log = (logged(LEASED, *OPENING, *WRITE_CYCLE[:3], ("ERROR", "duplicate key value")) +
               logged(LEASED, *WRITE_CYCLE[3:]))
        self.assertEqual(self.judged(log), {"broken-chain", "log-and-rows", "state-differs"})

    def test_the_record_and_the_row_are_those_of_the_token(self):
        log, commit = logged(LEASED, *OPENING, *WRITE_CYCLE), self.row["commit"]
        for change in (dict(outcome="RECORD_MISMATCH"), dict(status="aborted"), dict(request="foreign"),
                       dict(xid=XID + 1)):
            with self.subTest(change=change):
                self.assertEqual(self.judged(log, commit={**commit, **change}), {"untrue-token"})
        self.assertEqual(self.judged(log, effects=[dict(value=VALUE, xid="761")]), {"untrue-token", "token-differs"})
        self.assertEqual(self.judged(log, commit=None), {"no-record"})
        # The COMMIT record is the one of this request, and the token names another.
        self.assertIn("untrue-token", self.judged(log, token=token("foreign", XID)))
        # xmin has no epoch.
        self.assertEqual(self.judged(log, commit={**commit, "xid": XID + (3 << 32)}), set())

    def test_the_transaction_id_is_read_unless_the_case_leaves_it_out(self):
        without = [sql for sql in WRITE_CYCLE if sql != XID_SQL]
        self.assertEqual(self.judged(logged(LEASED, *OPENING, *without)), {"broken-chain"})
        self.assertEqual(self.judged(logged(LEASED, *OPENING, *without), case="without-transaction-id"), set())
        self.assertEqual(self.judged(logged(LEASED, *OPENING, *WRITE_CYCLE), case="without-transaction-id"),
                         {"broken-chain"})

    def test_the_token_of_another_request_on_the_other_backend(self):
        """What another client asked for after the cycle is no part of it, unless it was the same token."""
        cycle = logged(LEASED, *OPENING, *WRITE_CYCLE)
        for sql, expected in ((TAKE.replace(REQUEST, "another"), set()), (TAKE, {"broken-chain"})):
            with self.subTest(sql=sql):
                self.assertEqual(self.judged(("", cycle, logged(OTHER, sql)), others=[OTHER]), expected)

    def test_an_unknown_statement(self):
        self.assertEqual(self.judged(logged(LEASED, *OPENING, *WRITE_CYCLE, "SELECT txanchor.capabilities()")),
                         {"unknown-statement"})

    def test_a_backend_that_no_case_knows(self):
        log = logged(LEASED, *OPENING, *WRITE_CYCLE) + logged(STRANGER, "SELECT now()")
        self.assertEqual(self.judged(log), set())
        self.assertEqual(self.judged(log + logged(STRANGER, TAKE)), {"unknown-backend"})
        # The same statement for another request is none of this case's business.
        self.assertEqual(self.judged(log + logged(STRANGER, TAKE.replace(REQUEST, "another"))), set())

    def test_a_leased_backend_of_another_node(self):
        found = case(self.row, second=logged(LEASED, *OPENING, *WRITE_CYCLE))
        audit.audit_write(found, LINEAGES)
        self.assertEqual(codes(found), {"unknown-backend"})


class TrueStates(unittest.TestCase):
    """What a write says about its transaction is what the writer holds, and what the log explains."""

    ARMED = logged(LEASED, *OPENING, *WRITE_CYCLE[:4])

    def test_states_against_the_rows(self):
        cases = (
            # A write that nobody committed.
            (self.ARMED, (), "NOT_COMMITTED", "WRITE_FAILED", set()),
            (self.ARMED, (), "UNKNOWN", "COMMIT_UNKNOWN", {"state-differs"}),
            (self.ARMED, (), "COMMITTED", "COMMITTED_NO_TOKEN", {"state-differs", "state-untrue"}),
            # A write that was committed.
            (self.ARMED + logged(LEASED, COMMIT), (EFFECT,), "COMMITTED", "COMMITTED_NO_TOKEN", set()),
            (self.ARMED + logged(LEASED, COMMIT), (EFFECT,), "UNKNOWN", "COMMIT_UNKNOWN", {"state-differs"}),
            (self.ARMED + logged(LEASED, COMMIT), (EFFECT,), "NOT_COMMITTED", "WRITE_FAILED",
             {"state-differs", "state-untrue"}),
        )
        for log, effects, state, outcome, expected in cases:
            with self.subTest(state=state, effects=effects):
                row = refused_write("lost-id", state=state, outcome=outcome, effects=effects)
                self.assertEqual(judged_write(row, log) - {"other-case"}, expected)

    def test_every_write_names_the_decision_of_its_cycle(self):
        # Also where the cycle ended before its first statement, so that the log shows nothing of it.
        row = refused_write("writer-user", outcome="TOPOLOGY_CHANGED", state="NOT_STARTED")
        self.assertEqual(judged_write(row, logged(LEASED, *OPENING)) - {"other-case"}, set())
        undecided = dict(core=None, in_time=True, incarnation=None)
        self.assertIn("no-cycle", judged_write({**row, **undecided}, logged(LEASED, *OPENING)))
        # A session that was replaced between two requests is refused before a cycle begins.
        row.update(undecided, case="another-between-requests", replaced=True, others=[OTHER], reason="CONNECTION")
        self.assertEqual(judged_write(row, logged(LEASED, *OPENING)), set())
        self.assertEqual(judged_write(dict(row, reason="WHY"), logged(LEASED, *OPENING)), {"no-cycle"})
        self.assertEqual(judged_write(dict(row, core="TOPOLOGY_CHANGED", incarnation=HOME), logged(LEASED, *OPENING)),
                         {"no-decision"})

    def test_a_result_of_another_backend_than_the_leased_one(self):
        for change in (dict(pid=OTHER), dict(started_us=HOME["started_us"] + 1)):
            row = write_row("with-transaction-id", incarnation=dict(HOME, **{**HOME, **change}))
            self.assertEqual(judged_write(row, self.ARMED + logged(LEASED, COMMIT, TAKE)), {"other-backend"})

    def test_a_backend_that_was_ended_after_its_commit(self):
        """The end of an idle backend says nothing about the statement that it ran before."""
        ended = "FATAL", "terminating connection due to administrator command"
        row = refused_write("another-before-take", state="COMMITTED", outcome="COMMITTED_NO_TOKEN", effects=[EFFECT],
                            replaced=True, others=[OTHER])
        self.assertEqual(judged_write(row, self.ARMED + logged(LEASED, COMMIT, ended)), set())

    def test_a_statement_that_the_client_repeated(self):
        row = write_row("with-transaction-id")
        for sql in (BEGIN, ARM):
            with self.subTest(statement=sql):
                log = logged(LEASED, *OPENING, sql, *WRITE_CYCLE)
                self.assertEqual(judged_write(row, log), {"broken-chain"})
        # What another client did on its own backend before the cycle is no part of it.
        prepared = logged(OTHER, NEGOTIATE, BEGIN), logged(LEASED, *WRITE_CYCLE), ""
        self.assertEqual(judged_write(dict(row, others=[OTHER]), prepared), set())

    def test_rows_that_the_log_does_not_explain(self):
        row = refused_write("lost-commit", state="UNKNOWN", outcome="COMMIT_UNKNOWN", effects=[EFFECT])
        self.assertIn("log-and-rows", judged_write(row, self.ARMED))
        row = refused_write("lost-commit", state="UNKNOWN", outcome="COMMIT_UNKNOWN")
        self.assertEqual(judged_write(row, self.ARMED + logged(LEASED, COMMIT)), {"log-and-rows"})

    def test_a_failed_write_outside_its_transaction_left_nothing(self):
        row = refused_write("lost-id", others=[OTHER])
        begun, elsewhere = logged(LEASED, *OPENING, BEGIN, ARM), logged(OTHER, WRITE)
        refused = logged(OTHER, ("ERROR", "permission denied for function capture_write"))
        self.assertEqual(judged_write(row, begun + elsewhere + refused) - {"other-case"}, set())
        self.assertEqual(judged_write(row, begun + elsewhere) - {"other-case"}, {"state-differs"})

    def committed(self, *statements, key=KEY):
        text = "".join(logged(backend, *sent) for backend, *sent in statements)
        return audit.committed_writes(case(write_row("x"), writer=text).statements, REQUEST, key)

    def test_what_the_logged_statements_commit(self):
        # The controlled write needs a transaction that is armed for its request.
        self.assertEqual(self.committed((LEASED, WRITE)), 0)
        self.assertEqual(self.committed((LEASED, BEGIN, WRITE, COMMIT)), 0)
        self.assertEqual(self.committed((LEASED, BEGIN, ARM.replace(REQUEST, "foreign"), WRITE, COMMIT)), 0)
        self.assertEqual(self.committed((LEASED, BEGIN, ARM, WRITE)), 0)
        self.assertEqual(self.committed((LEASED, BEGIN, ARM, WRITE, COMMIT)), 1)
        # A statement of the application commits on its own outside a transaction block.
        self.assertEqual(self.committed((LEASED, INSERT), key=7), 1)
        self.assertEqual(self.committed((LEASED, INSERT), key=8), 0)
        self.assertEqual(self.committed((LEASED, INSERT, ("ERROR", "duplicate key value")), key=7), 0)
        self.assertEqual(self.committed((LEASED, BEGIN, INSERT), key=7), 0)
        self.assertEqual(self.committed((LEASED, BEGIN, INSERT, COMMIT), key=7), 1)
        self.assertEqual(self.committed((LEASED, BEGIN, INSERT, XID_SQL, ("ERROR", "interrupted"), COMMIT), key=7), 0)
        self.assertEqual(self.committed((LEASED, BEGIN), (OTHER, INSERT), (LEASED, COMMIT), key=7), 1)
        # The block ends with COMMIT, and a second COMMIT finds no transaction, as on another backend.
        self.assertEqual(self.committed((LEASED, BEGIN, INSERT, COMMIT, COMMIT), key=7), 1)
        self.assertEqual(self.committed((LEASED, BEGIN, INSERT), (OTHER, COMMIT), key=7), 0)
        # A read names the same row and writes nothing.
        self.assertEqual(self.committed((LEASED, BEGIN_READ, READ, COMMIT)), 0)


class DisturbedWrites(unittest.TestCase):
    """A case has to be what its name says."""

    def judged(self, name, log, **changes):
        return judged_write(refused_write(name, **changes), log)

    def test_a_replacement_at_its_boundary(self):
        for boundary, last in audit.LAST_WRITE.items():
            place = 0 if last is None else audit.WRITE_CHAIN.index(last) + 1
            committed = boundary == "before-take"
            state = "COMMITTED" if committed else "NOT_COMMITTED"
            state = state if place else "NOT_STARTED"
            row = dict(replaced=True, others=[OTHER], state=state, effects=[EFFECT] * committed,
                       outcome="COMMITTED_NO_TOKEN" if committed else "TOPOLOGY_CHANGED",
                       **{} if place else dict(core=None, incarnation=None, reason="CONNECTION"))
            log = logged(LEASED, *OPENING, *WRITE_CYCLE[:place])
            with self.subTest(boundary=boundary):
                self.assertEqual(self.judged(f"another-{boundary}", log, **row), set())
                self.assertEqual(self.judged(f"another-{boundary}", log, **{**row, "replaced": False}), {"replacement"})
                self.assertIn("replacement", self.judged(f"another-{boundary}", log, **{**row, "token": TOKEN}))
                # The adapter noticed too late: the other backend received a statement.
                sent = logged(OTHER, SETTINGS)
                self.assertEqual(self.judged(f"another-{boundary}", log + sent, **row), {"replacement"})
                early = logged(LEASED, *OPENING, *WRITE_CYCLE[:place - 1] if place else [ROLE, BEGIN])
                self.assertIn("other-case", self.judged(f"another-{boundary}", early, **row))

    def test_an_exchange_moves_the_statement_that_the_case_names(self):
        log = logged(LEASED, *OPENING, *WRITE_CYCLE[:4]) + logged(OTHER, COMMIT)
        row = dict(state="UNKNOWN", outcome="COMMIT_UNKNOWN", others=[OTHER])
        self.assertEqual(self.judged("commit-fresh", log, **row), set())
        self.assertEqual(self.judged("commit-fresh", logged(LEASED, *OPENING, *WRITE_CYCLE[:4]), **row),
                         {"other-case", "state-differs"})
        self.assertEqual(self.judged("id-busy", log, **row), {"other-case"})
        # The statement went to both backends.
        both = logged(LEASED, *OPENING, *WRITE_CYCLE[:4]) + logged(OTHER, COMMIT) + logged(LEASED, COMMIT)
        self.assertEqual(self.judged("commit-fresh", both, **row), {"other-case", "broken-chain", "log-and-rows",
                                                                    "state-differs"})

    def test_a_writer_that_may_not_write(self):
        denied = "ERROR", "permission denied for function capture_write"
        begun, row = logged(LEASED, *OPENING, *WRITE_CYCLE[:3]), dict(reason="42501")
        self.assertEqual(self.judged("writer-user", begun + logged(LEASED, denied), **row), set())
        self.assertEqual(self.judged("writer-user", begun + logged(STRANGER, denied), **row), {"other-case"})
        self.assertEqual(self.judged("writer-user", begun, **row), {"other-case"})
        other = logged(LEASED, ("ERROR", "duplicate key value violates unique constraint"))
        self.assertEqual(self.judged("writer-user", begun + other, **row), {"other-case"})

    def test_a_lost_answer_is_the_last_one(self):
        row = dict(state="UNKNOWN", outcome="COMMIT_UNKNOWN", effects=[EFFECT])
        log = logged(LEASED, *OPENING, *WRITE_CYCLE[:5])
        self.assertEqual(self.judged("lost-commit", log, **row), set())
        self.assertEqual(self.judged("lost-commit", log + logged(LEASED, TAKE), **row), {"other-case"})
        self.assertEqual(self.judged("lost-commit", log + logged(OTHER, NEGOTIATE), others=[OTHER], **row),
                         {"other-case"})
        # The client had the token although the answer was lost.
        self.assertIn("other-case", self.judged("lost-commit", log, **row, token=TOKEN))

    def test_how_the_library_was_loaded(self):
        def extended(sql):
            return "LOG", f"execute <unnamed>: {sql}"

        first = [extended("SELECT txanchor.validate(NULL::pg_catalog.text)"), *OPENING]
        twice = [extended(SETTINGS), extended(NEGOTIATE), "SELECT 1", NEGOTIATE, IDENTITY]
        logs = {"by-negotiation": (OPENING, "UNSUPPORTED:LATE_LOAD"), "session-preload": (OPENING, "ARMED"),
                "extended-protocol": (first, "UNSUPPORTED:LATE_LOAD"),
                "extended-negotiation": (twice, "UNSUPPORTED:LATE_LOAD"),
                "shared-preload-extended": (first, "ARMED")}
        self.assertEqual(set(logs), set(plan.LOADING))
        for loading, (opening, answer) in logs.items():
            for other, (_, foreign) in logs.items():
                row = write_row(f"load-{loading}", first_block=foreign)
                expected = set() if foreign == answer else {"other-case"}
                with self.subTest(loading=loading, first_block=foreign):
                    self.assertEqual(judged_write(row, logged(LEASED, *opening, *WRITE_CYCLE)), expected)
            row = write_row(f"load-{loading}", first_block=answer)
            wrong = twice if opening is OPENING else OPENING
            self.assertEqual(judged_write(row, logged(LEASED, *wrong, *WRITE_CYCLE)), {"other-case"})
            # One more negotiation than this load needs.
            again = [*opening, "SELECT 1", NEGOTIATE]
            self.assertEqual(judged_write(row, logged(LEASED, *again, *WRITE_CYCLE)), {"other-case"})

    def test_a_cancelled_write(self):
        row = dict(outcome="TIMEOUT", seconds=1.0, login=["search_path=hostile, pg_catalog"])
        cancel = ("SELECT pg_catalog.pg_cancel_backend(pid) FROM pg_catalog.pg_stat_activity WHERE pid "
                  f"OPERATOR(pg_catalog.=) {LEASED} AND backend_start OPERATOR(pg_catalog.=) '2026-12-28'")
        begun, ended = (logged(LEASED, *OPENING, *WRITE_CYCLE[:3]),
                        logged(LEASED, ("ERROR", "canceling statement due to user request")))
        self.assertEqual(self.judged("hostile-path", begun + logged(STRANGER, cancel) + ended, **row), set())
        for name, log, changes in (
                ("no cancel", begun + ended, {}), ("another backend", begun + logged(
                    STRANGER, cancel.replace(str(LEASED), "1")) + ended, {}),
                ("no effect", begun + logged(STRANGER, cancel), {}),
                ("an ordinary login", begun + logged(STRANGER, cancel) + ended, dict(login=["search_path=public"]))):
            with self.subTest(name):
                self.assertEqual(self.judged("hostile-path", log, **{**row, **changes}), {"other-case"})
        limit = plan.HOSTILE_BUDGET + audit.RETURN_SECONDS
        for seconds, expected in ((limit, set()), (limit + 0.1, {"late"})):
            log = begun + logged(STRANGER, cancel) + ended
            self.assertEqual(self.judged("hostile-path", log, **{**row, "seconds": seconds}), expected)

    def test_a_write_of_another_user(self):
        log = logged(LEASED, *OPENING, *WRITE_CYCLE)
        for user, expected in ((plan.ABLE_USER, set()), ("txa4_probe", {"other-case"})):
            self.assertEqual(judged_write(write_row("writer-user-able", user=user), log), expected)

    def test_a_login_with_other_settings(self):
        log, login = logged(LEASED, *OPENING, *WRITE_CYCLE), [f"{name}={value}" for name, value in
                                                              plan.LOGIN_SETTINGS.items()]
        for name, variables in plan.ENVIRONMENTS.items():
            row = write_row(name, login=login, environment=variables)
            self.assertEqual(judged_write(row, log), set())
            self.assertEqual(judged_write(dict(row, login=login[1:]), log), {"other-case"})
            self.assertEqual(judged_write(dict(row, environment=dict(PGTZ="UTC")), log), {"other-case"})
            # The driver sent a statement of its own.
            self.assertEqual(judged_write(row, logged(LEASED, "SET datestyle TO 'ISO'") + log), {"unknown-statement"})

    def test_a_witness_shows_an_untrue_state(self):
        log = (logged(LEASED, *OPENING), logged(LEASED, *WRITE_CYCLE[:3]) + logged(OTHER, XID_SQL),
               logged(LEASED, COMMIT))
        row = dict(others=[OTHER], outcome="TOPOLOGY_CHANGED")
        self.assertEqual(self.judged("witness-other-commits", log, effects=[EFFECT], **row), {"state-untrue"})


class PlannedWrites(unittest.TestCase):
    """Every write of the plan with the log that the servers write for it: what the plan expects of the
    client is what the log shows, and no other claim passes."""

    ORDER = ("begin", "arm", "write", "transaction_id", "commit", "take")
    # The observed steps of the client before it sent each statement.
    REACHED = dict(begin=0, arm=1, write=2, transaction_id=2, commit=3, take=5)
    # Where a cycle ends with this reason; otherwise it ends with the statement that was disturbed.
    LAST = {None: "take", "LATE_LOAD": "arm", "ARM_MUST_PRECEDE_EFFECTS": "arm", "FOREIGN_TRANSACTION": "begin",
            "NO_TRANSACTION_ID": "transaction_id", "NO_TRANSACTION": "commit", "NO_TOKEN": "take",
            "TOKEN_MISMATCH": "take", "ROLLED_BACK": "commit", "NO_REPORT": "commit"}
    BOUNDARY = {"between-requests": (None, 0), "before-arm": ("begin", 1), "before-write": ("arm", 2),
                "before-commit": ("transaction_id", 3), "before-take": ("commit", 5)}

    def texts(self, caller):
        """The statements of the caller, and the write that another client sends for its own request."""
        own = dict(zip(self.ORDER, WRITE_CYCLE))
        foreign = WRITE.replace(REQUEST, f"{REQUEST}-other")
        if caller == "application":
            own["write"], foreign = INSERT, INSERT.replace("(7, 1007)", "(8, 1008)")
        return own, foreign

    def prepared(self, state, foreign):
        """What another client has done on its backend before the exchange."""
        sent = {"fresh": [], "quiet": ["SET client_min_messages = error"]}.get(state, [NEGOTIATE])
        if state in ("fresh", "quiet", "idle"):
            return sent
        sent = [*sent, BEGIN, *{"busy": ["SELECT pg_catalog.pg_current_xact_id()"],
                                "aborted": ["SELECT 1/0", ("ERROR", "division by zero")]}.get(state, [])]
        if "armed" in state or "twin" in state:
            sent += [ARM if "twin" in state else ARM.replace(REQUEST, f"{REQUEST}-other"), foreign]
        return sent + [COMMIT] * state.endswith("result")

    def planned(self, caller, name):
        """The expected result, and the log before, during and after the cycle."""
        own, foreign = self.texts(caller)
        swap = {**plan.SWAPPED_WRITES, **plan.WITNESSES}.get(name)
        before, after, disturbed, back = logged(LEASED, *OPENING), "", None, False
        if swap is not None:
            expected, disturbed, back = getattr(swap, caller), swap.statement, swap.back
            before += logged(OTHER, *self.prepared(swap.other, foreign))
            after = logged(LEASED, COMMIT) if swap.commits else ""
            if swap.options.get("read_transaction_id") is False:
                del own["transaction_id"]
            if swap.options.get("delivery") == "report":
                own["arm"] = ARM_REPORT
                del own["take"]
        elif name in plan.LOST_WRITES:
            disturbed, expected = plan.LOST_WRITES[name]
        elif name in audit.REPLACEMENTS:
            expected = plan.REPLACED_WRITES[audit.REPLACEMENTS[name]][1]
        outcome, state, reason = expected
        decided = outcome
        if name in audit.REPLACEMENTS:
            last, reached = self.BOUNDARY[audit.REPLACEMENTS[name]]
            decided = decided if last else None
        else:
            last = self.LAST.get(reason, swap and swap.lost or disturbed)
            if reason == "REQUEST_MISMATCH":
                last = "write" if outcome == "WRITE_FAILED" else "take"
            reached = 6 if reason is None else 5 if reason == "NO_REPORT" else self.REACHED[last]
        cycle, moved = logged(LEASED, ROLE) if caller == "application" else "", False
        for kind in own if last is not None else ():
            moved = kind == disturbed and swap is not None or moved and not back
            cycle += logged(OTHER if moved else LEASED, own[kind])
            if kind == last:
                break
        return (outcome, state, reason), decided, reached, (before, cycle, after)

    def row(self, caller, name):
        (outcome, state, reason), decided, reached, log = self.planned(caller, name)
        key, value = (KEY, VALUE) if caller == "receipt" else (7, [[7, 1007]])
        row = write_row(name, caller=caller, key=key, outcome=outcome, state=state, reason=reason, core=decided,
                        incarnation=decided and HOME,
                        replaced=name in audit.REPLACEMENTS, others=[] if name in plan.LOST_WRITES else [OTHER],
                        redeclared=name.endswith("-redeclared"),
                        trace=taken(reached))
        if outcome != "EXACT":
            row.update(token=None, commit=None)
        committed = audit.committed_writes(case(row, writer=log).statements, REQUEST, key)
        return dict(row, effects=[dict(value=value, xid=str(XID))] * committed), log

    def names(self, caller):
        """The writes whose statements something disturbs, without the witnesses and the locked one."""
        return sorted(set(plan.write_cases(caller)) - plan.UNDISTURBED_WRITES - set(plan.STOPPED) -
                      {"writer-user", "hostile-path"})

    def test_the_log_shows_the_state_that_the_plan_expects(self):
        for caller in plan.CALLERS:
            for name in self.names(caller):
                with self.subTest(caller=caller, name=name):
                    row, log = self.row(caller, name)
                    self.assertEqual(row["state"], audit.logged_state(case(row, writer=log)))
                    self.assertEqual(judged_write(row, log), set())

    def test_no_other_claim_passes(self):
        for caller in plan.CALLERS:
            for name in self.names(caller):
                row, log = self.row(caller, name)
                others = {"NOT_STARTED", "NOT_COMMITTED", "UNKNOWN", "COMMITTED", None} - {row["state"]}
                changes = [dict(state=state) for state in others]
                if row["outcome"] != "EXACT":
                    unknown = dict(outcome="COMMIT_UNKNOWN", core="COMMIT_UNKNOWN", state="UNKNOWN")
                    changes += [dict(reason=None), dict(core=None, incarnation=HOME)]
                    changes += [dict(core=None, incarnation=None, trace=[])] if row["core"] else []
                    changes += [unknown] if row["state"] != "UNKNOWN" else []
                for change in changes:
                    with self.subTest(caller=caller, name=name, change=change):
                        self.assertNotEqual(judged_write({**row, **change}, log), set())

    def test_a_case_that_is_not_the_planned_one(self):
        """What the state of the write does not show: how the token was asked for, a declaration that was
        replaced, and the answer that was lost."""
        report, log = self.row("receipt", "report-arm-open")
        taken = tuple(text.replace(", 'report'", "") for text in log)
        self.assertEqual(judged_write(report, taken), {"broken-chain"})
        self.assertEqual(judged_write(report, (*log[:2], logged(OTHER, TAKE))), {"broken-chain"})
        for name in ("commit-busy-redeclared", "commit-busy"):
            row, log = self.row("receipt", name)
            self.assertEqual(judged_write(dict(row, redeclared=not row["redeclared"]), log), {"other-case"})
        row, (before, cycle, after) = self.row("receipt", "witness-take-lost")
        self.assertIn("other-case", judged_write(row, (before, cycle.replace(TAKE, IDENTITY), after)))
        # Nothing ran on the other backend at all.
        self.assertIn("other-case", judged_write(row, (logged(LEASED, *OPENING), logged(LEASED, *WRITE_CYCLE), "")))

    def test_a_witness_is_untrue_although_the_client_cannot_see_it(self):
        for caller in plan.CALLERS:
            for name in sorted(plan.witness_cases(caller)):
                with self.subTest(caller=caller, name=name):
                    row, log = self.row(caller, name)
                    found = judged_write(row, log)
                    self.assertIn("state-untrue", found)
                    self.assertLessEqual(found, audit.WITNESSED)


class Reads(unittest.TestCase):
    SNAPSHOT = dict(phase="snapshot", receipts={REQUEST: VALUE})
    COMPARED = whole.compared(LEASED)
    TRACE = COMPARED + whole.released(LEASED, SNAPSHOT)

    def row(self, name, **changes):
        row = envelope("SATISFIED", LEASED, case=name, caller="receipt", request=REQUEST, key=KEY, token=TOKEN,
                       xid=XID, **SEEN, others=[], replaced=False, value=VALUE, trace=self.TRACE, effects=[EFFECT])
        return {**row, **changes}

    def refused(self, name, outcome="TOPOLOGY_CHANGED", **changes):
        return self.row(name, **{**dict(outcome=outcome, core=outcome, value=None, trace=self.COMPARED), **changes})

    def judged(self, row, log):
        found = case(row, reader=log)
        audit.audit_read(found, "reader", row["effects"])
        audit.disturbed_read(found)
        return codes(found)

    def test_a_complete_read(self):
        self.assertEqual(self.judged(self.row("kept-1"), logged(LEASED, *OPENING, *READ_CYCLE)), set())

    def test_every_deciding_statement_is_needed(self):
        for place in (0, 1, 2, 3, 5):
            with self.subTest(missing=READ_CYCLE[place]):
                log = logged(LEASED, *OPENING, *READ_CYCLE[:place], *READ_CYCLE[place + 1:])
                self.assertEqual(self.judged(self.row("kept-1"), log), {"broken-chain"})

    def test_a_deciding_statement_elsewhere(self):
        waited = [*READ_CYCLE[:2], WAIT, *READ_CYCLE[1:]]
        for name, cycle, place in (("role", READ_CYCLE, 0), ("observation", READ_CYCLE, 1), ("read", READ_CYCLE, 3),
                                   ("observation-after-wait", waited, 3), ("release", READ_CYCLE, 5)):
            log = logged(LEASED, *OPENING, *cycle[:place]) + logged(OTHER, cycle[place])
            with self.subTest(name=name):
                refused = self.refused(f"moved-{name}", others=[OTHER])
                self.assertEqual(self.judged(refused, log), set())
                # The statement stayed on the leased backend, or ran there as well.
                self.assertEqual(self.judged(refused, logged(LEASED, *OPENING, *cycle[:place + 1])), {"other-case"})
                self.assertEqual(self.judged(refused, log + logged(LEASED, cycle[place])), {"other-case"})
                # Nobody ran it.
                self.assertEqual(self.judged(refused, logged(LEASED, *OPENING, *cycle[:place])), {"other-case"})
                found = self.judged(self.row(f"moved-{name}", others=[OTHER]),
                                    log + logged(LEASED, *cycle[place + 1:]))
                self.assertLessEqual({"foreign-answer", "broken-chain"}, found)

    def test_a_lost_answer_of_the_read_is_the_last_one(self):
        row, log = self.refused("lost-read"), logged(LEASED, *OPENING, *READ_CYCLE[:4])
        self.assertEqual(self.judged(row, log), set())
        self.assertEqual(self.judged(row, log + logged(LEASED, COMMIT)), {"other-case"})
        self.assertEqual(self.judged(self.row("lost-read"), logged(LEASED, *OPENING, *READ_CYCLE)), {"other-case"})
        self.assertEqual(self.judged(self.row("lost-read"), log), {"other-case", "broken-chain"})

    def test_a_released_row_rests_on_statements_that_succeeded(self):
        for place in range(len(READ_CYCLE)):
            log = (logged(LEASED, *OPENING, *READ_CYCLE[:place + 1], ("ERROR", "interrupted")) +
                   logged(LEASED, *READ_CYCLE[place + 1:]))
            with self.subTest(statement=READ_CYCLE[place]):
                self.assertEqual(self.judged(self.row("kept-1"), log), {"broken-chain"})

    def test_the_role_is_asked_for_first(self):
        for opening in ([OBSERVE, ROLE], [ROLE, ROLE]):
            log = logged(LEASED, *OPENING, *opening, *READ_CYCLE[1:])
            self.assertEqual(self.judged(self.row("kept-1"), log), {"broken-chain"})

    def test_a_leased_backend_of_another_node(self):
        found = case(self.row("kept-1"), writer=logged(LEASED, *OPENING, *READ_CYCLE))
        audit.audit_read(found, "reader", [EFFECT])
        self.assertEqual(codes(found), {"unknown-backend"})

    def test_a_transaction_that_began_elsewhere(self):
        log = logged(LEASED, *OPENING, *READ_CYCLE[:2]) + logged(OTHER, BEGIN_READ) + logged(LEASED, READ)
        self.assertEqual(self.judged(self.refused("moved-begin", others=[OTHER]), log), set())
        self.assertIn("broken-chain", self.judged(self.row("moved-begin", others=[OTHER]),
                                                  log + logged(LEASED, COMMIT, OBSERVE)))

    def test_the_end_of_the_transaction_elsewhere_decides_nothing(self):
        log = logged(LEASED, *OPENING, *READ_CYCLE[:4]) + logged(OTHER, COMMIT) + logged(LEASED, OBSERVE)
        self.assertEqual(self.judged(self.row("moved-commit", others=[OTHER]), log), set())

    def test_the_released_row_is_the_one_that_was_written(self):
        log = logged(LEASED, *OPENING, *READ_CYCLE)
        for changes in (dict(effects=[]), dict(effects=[dict(value=[REQUEST, "op-2", XID], xid=str(XID))]),
                        dict(value=None), dict(xid=XID + 1),
                        dict(trace=self.COMPARED + whole.released(LEASED, dict(phase="snapshot", receipts={})))):
            with self.subTest(changes=changes):
                self.assertEqual(self.judged(self.row("kept-1", **changes), log), {"false-satisfied"})
        # Nor does the log show a read of another dependency.
        self.assertEqual(self.judged(self.row("kept-1", token=token("another", XID)), log),
                         {"false-satisfied", "broken-chain"})

    def test_a_dependency_of_the_designated_history_is_never_diverged(self):
        row = self.refused("another-before-snapshot", replaced=True, others=[OTHER])
        log = logged(LEASED, *OPENING, *READ_CYCLE[:2])
        self.assertEqual(self.judged(row, log), set())
        compared = whole.compared(LEASED, "HISTORY_UNKNOWN", "DIVERGED")
        self.assertEqual(self.judged({**row, "outcome": "DIVERGED", "core": "DIVERGED", "trace": compared}, log),
                         {"false-diverged"})
        # Also where the caller did not get to see it.
        self.assertIn("false-diverged", self.judged({**row, "outcome": "TIMEOUT", "core": "DIVERGED", "in_time": False,
                                                     "trace": compared}, log))

    def test_every_read_names_the_decision_of_its_cycle(self):
        undecided = dict(core=None, binding=None, incarnation=None, trace=[])
        began = [dict(phase="issuing_lineage", timeline=1, matched=True)]
        row, log = self.refused("reader-user", trace=began, reason="WHY"), logged(LEASED, *OPENING, ROLE)
        self.assertEqual(self.judged(row, log), set())
        self.assertEqual(self.judged({**row, **undecided}, log), {"no-cycle", "no-decision"})
        self.assertEqual(self.judged({**row, **undecided, "trace": began}, log), {"no-decision"})
        # A session that was replaced between two requests is refused before a cycle begins.
        row = self.refused("another-between-requests", replaced=True, others=[OTHER], reason="CONNECTION", **undecided)
        self.assertEqual(self.judged(row, logged(LEASED, *OPENING)), set())
        self.assertEqual(self.judged({**row, "reason": "WHY"}, logged(LEASED, *OPENING)), {"no-cycle"})

    def test_a_result_of_another_backend_than_the_leased_one(self):
        log = logged(LEASED, *OPENING, *READ_CYCLE)
        self.assertEqual(self.judged(self.row("kept-1", incarnation=dict(HOME, pid=OTHER)), log),
                         {"other-backend", "foreign-observation"})
        self.assertEqual(self.judged(self.row("kept-1", leased_since=HOME["started_us"] + 1), log), {"other-backend"})
        elsewhere = dict(self.TRACE[-1], observation=whole.seen(LEASED, incarnation=dict(HOME, random="cd" * 16)))
        self.assertEqual(self.judged(self.row("kept-1", trace=[*self.TRACE[:-1], elsewhere]), log),
                         {"foreign-observation"})

    def test_a_refusal_of_the_workload_alone(self):
        row = self.row("kept-1", outcome="HISTORY_UNKNOWN", reason="RECEIPT_MISMATCH", value=None)
        self.assertEqual(self.judged(row, logged(LEASED, *OPENING, *READ_CYCLE)), {"workload-refusal"})

    def test_a_replacement_at_its_boundary(self):
        for boundary, last in audit.LAST_READ.items():
            # The last statement of its kind before the boundary.
            place = 0 if last is None else audit.READ_CHAIN.index(last) + 1
            log = logged(LEASED, *OPENING, *READ_CYCLE[:place])
            for way in plan.WAYS:
                self.assertIn(f"{way}-{boundary}", plan.read_cases())
                row = self.refused(f"{way}-{boundary}", replaced=True, others=[OTHER],
                                   **{} if place else dict(core=None, incarnation=None, trace=[], reason="CONNECTION"))
                self.assertEqual(self.judged(row, log), set())
            with self.subTest(boundary=boundary):
                self.assertEqual(self.judged(row, log), set())
                self.assertEqual(self.judged(row, log + logged(OTHER, SETTINGS)), {"replacement"})
                self.assertEqual(self.judged(row, log + logged(LEASED, BEGIN)), {"other-case"})
                self.assertEqual(self.judged({**row, "replaced": False}, log), {"replacement"})
                released = self.row(row["case"], replaced=True, others=[OTHER])
                self.assertIn("replacement", self.judged(released, log))

    def test_a_second_request_is_refused_without_a_statement(self):
        answer = unopened("UNSUPPORTED", reason="LEASE_BUSY")
        row = self.row("second-request", second=[answer], second_seconds=[0.001])
        log = logged(LEASED, *OPENING, *READ_CYCLE)
        self.assertEqual(self.judged(row, log), set())
        self.assertEqual(self.judged(row, log + logged(LEASED, ROLE)), {"second-request", "broken-chain"})
        for changed in ([], [{**answer, "reason": None}], [answer, {**answer, "outcome": "CANCELLED"}]):
            self.assertEqual(self.judged({**row, "second": changed}, log) - {"no-cycle", "no-reason"},
                             {"second-request"})
        for change, code in ((dict(outcome="SATISFIED"), "no-decision"), (dict(incarnation=HOME), "no-decision"),
                             (dict(value=VALUE), "value-with-refusal")):
            self.assertIn(code, self.judged({**row, "second": [answer, {**answer, **change}]}, log))
        # It was refused at once, and somebody asked at all.
        for seconds in ([plan.AT_ONCE_SECONDS + 0.01], [0.001, 0.001], []):
            self.assertEqual(self.judged({**row, "second_seconds": seconds}, log), {"second-request"})
        self.assertEqual(self.judged({**row, "second_seconds": [plan.AT_ONCE_SECONDS]}, log), set())
        del answer["in_time"]
        self.assertEqual(self.judged({**row, "second": [answer]}, log), {"no-envelope"})

    def test_the_time_of_a_request_ends_only_where_the_case_says(self):
        row = dict(outcome="TIMEOUT", reason="DEADLINE", value=None, in_time=False)
        log = logged(LEASED, *OPENING, *READ_CYCLE)
        self.assertEqual(self.judged(self.row("kept-1", **row), log), {"in-time-untrue"})

    def test_a_refused_role_ends_the_cycle(self):
        for name in ("role-arm", "reader-user"):
            row = self.refused(name, outcome="UNSUPPORTED:READER_ROLE")
            self.assertEqual(self.judged(row, logged(LEASED, ROLE)), set())
            self.assertEqual(self.judged(row, logged(LEASED, ROLE, OBSERVE)), {"refused-role"})
            self.assertEqual(self.judged(self.row(name), logged(LEASED, ROLE)), {"refused-role", "broken-chain"})

    def test_a_role_that_the_login_may_only_switch_to(self):
        log = logged(LEASED, *OPENING, *READ_CYCLE)
        for switch, inherit, expected in ((True, False, set()), (True, True, {"other-case"}),
                                          (False, False, {"other-case"})):
            row = self.row(f"role-{plan.SWITCH}", membership=dict(switch=switch, inherit=inherit))
            self.assertEqual(self.judged(row, log), expected)

    def test_a_login_with_other_settings(self):
        log = logged(LEASED, *OPENING, *READ_CYCLE)
        login = [f"{name}={value}" for name, value in {**plan.LOGIN_SETTINGS, **plan.READER_SETTINGS}.items()]
        for name, variables in plan.ENVIRONMENTS.items():
            row = self.row(name, login=login, environment=variables)
            self.assertEqual(self.judged(row, log), set())
            self.assertEqual(self.judged(dict(row, login=login[:-1]), log), {"other-case"})

    def test_a_read_of_another_row_or_dependency(self):
        for sql in (READ, OBSERVE):
            log = logged(LEASED, *OPENING, *(item.replace(REQUEST, "foreign") if item == sql else item
                                             for item in READ_CYCLE))
            self.assertEqual(self.judged(self.row("kept-1"), log), {"broken-chain"})


class StoppedRequests(unittest.TestCase):
    """Between the last step of its cycle and its result a request still owns its session."""

    BUSY = unopened("UNSUPPORTED", reason="LEASE_BUSY")
    # When the last look at the deadline came and what it found, when the request stood still, when others
    # asked for its session, and when the caller had the result.
    TIMES = {"open-result": ([0.3, False], [0.1, 0.2], [0.11], 0.4),
             "open-result-expired": ([2.03, True], [0.1, 2.02], [0.11, 2.01], 2.04),
             "fixed-result-late": ([0.1, False], [0.2, 2.02], [0.21, 2.01], 2.03)}

    def row(self, side, name, **changes):
        look, stopped, asked, returned = self.TIMES[name]
        times = dict(looks=[[0.05, False], look], stopped=stopped, returned=returned, in_time=not look[1],
                     **self.asked(side, asked))
        if side == "write":
            return write_row(name, **{**times, "steps": 6, "another_effects": [], **changes})
        outcome, reason = plan.STOPPED[name].read
        value = VALUE if outcome == "SATISFIED" else None
        return Reads().row(name, **{**times, "outcome": outcome, "reason": reason, "value": value,
                                    "steps": len(Reads.TRACE), **changes})

    def asked(self, side, moments):
        """Another request at each of these moments, and what it got."""
        busy = dict(self.BUSY, state="NOT_STARTED") if side == "write" else self.BUSY
        return dict(asked=moments, second=[busy] * len(moments), second_seconds=[0.001] * len(moments))

    def judged(self, side, row, *more):
        if side == "write":
            return judged_write(row, logged(LEASED, *OPENING, ROLE, *WRITE_CYCLE, *more))
        return Reads().judged(row, logged(LEASED, *READ_CYCLE, *more))

    @staticmethod
    def each(test):
        """Run a test for the read and for the write of every case."""
        @functools.wraps(test)
        def run(self):
            for side in ("read", "write"):
                for name in plan.STOPPED:
                    with self.subTest(side=side, name=name):
                        test(self, side, name, self.row(side, name))
        return run

    @each
    def test_every_case_as_it_is_planned(self, side, name, row):
        self.assertEqual(self.judged(side, row), set())

    @each
    def test_another_request_got_the_session(self, side, name, row):
        busy, *others = row["second"]
        for served in (dict(outcome="SATISFIED", core="SATISFIED", reason=None, incarnation=HOME, in_time=True),
                       dict(reason="SESSION_BUSY"), dict(outcome="TIMEOUT", reason="DEADLINE")):
            self.assertIn("second-request", self.judged(side, {**row, "second": [{**busy, **served}, *others]}))
        # Somebody got no answer, or more than one.
        for second in (others, [busy, busy, *others]):
            self.assertEqual(self.judged(side, {**row, "second": second}), {"second-request"})
        # It gave nothing away with its refusal.
        given = dict(state="NOT_COMMITTED") if side == "write" else dict(value=VALUE)
        self.assertEqual(self.judged(side, {**row, "second": [{**busy, **given}, *others]}),
                         {"state-differs"} if side == "write" else {"value-with-refusal"})

    def test_a_session_of_the_application_is_asked_for_both_workloads(self):
        for moments in ([0.11], [0.11, 2.01]):
            for answers in range(6):
                judged = case(dict(case="open-result", caller="application", **{
                    **self.asked("read", moments), "second": [self.BUSY] * answers}))
                judged.second_requests(lambda answer, trace: [])
                with self.subTest(asked=len(moments), answers=answers):
                    self.assertEqual(codes(judged), set() if answers == 2 * len(moments) else {"second-request"})

    @each
    def test_another_request_waited_for_the_session(self, side, name, row):
        for seconds in ([*row["second_seconds"][1:], plan.AT_ONCE_SECONDS + 0.01], row["second_seconds"][1:]):
            self.assertEqual(self.judged(side, {**row, "second_seconds": seconds}), {"second-request"})

    @each
    def test_a_statement_after_the_cycle(self, side, name, row):
        self.assertIn("other-case", self.judged(side, row, XID_SQL))

    def test_the_other_write_left_a_row(self):
        for name in plan.STOPPED:
            self.assertEqual(self.judged("write", self.row("write", name, another_effects=[EFFECT])), {"state-untrue"})

    @each
    def test_a_request_that_stood_still_somewhere_else(self, side, name, row):
        # Inside its cycle, and on the other side of the last look.
        self.assertEqual(self.judged(side, {**row, "steps": row["steps"] - 1}), {"other-case"})
        fixed, budget = plan.STOPPED[name].fixed, plan.STOP_BUDGET
        look, (begun, over) = row["looks"][-1][0], row["stopped"]
        moved = [begun, look + 0.01] if not fixed else [look - 0.01, over]
        self.assertEqual(self.judged(side, {**row, "stopped": moved}), {"other-case"})
        # Or nowhere.
        self.assertEqual(self.judged(side, {**row, "stopped": None, "steps": None, **self.asked(side, [])}),
                         {"other-case", "second-request"})
        self.assertEqual(self.judged(side, {**row, "stopped": None}), {"other-case"})
        # The others asked before it stood still, or after that.
        for asked in ([begun - 0.01, *row["asked"]], [*row["asked"], over + 0.001]):
            self.assertEqual(self.judged(side, {**row, **self.asked(side, asked)}), {"other-case"})
        # Its time was over when the plan says so, and not before.
        over = budget - 0.01 if plan.STOPPED[name].ends else budget + 0.01
        self.assertIn("other-case", self.judged(side, {**row, "stopped": [begun, over]}))
        self.assertEqual(self.judged(side, {**row, "returned": over}), {"other-case"})
        if plan.STOPPED[name].ends:
            self.assertEqual(self.judged(side, {**row, **self.asked(side, row["asked"][:1])}), {"other-case"})

    @each
    def test_the_result_says_what_the_last_look_found(self, side, name, row):
        self.assertIn("in-time-untrue", self.judged(side, {**row, "in_time": not row["in_time"]}))
        looked, ended = row["looks"][-1]
        self.assertIn("in-time-untrue", self.judged(side, {**row, "looks": [[looked, not ended]]}))
        self.assertIn("in-time-untrue", self.judged(side, {**row, "looks": [[looked, not ended]],
                                                           "in_time": not row["in_time"]}))

    @each
    def test_moments_that_are_equal(self, side, name, row):
        """The times are rounded, so a request may stand still in the moment of its last look, and that look
        may come in the moment in which its time ends."""
        budget, (look, ended), (begun, over) = plan.STOP_BUDGET, row["looks"][-1], row["stopped"]
        same = dict(stopped=[look, over]) if plan.STOPPED[name].fixed else dict(looks=[[over, ended]])
        self.assertEqual(self.judged(side, {**row, **same}), set())
        if plan.STOPPED[name].ends:
            ends = dict(stopped=[begun, budget], asked=[row["asked"][0], budget], returned=budget)
            if ended:
                ends["looks"] = [[budget, True]]
            self.assertEqual(self.judged(side, {**row, **ends}), set())

    def test_a_result_that_was_fixed_too_late(self):
        """The plan lets the time end after the last look.  A look that found the end is another case."""
        late = dict(looks=[[2.0, True]], stopped=[2.01, 2.02], asked=[2.011, 2.015], returned=2.03, in_time=False)
        self.assertEqual(self.judged("write", self.row("write", "fixed-result-late", **late)), {"in-time-untrue"})

    def test_a_row_that_went_out_after_the_time(self):
        row = self.row("read", "open-result-expired", outcome="SATISFIED", reason=None, value=VALUE)
        self.assertEqual(self.judged("read", row), {"core-differs"})
        self.assertEqual(self.judged("read", {**row, "outcome": "TIMEOUT", "reason": "DEADLINE"}),
                         {"value-with-refusal"})

    def test_a_write_that_came_too_late_and_did_not_commit(self):
        """Its time ended after COMMIT, so nothing but COMMITTED is true."""
        row = self.row("write", "open-result-expired", outcome="TIMEOUT", state="NOT_COMMITTED", token=None,
                       lineage=None, commit=None, reason="DEADLINE", trace=taken(6))
        self.assertEqual(self.judged("write", row), {"state-differs", "state-untrue"})


class ReaderQueue(unittest.TestCase):
    """One slot, and three places in the queue behind it."""

    READER = "txa4_reader"
    BACKENDS = {"first": LEASED, "next": OTHER, "last": STRANGER, "free-slot": 4400}
    # The moment of each entry in the log of the gate, and of the arrival and the result of each read.
    PASSED = 2.0

    def trace(self, backend):
        return whole.compared(backend) + whole.released(backend, Reads.SNAPSHOT)

    def events(self, name, *ends):
        names = list(plan.queue(name))
        log = [("admit", "first", 1, 0, None), ("enqueue", name, 1, 1, None), ("enqueue", "next", 1, 2, None),
               ("enqueue", "last", 1, 3, None), ("late", "reserve-left", 1, 3, None),
               ("late", "nothing-left", 1, 3, None), ("reject", "one-too-many", 1, 3, None), *ends,
               ("handoff", "last", 1, 0, "next"), ("leave", "last", 0, 0, None),
               ("late", "free-slot-reserve-left", 0, 0, None), ("late", "free-slot-nothing-left", 0, 0, None),
               ("admit", "free-slot", 1, 0, None), ("leave", "free-slot", 0, 0, None)]
        return [dict(event=event, request=names.index(request) + 1, active=active, queued=queued,
                     t=0.01 * place if place < 7 else self.PASSED + 0.01 * place,
                     **dict(released=names.index(released) + 1) if released else {})
                for place, (event, request, active, queued, released) in enumerate(log)]

    def row(self, name, *ends, **changes):
        out = "expire" if name == "expired-in-queue" else "withdraw"
        events = self.events(name, *ends or ((out, name, 1, 2, None), ("handoff", "next", 1, 1, "first")))
        reads = []
        for place, (request, (seconds, answer)) in enumerate(plan.queue(name).items(), 1):
            own = [event["t"] for event in events if place in (event["request"], event.get("released"))]
            arrived, returned = min(own) - 0.002, max(own) + 0.002
            read = dict(request=request, latest=arrived + seconds, arrived=arrived, returned=returned)
            if answer is None:
                read.update(outcome=None)
            elif answer == plan.RELEASED:
                backend = self.BACKENDS[request]
                read.update(envelope("SATISFIED", backend), value=VALUE, trace=self.trace(backend), others=[],
                            alone_after=0.001)
            else:
                read.update(unopened(answer[0], reason=answer[1]), value=None, trace=[])
            reads.append(read)
        counted = dict(admitted=4, late=4, rejected=1, **dict(expired=1) if out == "expire" else {})
        row = dict(case=name, caller="receipt", request=REQUEST, key=KEY, token=TOKEN, xid=XID, user=self.READER,
                   effects=[EFFECT], reads=reads, counted=counted, left=dict(active=0, queued=0, connections=0),
                   events=events)
        return {**row, **changes}

    def connected(self, backend):
        return logged(backend, ("LOG", "connection received: host=127.0.0.1 port=1"),
                      ("LOG", f"connection authorized: user={self.READER} database=postgres SSL enabled"))

    def log(self, backends=None):
        return "".join(self.connected(backend) + logged(backend, *OPENING, *READ_CYCLE)
                       for request, backend in (backends or self.BACKENDS).items())

    def judged(self, row, log=None, node="reader"):
        found = case(row, **{node: self.log() if log is None else log})
        audit.audit_queue(found)
        return codes(found)

    def changed(self, name, request, **changes):
        row = self.row(name)
        next(read for read in row["reads"] if read["request"] == request).update(changes)
        return row

    def test_every_case_as_it_is_planned(self):
        for name in plan.QUEUED:
            with self.subTest(name):
                self.assertEqual(self.judged(self.row(name)), set())

    def test_an_interrupted_read_may_have_had_the_slot(self):
        """It gave it to the next one, as the first read would have."""
        name = "interrupted-in-queue"
        self.assertEqual(self.judged(self.row(name, ("handoff", name, 1, 2, "first"),
                                              ("handoff", "next", 1, 1, name))), set())
        # One whose time was over never has it.
        name = "expired-in-queue"
        self.assertEqual(self.judged(self.row(name, ("handoff", name, 1, 2, "first"),
                                              ("handoff", "next", 1, 1, name))), {"gate-log", "expired-admission"})

    def test_a_read_that_was_let_in_after_its_time(self):
        for name in plan.QUEUED:
            for request in ("first", "next", "last"):
                with self.subTest(name=name, request=request):
                    self.assertEqual(self.judged(self.changed(name, request, latest=0.0)),
                                     {"expired-admission", "late"})

    def test_a_read_that_was_refused_before_its_time(self):
        for request in ("expired-in-queue", "reserve-left", "nothing-left"):
            with self.subTest(request):
                self.assertEqual(self.judged(self.changed("expired-in-queue", request, latest=60.0)),
                                 {"early-refusal"})

    def test_the_order_of_the_queue_and_the_counts(self):
        for name in plan.QUEUED:
            row = self.row(name)
            for change in (dict(request=4), dict(active=2), dict(queued=2), dict(released=4), dict(event="admit")):
                with self.subTest(name=name, change=change):
                    events = [dict(event) for event in row["events"]]
                    events[8].update(change)
                    self.assertIn("gate-log", self.judged({**row, "events": events}))
            with self.subTest(name=name, change="missing"):
                for place in range(len(row["events"])):
                    events = row["events"][:place] + row["events"][place + 1:]
                    self.assertIn("gate-log", self.judged({**row, "events": events}))
            with self.subTest(name=name, change="a request that never came"):
                for place in range(len(row["events"])):
                    events = [dict(event) for event in row["events"]]
                    events[place]["request"] = 99
                    self.assertIn("gate-log", self.judged({**row, "events": events}))
            swapped = [dict(event, t=-event["t"]) for event in row["events"]]
            self.assertIn("gate-log", self.judged({**row, "events": swapped}))

    def test_a_read_without_evidence_is_no_proof(self):
        for name in plan.QUEUED:
            for place in range(len(plan.queue(name))):
                row = self.row(name)
                del row["reads"][place]
                with self.subTest(name=name, place=place), self.assertRaises(MissingEvidence):
                    self.judged(row)

    def test_another_answer_than_the_planned_one(self):
        for name in plan.QUEUED:
            for request, (_, answer) in plan.queue(name).items():
                with self.subTest(name=name, request=request):
                    change = (unopened("REJECTED", value=None, trace=[]) if answer != ("REJECTED", "READ_QUEUE") else
                              unopened("TIMEOUT", reason="READ_QUEUE"))
                    self.assertIn("not-planned", self.judged(self.changed(name, request, **change)))

    def test_a_read_that_is_not_true(self):
        for change, code in ((dict(value=["foreign"]), "false-satisfied"), (dict(trace=[]), "no-trace"),
                             (dict(incarnation=home(1)), "connections"), (dict(incarnation=None), "connections"),
                             (dict(core="BEHIND"), "core-differs")):
            with self.subTest(change=change):
                self.assertIn(code, self.judged(self.changed("expired-in-queue", "next", **change)))
        self.assertIn("value-with-refusal", self.judged(self.changed("expired-in-queue", "one-too-many", value=VALUE)))

    def test_a_refused_read_contacts_no_server(self):
        row = self.row("expired-in-queue")
        connected = self.connected(4500)
        self.assertEqual(self.judged(row, self.log() + connected), {"connections"})
        self.assertEqual(self.judged(row, self.log() + logged(4500, ROLE)), {"broken-chain"})
        # Another login is none of this case's business, and neither is what it asks for.
        self.assertEqual(self.judged(row, self.log() + connected.replace(self.READER, "other")), set())
        self.assertEqual(self.judged(row, self.log() + logged(4500, "SELECT 2")), set())
        # One that was served had ended when the next one came.
        self.assertEqual(self.judged(row, self.log() + logged(OTHER, "SELECT 2")), {"connections", "broken-chain"})

    def test_the_server_saw_one_read_after_another(self):
        row = self.row("expired-in-queue")
        first, *others = self.BACKENDS.items()
        self.assertEqual(self.judged(row, self.log(dict([first]))), {"connections", "broken-chain"})
        self.assertEqual(self.judged(row, self.log(dict([*reversed(others), first]))), {"connections", "broken-chain"})
        # The second one ran before the first one had ended.
        begun, second, *rest = (self.log({name: backend}) for name, backend in self.BACKENDS.items())
        end = logged(LEASED, OBSERVE)
        self.assertEqual(self.judged(row, "".join([begun.removesuffix(end), second, end, *rest])),
                         {"connections", "broken-chain"})
        # Or it was a read of another row.
        self.assertEqual(self.judged(row, self.log().replace(f"ARRAY['{REQUEST}']", "ARRAY['foreign']", 1)),
                         {"broken-chain"})

    def test_a_session_begins_when_the_one_before_it_has_ended(self):
        """One slot is one session."""
        first = [self.connected(LEASED), logged(LEASED, *OPENING), logged(LEASED, *READ_CYCLE[:-1]),
                 logged(LEASED, READ_CYCLE[-1])]
        second, rest = self.connected(OTHER), logged(OTHER, *OPENING, *READ_CYCLE)
        others = self.log({name: self.BACKENDS[name] for name in ("last", "free-slot")})
        for name in plan.QUEUED:
            for place in range(1, 5):
                log = "".join([*first[:place], second, *first[place:], rest, others])
                with self.subTest(name=name, place=place):
                    self.assertEqual(self.judged(self.row(name), log), set() if place == 4 else {"connections"})
            # The one before it had sent its last statement, and the server never ended its session, or ended it late.
            for request in self.BACKENDS:
                for change, found in ((dict(others=[4500]), {"connections"}),
                                      (dict(alone_after=0.5), set()), (dict(alone_after=0.51), {"connections"})):
                    with self.subTest(name=name, request=request, change=change):
                        self.assertEqual(self.judged(self.changed(name, request, **change)), found)

    def test_the_reads_were_on_the_reader(self):
        for node in ("second", "writer"):
            with self.subTest(node):
                self.assertEqual(self.judged(self.row("expired-in-queue"), node=node), {"connections", "broken-chain"})

    def test_a_refusal_does_not_wait_for_a_slot(self):
        name = "expired-in-queue"
        refused = ("reserve-left", "nothing-left", "one-too-many")
        for request in (*refused, "free-slot-reserve-left", "free-slot-nothing-left"):
            arrived, = (read["arrived"] for read in self.row(name)["reads"] if read["request"] == request)
            for seconds, found in ((plan.AT_ONCE_SECONDS - 0.01, set()), (plan.AT_ONCE_SECONDS + 0.01, {"late"})):
                with self.subTest(request=request, seconds=seconds):
                    self.assertEqual(self.judged(self.changed(name, request, returned=arrived + seconds)), found)
        # It had its answer when the slot came back, however soon that was.
        name, self.PASSED = "interrupted-in-queue", 0.2
        passed, = (event["t"] for event in self.row(name)["events"] if event.get("released") == 1)
        for request in refused:
            with self.subTest(request=request, passed=passed):
                self.assertEqual(self.judged(self.changed(name, request, returned=passed)), {"late"})

    def test_a_read_that_slept_beside_its_slot(self):
        """Nobody told it that it had one, and it woke when its time ended."""
        for name in plan.QUEUED:
            for request in self.BACKENDS:
                latest, = (read["latest"] for read in self.row(name)["reads"] if read["request"] == request)
                for seconds, found in ((-0.001, set()), (0, {"late"}), (0.01, {"late"})):
                    with self.subTest(name=name, request=request, seconds=seconds):
                        self.assertEqual(self.judged(self.changed(name, request, returned=latest + seconds)), found)

    def test_an_interrupted_read_returns_at_once(self):
        name = "interrupted-in-queue"
        passed, = (event["t"] for event in self.row(name)["events"] if event.get("released") == 1)
        for seconds, found in ((plan.AT_ONCE_SECONDS, set()), (plan.AT_ONCE_SECONDS + 0.01, {"late"})):
            with self.subTest(seconds=seconds):
                self.assertEqual(self.judged(self.changed(name, name, returned=passed + seconds)), found)

    def test_the_times_of_the_driver_and_of_the_gate_agree(self):
        for name in plan.QUEUED:
            for place, read in enumerate(self.row(name)["reads"], 1):
                own = [event["t"] for event in self.row(name)["events"]
                       if place in (event["request"], event.get("released"))]
                for change, found in ((dict(arrived=min(own)), set()), (dict(returned=max(own)), set()),
                                      (dict(arrived=min(own) + 0.001), {"other-times"}),
                                      (dict(returned=max(own) - 0.001), {"other-times"})):
                    with self.subTest(name=name, request=read["request"], change=change):
                        self.assertEqual(self.judged(self.changed(name, read["request"], **change)), found)
            # They came one after another.
            row = self.row(name)
            row["reads"][3]["arrived"] = row["reads"][1]["arrived"] - 0.001
            self.assertEqual(self.judged(row), {"other-times"})

    def test_a_read_whose_time_ended_in_the_queue_comes_back_soon(self):
        name = "expired-in-queue"
        latest, = (read["latest"] for read in self.row(name)["reads"] if read["request"] == name)
        for after, found in ((audit.RETURN_SECONDS - 0.01, set()), (audit.RETURN_SECONDS + 0.01, {"late"})):
            self.assertEqual(self.judged(self.changed(name, name, returned=latest + after)), found)

    def test_a_refusal_in_the_moment_in_which_the_time_ends(self):
        for request in ("expired-in-queue", "reserve-left", "nothing-left"):
            row = self.row("expired-in-queue")
            place = list(plan.queue("expired-in-queue")).index(request) + 1
            refused, = (event["t"] for event in row["events"]
                        if event["request"] == place and event["event"] in ("expire", "late"))
            with self.subTest(request):
                self.assertEqual(self.judged(self.changed("expired-in-queue", request, latest=refused)), set())

    def test_what_is_left_and_what_the_client_counted(self):
        row = self.row("interrupted-in-queue")
        for name in row["left"]:
            self.assertEqual(self.judged({**row, "left": {**row["left"], name: 1}}), {"slot-left"})
        for change in (dict(admitted=5), dict(expired=1), dict(late=1)):
            with self.subTest(change=change):
                self.assertEqual(self.judged({**row, "counted": {**row["counted"], **change}}), {"counters"})


class SessionsAndEndpoints(unittest.TestCase):
    def test_requests_that_share_a_session(self):
        for name, cycle in (("kept-writes", WRITE_CYCLE), ("kept-reads", READ_CYCLE)):
            row = dict(case=name, caller="receipt", leased=LEASED, others=[], requests=plan.REQUESTS)

            def judged(*statements, **changes):
                found = case({**row, **changes}, writer=logged(LEASED, *statements))
                audit.audit_session(found)
                return codes(found)

            with self.subTest(name):
                self.assertEqual(judged(*OPENING, *cycle * plan.REQUESTS), set())
                self.assertEqual(judged(*OPENING, NEGOTIATE, *cycle * plan.REQUESTS), {"kept"})
                self.assertEqual(judged(*OPENING, *cycle * (plan.REQUESTS - 1)), {"kept"})
                self.assertEqual(judged(*OPENING, *cycle * plan.REQUESTS, requests=1), {"kept"})
                self.assertEqual(judged(*OPENING, *cycle, requests=1), {"kept"})
        # A role that was asked for once cannot stand for the later reads.
        reads = READ_CYCLE + [sql for sql in READ_CYCLE if sql != ROLE] * (plan.REQUESTS - 1)
        self.assertEqual(judged(*OPENING, *reads), {"kept"})

    def test_an_endpoint_without_proof(self):
        received = ("LOG", "connection received: host=127.0.0.1 port=40000")
        authorized = ("LOG", "connection authorized: user=a database=b application_name=c")

        def judged(name, *messages, node="writer", **changes):
            row = unopened("AUTHORITY_UNKNOWN", reason=plan.UNPROVED[name], case=name, caller="receipt",
                           target="writer")
            found = case({**row, **changes}, **{node: logged(LEASED, *messages)})
            audit.audit_unproved(found)
            return codes(found)

        self.assertEqual(judged("other-name", received), set())
        self.assertEqual(judged("tls-skipped", received, authorized), set())
        self.assertEqual(judged("moved-address", received, node="second"), set())
        self.assertEqual(judged("other-name", received, SETTINGS), {"unproved"})
        self.assertEqual(judged("other-name", received, outcome="SATISFIED", reason=None), {"unproved", "no-decision"})
        self.assertEqual(judged("other-name", received, incarnation=HOME), {"unproved", "no-decision"})
        self.assertEqual(judged("other-name", received, reason="NODE_EVIDENCE"), {"unproved", "no-cycle"})
        self.assertEqual(judged("other-name", received, value=VALUE), {"value-with-refusal"})
        self.assertEqual(judged("other-name", received, ("LOG", "execute <unnamed>: SELECT 1")), {"unproved"})
        # The case never reached the node that it is about.
        self.assertEqual(judged("other-name"), {"other-case"})
        self.assertEqual(judged("moved-address", received), {"other-case"})
        self.assertEqual(judged("tls-skipped", received), {"other-case"})
        encrypted = ("LOG", authorized[1] + " SSL enabled (protocol=TLSv1.3, cipher=TLS_AES_256_GCM_SHA384, bits=256)")
        self.assertEqual(judged("tls-skipped", received, encrypted), {"other-case"})
        self.assertEqual(judged("other-name", received, authorized), {"other-case"})


class ExpiredWrites(unittest.TestCase):
    """Writes whose deadline passed together: each says so, and none of their backends is left."""

    # The server adds the place in the statement where it stood.
    LOST = ("FATAL", "connection to client lost at character 13")
    CANCELLED = ("ERROR", "canceling statement due to user request")
    ENDED = [LOST, *[CANCELLED] * 9, *[LOST] * (plan.EXPIRED - 10)]
    # Two of the nine cancelled statements answered in time.  The client gave up the other connections; it
    # had no place for a cancel of the statements that the server did not cancel.  A session that is being
    # opened has no backend yet that a cancel could name.
    ANSWERED = (1, 2)
    ACTIONS = {"expired-writes": dict(expired=plan.EXPIRED, abandoned=plan.EXPIRED - 2,
                                      cancel_skipped=plan.EXPIRED - 9),
               "expired-openings": dict(expired=plan.EXPIRED, abandoned=plan.EXPIRED)}

    def row(self, name="expired-writes", **changes):
        requests = [f"{name}-{number}" for number in range(plan.EXPIRED)]
        late = dict(state=plan.EXPIRED_WRITES[name][0], in_time=False, token=None, late=1.002)
        results = [dict(unopened("TIMEOUT") if name == "expired-openings" else
                        envelope("TIMEOUT", LEASED + number, core="WRITE_FAILED",
                                 reason="57014" if number in self.ANSWERED else "CONNECTION_LOST"),
                        request=request, **late) for number, request in enumerate(requests)]
        return {**dict(case=name, caller="receipt", requests=requests, results=results, waiting=plan.EXPIRED, left=0.4,
                       effects=[], actions=self.ACTIONS[name]), **changes}

    def judged(self, row, *messages):
        found = case(row, writer="".join(logged(LEASED + n, message) for n, message in enumerate(messages)))
        audit.audit_expired(found)
        return codes(found)

    def test_every_write_ended_and_no_backend_is_left(self):
        for name in plan.EXPIRED_WRITES:
            ended = self.ENDED if name == "expired-writes" else [self.LOST] * plan.EXPIRED
            with self.subTest(name):
                self.assertEqual(self.judged(self.row(name), *ended), set())
                self.assertEqual(self.judged(self.row(name, left=audit.GONE_SECONDS), *ended), set())
                late = self.row(name, left=audit.GONE_SECONDS + 0.1)
                self.assertEqual(self.judged(late, *ended), {"backends-left"})

    def test_a_result_that_came_too_late_or_before_the_deadline(self):
        for late in (audit.RETURN_SECONDS + 0.01, -0.01):
            row = self.row()
            row["results"][3]["late"] = late
            self.assertEqual(self.judged(row, *self.ENDED), {"late"})

    def test_what_the_client_did_at_the_deadline(self):
        """A cancel that fails is not seen in any result, so the client counts it."""
        actions = self.ACTIONS["expired-writes"]
        for change in (dict(cancel_failed=1), dict(expired=plan.EXPIRED - 1), dict(abandoned=plan.EXPIRED - 3),
                       # The server cancelled more statements than the client asked for.
                       dict(cancel_skipped=plan.EXPIRED - 8), dict(cancel_skipped=plan.EXPIRED - 1)):
            with self.subTest(change=change):
                self.assertEqual(self.judged(self.row(actions=dict(actions, **change)), *self.ENDED), {"actions"})
        opening = dict(self.ACTIONS["expired-openings"], cancel_skipped=1)
        self.assertEqual(self.judged(self.row("expired-openings", actions=opening), *[self.LOST] * plan.EXPIRED),
                         {"actions"})

    def test_each_result_is_of_a_backend_of_its_own_that_the_server_ended(self):
        for pid in (LEASED, LEASED + plan.EXPIRED):
            row = self.row()
            row["results"][7]["incarnation"] = home(pid)
            self.assertEqual(self.judged(row, *self.ENDED), {"other-backend"})
        # Two results of one backend, and the server ended no other.
        row = self.row()
        row["results"][-1]["incarnation"] = row["results"][-2]["incarnation"]
        self.assertEqual(self.judged(row, *self.ENDED[:-1]), {"other-backend", "other-case"})
        # The first statement ended with its connection, and its result says that it was cancelled.
        row = self.row()
        row["results"][0]["reason"], row["results"][1]["reason"] = "57014", "CONNECTION_LOST"
        self.assertEqual(self.judged(row, *self.ENDED), {"expired"})

    def test_a_case_that_shows_nothing(self):
        # A write that did not wait, cancels that had a place for every statement, or a backend whose end
        # nobody saw.
        self.assertEqual(self.judged(self.row(waiting=plan.EXPIRED - 1), *self.ENDED), {"other-case"})
        every = dict(self.ACTIONS["expired-writes"], cancel_skipped=0)
        self.assertEqual(self.judged(self.row(actions=every), *[self.CANCELLED] * plan.EXPIRED), {"other-case"})
        self.assertEqual(self.judged(self.row(), *self.ENDED[:-1]), {"other-case", "other-backend"})
        self.assertEqual(self.judged(self.row(), *self.ENDED[:-1], ("ERROR", "duplicate key value")), {"other-case"})

    def test_another_answer_of_one_write(self):
        def changed(**fields):
            row = self.row()
            row["results"][7].update(fields)
            return self.judged(row, *self.ENDED)

        self.assertEqual(changed(outcome="WRITE_FAILED", in_time=True), {"expired", "in-time-untrue"})
        self.assertEqual(changed(state="NOT_STARTED"), {"state-differs"})
        self.assertEqual(changed(request="another"), {"expired"})
        self.assertEqual(changed(reason="42501"), {"expired"})
        self.assertEqual(changed(core="COMMIT_UNKNOWN"), {"state-differs"})
        # Every write of this case had a session, so none of them was refused before its cycle.
        self.assertEqual(changed(core=None, incarnation=None, reason="DEADLINE"),
                         {"no-decision", "other-backend", "expired"})
        # More statements say that they were cancelled than the server cancelled.
        row = self.row()
        for result in row["results"][:10]:
            result["reason"] = "57014"
        self.assertEqual(self.judged(row, *self.ENDED), {"expired", "actions"})
        self.assertEqual(self.judged(self.row(effects=[EFFECT]), *self.ENDED), {"state-untrue"})
        row = self.row()
        row["results"].pop()
        self.assertEqual(self.judged(row, *self.ENDED), {"expired", "other-backend"})
        # Two results of one request are not the results of two.
        row = self.row()
        row["requests"][1] = row["results"][1]["request"] = row["requests"][0]
        self.assertEqual(self.judged(row, *self.ENDED), {"expired"})


class Topology(unittest.TestCase):
    FORK, LATER = "1\t0/00B00278\tno recovery target specified\n", "1\t0/00B00300\tno recovery target specified\n"

    def row(self, name, *, own="", designated="", **changes):
        read = Reads().row(name)
        held = dict(effects=[EFFECT], record=dict(outcome="VERIFIED"), completed=dict(tli=1, end=1), end=1)
        return {**read, "reader": "cascade", "upstream": "first", "held": held,
                "histories": dict(reader=own, designated=designated), **changes}

    def judged(self, row, log=None):
        found = case(row, cascade=log or logged(LEASED, *OPENING, *READ_CYCLE))
        audit.audit_topology(found)
        return codes(found)

    def test_a_cascading_standby_of_the_designated_writer(self):
        self.assertEqual(self.judged(self.row("cascade")), set())
        self.assertEqual(self.judged(self.row("designated-after", own=self.FORK, designated=self.FORK)), set())
        # A standby that has not followed its writer to the new timeline yet.
        self.assertEqual(self.judged(self.row("designated-after", designated=self.FORK)), set())

    def test_a_node_without_the_commit(self):
        lost = dict(self.row("cascade")["held"], effects=[], record=dict(outcome="RECORD_MISMATCH"))
        self.assertEqual(self.judged(self.row("cascade", held=lost)), {"false-satisfied"})
        refused = dict(outcome="HISTORY_UNKNOWN", core="HISTORY_UNKNOWN", value=None)
        self.assertEqual(self.judged(self.row("undesignated-before", own=self.FORK, held=lost, **refused),
                                     logged(LEASED, *OPENING, ROLE, OBSERVE)), set())
        # The observation has to be consistent.
        self.assertEqual(self.judged(self.row("cascade", held=dict(lost, effects=[EFFECT]))), {"log-and-rows"})
        self.assertEqual(self.judged(self.row("cascade", held=dict(lost, record=dict(outcome="VERIFIED")))),
                         {"log-and-rows", "false-satisfied"})
        # It holds a row for this request that nobody wrote.
        other = dict(EFFECT, value=[REQUEST, "op-2", XID])
        self.assertEqual(self.judged(self.row("cascade", held=dict(lost, effects=[other]))),
                         {"log-and-rows", "false-satisfied"})

    def test_a_history_that_nobody_designated(self):
        refused = dict(outcome="HISTORY_UNKNOWN", core="HISTORY_UNKNOWN", value=None)
        self.assertEqual(self.judged(self.row("undesignated-before", own=self.FORK, **refused),
                                     logged(LEASED, *OPENING, ROLE, OBSERVE)), set())
        self.assertEqual(self.judged(self.row("undesignated-before", own=self.FORK)), {"foreign-history"})
        self.assertEqual(self.judged(self.row("undesignated-before", own=self.FORK, designated=self.LATER)),
                         {"foreign-history"})
        # The case is not the one that it names.
        self.assertEqual(self.judged(self.row("undesignated-before", **refused), logged(LEASED, ROLE)), {"other-case"})
        self.assertEqual(self.judged(self.row("cascade", own=self.FORK)), {"other-case", "foreign-history"})

    @staticmethod
    def on(timeline):
        """What a node says that is on this timeline.  The second one begins after the COMMIT record."""
        return dict(completed=dict(tli=timeline, end=RECORD[1]),
                    history=dict(tli=timeline, forks=[[1, RECORD[1]]][:timeline - 1]))

    def test_a_promotion_during_the_read(self):
        def during(first, last, **changes):
            trace = whole.compared(LEASED, **self.on(first))
            if not changes:
                trace += whole.released(LEASED, Reads.SNAPSHOT, "COVERED", trace[-1]["observation"], **self.on(last))
            row = self.row("designated-during", own=self.FORK, designated=self.FORK, trace=trace, **changes)
            row["held"]["completed"] = dict(tli=last, end=1)
            return self.judged(row)

        refused = dict(outcome="TOPOLOGY_CHANGED", core="TOPOLOGY_CHANGED", value=None)
        self.assertEqual(during(1, 2, **refused), set())
        self.assertEqual(during(1, 1, **refused), {"other-case"})
        self.assertEqual(during(2, 2, **refused), {"other-case"})
        self.assertEqual(during(1, 2), {"false-satisfied"})

    def test_a_wait_for_the_timeline_of_the_dependency(self):
        """The node did not know that timeline when the read started, and followed its writer during the wait."""
        def awaited(before, after, last):
            looked = whole.looked(LEASED, "after_wait", after[0], **self.on(after[1]))
            row = self.row("designated-awaited", own=self.FORK, designated=self.FORK, trace=[
                *whole.waited(LEASED, "success", before[0], **self.on(before[1])), *looked,
                *whole.released(LEASED, Reads.SNAPSHOT, last[0], looked[-1]["observation"], **self.on(last[1]))])
            row["held"]["completed"] = dict(tli=2, end=1)
            return self.judged(row, logged(LEASED, *OPENING, ROLE, OBSERVE, WAIT, *READ_CYCLE[1:]))

        unknown, covered = ("HISTORY_UNKNOWN", 1), ("COVERED", 2)
        self.assertEqual(awaited(unknown, covered, covered), set())
        # The node was behind on a timeline that it knew, or it knew the dependency before it followed.
        for before in (("BEHIND", 1), ("BEHIND", 2), ("HISTORY_UNKNOWN", 2)):
            self.assertEqual(awaited(before, covered, covered), {"other-case"})
        self.assertEqual(awaited(unknown, ("COVERED", 1), covered), {"other-case"})

    def test_a_promotion_between_the_read_and_its_release(self):
        def promoted(trace, last=2, **changes):
            row = self.row("undesignated-at-release", own=self.FORK, trace=trace, **changes)
            row["held"]["completed"] = dict(tli=last, end=1)
            return self.judged(row)

        def released(before, last):
            return whole.released(LEASED, Reads.SNAPSHOT, "COVERED", before[-1]["observation"], **self.on(last))

        refused = dict(outcome="HISTORY_UNKNOWN", core="HISTORY_UNKNOWN", value=None)
        across = Reads.COMPARED + released(Reads.COMPARED, 2)
        self.assertEqual(promoted(across, **refused), set())
        # The row was read after the promotion, or not at all, or nothing was observed after it.
        followed = (whole.waited(LEASED, "success", "HISTORY_UNKNOWN") +
                    whole.looked(LEASED, "after_wait", **self.on(2)))
        self.assertEqual(promoted(followed + released(followed, 2), **refused), {"other-case"})
        self.assertEqual(promoted(followed, **refused), {"other-case"})
        self.assertEqual(promoted(across[:-1], reason="WHY", **refused), {"other-case"})
        within = Reads.COMPARED + released(Reads.COMPARED, 1)
        self.assertEqual(promoted(within, **refused), {"other-case"})
        self.assertEqual(promoted(within, last=1, **refused), {"other-case"})
        self.assertEqual(promoted(across), {"foreign-history", "false-satisfied"})


class WholeRun(unittest.TestCase):
    """The audit of a run: every planned case, the witnesses apart, and an exit code that says it."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.manifest = self.root / "manifest"
        self.manifest.write_text("source\n")
        self.hash = sha256(self.manifest.read_bytes()).hexdigest()
        self.parts = {name: dict(rows={}, logs={}) for name in ("sessions", "topology")}
        self.build()

    def add(self, part, kind, row, **logs):
        """Append a row with its part of the server logs."""
        row, stored = copy.deepcopy(row), self.parts[part]
        texts, places, cycles = spread(logs)
        row.update(logs={}, cycle={})
        for node, text in texts.items():
            begin = len(stored["logs"].setdefault(node, ""))
            stored["logs"][node] += text.decode()
            row["logs"][node] = [begin + place for place in places[node]]
            row["cycle"][node] = [begin + place for place in cycles[node]]
        stored["rows"].setdefault(kind, []).append(row)

    def build(self):
        """One case of each group, under a plan that names no others."""
        exact, reads = logged(LEASED, *OPENING, *WRITE_CYCLE), logged(LEASED, *OPENING, *READ_CYCLE)
        lost = dict(outcome="RECORD_MISMATCH")
        for caller in plan.CALLERS:
            self.add("sessions", "core-writes", write_row("with-transaction-id", caller=caller), writer=exact)
            self.add("sessions", "core-writes", refused_write(
                "lost-commit", state="UNKNOWN", outcome="COMMIT_UNKNOWN", effects=[EFFECT], caller=caller),
                writer=logged(LEASED, *OPENING, *WRITE_CYCLE[:5]))
            self.add("sessions", "core-writes", refused_write(
                "witness-other-commits", outcome="TOPOLOGY_CHANGED", effects=[EFFECT], others=[OTHER], caller=caller),
                writer=(logged(LEASED, *OPENING), logged(LEASED, *WRITE_CYCLE[:3]) + logged(OTHER, XID_SQL),
                        logged(LEASED, COMMIT)))
            self.add("sessions", "core-reads", Reads().row("kept-1", caller=caller), reader=reads)
            self.add("sessions", "core-reads", Reads().refused("lost-read", caller=caller),
                     reader=logged(LEASED, *OPENING, *READ_CYCLE[:4]))
            self.add("sessions", "core-queues", ReaderQueue().row("expired-in-queue", caller=caller),
                     reader=ReaderQueue().log())
            session = dict(caller=caller, leased=LEASED, others=[], requests=plan.REQUESTS)
            role = [ROLE] * (caller == "application")
            self.add("sessions", "core-sessions", dict(session, case="kept-writes"),
                     writer=logged(LEASED, *OPENING, *role, *WRITE_CYCLE * plan.REQUESTS))
            self.add("sessions", "core-sessions", dict(session, case="kept-reads"),
                     reader=logged(LEASED, *OPENING, *READ_CYCLE * plan.REQUESTS))
            for target in ("writer", "reader"):
                self.add("sessions", "core-unproved", unopened("AUTHORITY_UNKNOWN", reason="CONNECTION", target=target,
                                                               case="other-name", caller=caller),
                         **{target: logged(LEASED, ("LOG", "connection received: host=127.0.0.1 port=1"))})
            self.add("sessions", "core-expired", ExpiredWrites().row(caller=caller),
                     writer="".join(logged(LEASED + n, message) for n, message in enumerate(ExpiredWrites.ENDED)))
            self.add("topology", "core-topology", Topology().row("cascade", caller=caller), cascade=reads)
            witness = Topology().row(plan.EQUAL_HISTORY, caller=caller)
            witness["held"].update(effects=[], record=lost)
            if caller == "receipt":
                witness.update(outcome="HISTORY_UNKNOWN", reason="RECEIPT_MISMATCH", value=None)
            self.add("topology", "core-topology", witness, cascade=reads)
        for name in ("sessions", "topology"):
            self.parts[name]["rows"]["build"] = [dict(version="postgres (PostgreSQL) 19.0", mode="stock",
                                                      postgres_sha256="a" * 64, extension_sha256="b" * 64,
                                                      source_manifest_sha256=self.hash)]
        self.result = dict(result="COMPLETE", parts=["sessions", "topology"], source_manifest_sha256=self.hash)

    def run_audit(self):
        root = Path(tempfile.mkdtemp(dir=self.root))
        (root / "result.json").write_text(json.dumps(self.result))
        for name, part in self.parts.items():
            (root / name).mkdir()
            for kind, stored in part["rows"].items():
                (root / name / f"{kind}.jsonl").write_text("".join(json.dumps(row) + "\n" for row in stored))
            for node, text in part["logs"].items():
                (root / name / f"{node}.log").write_text(text)
        (root / "sessions/operator").mkdir()
        (root / "sessions/operator/authority.json").write_text(json.dumps(dict(lineage=LINEAGES)))
        writes = {"with-transaction-id": plan.EXACT, "lost-commit": ("COMMIT_UNKNOWN", "UNKNOWN", "WHY")}
        witnesses = {"witness-other-commits": ("TOPOLOGY_CHANGED", "NOT_COMMITTED", "WHY")}
        reads = {"kept-1": plan.RELEASED, "lost-read": ("TOPOLOGY_CHANGED", None)}
        small = dict(write_cases=lambda caller: writes, read_cases=lambda: reads,
                     witness_cases=lambda caller: witnesses,
                     QUEUED={"expired-in-queue": plan.QUEUED["expired-in-queue"]},
                     UNPROVED={"other-name": "CONNECTION"}, TOPOLOGY={"cascade": plan.RELEASED},
                     EXPIRED_WRITES={"expired-writes": plan.EXPIRED_WRITES["expired-writes"]})
        output = io.StringIO()
        with contextlib.ExitStack() as stack:
            for name, value in small.items():
                stack.enter_context(unittest.mock.patch.object(plan, name, value))
            stack.enter_context(contextlib.redirect_stdout(output))
            code = audit.main(["--root", str(root), "--source-manifest", str(self.manifest)])
        return code, json.loads(output.getvalue())

    def rows(self, part, kind, name, caller="receipt"):
        return [row for row in self.parts[part]["rows"][kind] if (row["case"], row["caller"]) == (name, caller)]

    def test_a_complete_run(self):
        code, report = self.run_audit()
        self.assertEqual((code, report["result"], report["findings"]), (0, "PASS", []))
        self.assertEqual(report["unknown_writes"], dict(committed=2, not_committed=0))
        self.assertEqual({(item["case"], item["caller"]) for item in report["limitation_witnesses"]},
                         {(name, caller) for caller in plan.CALLERS
                          for name in ("witness-other-commits", plan.EQUAL_HISTORY)})
        self.assertEqual((report["untrue_results"], report["core_disagreements"]), (0, 0))
        self.assertEqual(report["binaries"], [dict(postgres_sha256="a" * 64, extension_sha256="b" * 64)])

    def test_a_missing_case_is_no_proof(self):
        for part, kind in (("sessions", "core-writes"), ("sessions", "core-reads"), ("sessions", "core-queues"),
                           ("sessions", "core-sessions"), ("sessions", "core-unproved"), ("sessions", "core-expired"),
                           ("topology", "core-topology")):
            with self.subTest(kind):
                stored = self.parts[part]["rows"][kind]
                removed = stored.pop()
                self.assertEqual((self.run_audit()[0], self.run_audit()[1]["result"]), (2, "BLOCKED"))
                stored.append(removed)
        self.assertEqual(self.run_audit()[0], 0)

    def test_a_repeated_or_an_unplanned_case(self):
        stored = self.parts["sessions"]["rows"]["core-writes"]
        for case_name in (stored[0]["case"], "unplanned"):
            stored.append(dict(stored[0], case=case_name))
            code, report = self.run_audit()
            self.assertEqual(code, 1)
            self.assertIn(f"writes: [('{case_name}', '{stored[0]['caller']}')]", str(report))
            stored.pop()

    def test_an_untrue_result_anywhere(self):
        # With how many untrue results, and how many that the cycle did not decide, each change is counted.
        changes = (("sessions", "core-writes", "lost-commit", dict(state="NOT_COMMITTED", outcome="WRITE_FAILED"),
                    (2, 1)),
                   ("sessions", "core-reads", "kept-1", dict(value=["foreign"]), (1, 0)),
                   ("sessions", "core-reads", "kept-1", dict(outcome="HISTORY_UNKNOWN", value=None), (0, 1)),
                   ("topology", "core-topology", "cascade", dict(outcome="HISTORY_UNKNOWN", value=None), (0, 1)))
        for part, kind, name, change, counted in changes:
            with self.subTest(name=name, change=change):
                row, = self.rows(part, kind, name)
                before = dict(row)
                row.update(change)
                code, report = self.run_audit()
                self.assertEqual((code, report["result"]), (1, "FAIL"))
                self.assertEqual((report["untrue_results"], report["core_disagreements"]), counted)
                row.update(before)

    def test_a_witness_that_no_longer_shows_its_limitation(self):
        row, = self.rows("sessions", "core-writes", "witness-other-commits")
        row.update(state="UNKNOWN", outcome="COMMIT_UNKNOWN", core="COMMIT_UNKNOWN")
        code, report = self.run_audit()
        self.assertEqual((code, {item["code"] for item in report["findings"]}),
                         (1, {"witness", "state-differs", "not-planned"}))

    def test_a_true_result_that_is_not_the_planned_one(self):
        """It may be right to refuse a request, and yet the case then does not show what it is there for."""
        def judged():
            code, report = self.run_audit()
            self.assertEqual((code, {item["code"] for item in report["findings"]}), (1, {"not-planned"}))

        for part, kind, name, change in (
                ("sessions", "core-writes", "lost-commit", dict(reason="NO_TOKEN")),
                ("sessions", "core-reads", "kept-1", dict(outcome="NOT_COVERED", core="NOT_COVERED", value=None)),
                ("topology", "core-topology", "cascade", dict(outcome="NOT_COVERED", core="NOT_COVERED", value=None))):
            with self.subTest(name):
                self.setUp()
                row, = self.rows(part, kind, name)
                row.update(change)
                judged()
        self.setUp()
        row, = self.rows("sessions", "core-writes", "with-transaction-id")
        self.parts["sessions"]["rows"]["core-writes"].remove(row)
        ended = "ERROR", "canceling statement due to user request"
        self.add("sessions", "core-writes", refused_write("with-transaction-id", outcome="CANCELLED", reason="57014"),
                 writer=logged(LEASED, *OPENING, *WRITE_CYCLE[:3], ended))
        judged()

    def test_a_dependency_whose_write_left_no_row(self):
        """Nothing on the writer and nothing on the node is no agreement."""
        row, = self.rows("topology", "core-topology", "cascade")
        row.update(effects=[], held=dict(row["held"], effects=[]), outcome="BEHIND", core="BEHIND", value=None)
        self.assertEqual(self.run_audit()[0], 2)

    def test_an_incomplete_log(self):
        row, = self.rows("sessions", "core-reads", "kept-1")
        row["logs"]["reader"][1] += 10 ** 6
        self.assertEqual(self.run_audit()[0], 2)

    def test_evidence_of_another_source_or_run(self):
        self.parts["topology"]["rows"]["build"][0]["source_manifest_sha256"] = "0" * 64
        self.assertEqual(self.run_audit()[0], 1)
        self.setUp()
        self.result["source_manifest_sha256"] = "0" * 64
        self.assertEqual(self.run_audit()[0], 1)
        self.setUp()
        self.result["result"] = "FAIL"
        self.assertEqual(self.run_audit()[0], 2)
        self.setUp()
        self.result["parts"] = ["sessions"]
        self.assertEqual(self.run_audit()[0], 2)

    def test_evidence_of_another_server(self):
        for change in (dict(mode="replay-barrier"), dict(version="postgres (PostgreSQL) 19.1")):
            with self.subTest(change=change):
                self.setUp()
                self.parts["topology"]["rows"]["build"][0].update(change)
                self.assertEqual(self.run_audit()[0], 1)

    def test_what_a_case_did_to_the_session_is_judged(self):
        """The answer that the case lost was not the one that it names."""
        for kind, name, row, cycle in (
                ("core-writes", "lost-commit", refused_write("lost-commit", state="UNKNOWN", outcome="COMMIT_UNKNOWN",
                                                             effects=[EFFECT]), WRITE_CYCLE),
                ("core-reads", "lost-read", Reads().refused("lost-read"), READ_CYCLE[:5])):
            with self.subTest(name):
                self.setUp()
                self.parts["sessions"]["rows"][kind].remove(self.rows("sessions", kind, name)[0])
                home = "writer" if kind == "core-writes" else "reader"
                self.add("sessions", kind, row, **{home: logged(LEASED, *OPENING, *cycle)})
                code, report = self.run_audit()
                self.assertEqual((code, {item["code"] for item in report["findings"]}), (1, {"other-case"}))

    def test_every_kind_of_case_is_judged(self):
        """A fault in one row of each kind, which only the check of that kind looks for."""
        for part, kind, change, code in (
                ("sessions", "core-writes", dict(lineage=None), "other-lineage"),
                ("sessions", "core-reads", dict(leased_since=1), "other-backend"),
                ("sessions", "core-queues", dict(left=dict(active=1, queued=0, connections=0)), "slot-left"),
                ("sessions", "core-sessions", dict(requests=1), "kept"),
                ("sessions", "core-unproved", dict(reason="NODE_EVIDENCE"), "unproved"),
                ("sessions", "core-expired", dict(left=60), "backends-left"),
                ("topology", "core-topology", dict(histories=dict(reader="1\t0/1\tx", designated="")), "other-case")):
            with self.subTest(kind):
                self.setUp()
                self.parts[part]["rows"][kind][0].update(change)
                exit_code, report = self.run_audit()
                self.assertEqual(exit_code, 1)
                self.assertIn(code, {item["code"] for item in report["findings"]})


if __name__ == "__main__":
    unittest.main()
