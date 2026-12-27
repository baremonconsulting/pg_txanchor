"""TXA-60: the direct session of the laboratory client negotiates the contract.

The negotiation statement is the first statement of a session, before the
identity statement and every call of validate or arm.  These tests run the
client's own session, read cycle and write cycle against scripted server
answers; they need no server.
"""

import contextlib
import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
sys.path.insert(0, str(ROOT / "lab"))

from test_txa28_timeout_diagnostics import load, negotiation_answer  # noqa: E402  (the stand-in loader)

traced, direct, declared, negotiation, vectors, lineage, application = load(
    "direct_fixture", "direct_client", "direct_authority", "negotiation", "verify_token_vectors", "lineage",
    "application_fixture")
Refusal = declared.Refusal

SYSTEM, DATABASE, BACKEND = 7400000000000000060, 5, 4242
FORK = 0x3000070
START, END = FORK + 0x1048, FORK + 0x1070
REPLAYED = END + 0x100
XID = 761
STARTED = datetime(2026, 12, 27, 9, 0, 0, 123456, tzinfo=timezone.utc)
# Microseconds since 2000-01-01 00:00 UTC, counted by hand: 9857 days, nine hours and 123456 microseconds.
STARTED_US = 851677200123456
RANDOM = "5e" * 16
AUTHORITY = lineage.Authority(SYSTEM, DATABASE, lineage.History(2, ((1, FORK),)), frozenset({"reader"}))
NEGOTIATE, REPEAT, IDENTITY = negotiation.NEGOTIATE_SQL, negotiation.REPEAT_SQL, direct.IDENTITY_SQL
BEGIN_READ = direct.READ_SNAPSHOT["read committed"]
ARM, WRITE = "SELECT txanchor.arm(%s)", "SELECT txanchor.capture_write(%s, %s, %s)"
XID_SQL, TAKE = "SELECT pg_catalog.pg_current_xact_id_if_assigned()", "SELECT txanchor.take_commit_token(%s)"
# The statements of one write cycle and of one read cycle on a session that holds a result.
WRITE_CYCLE = [IDENTITY, "BEGIN", ARM, WRITE, XID_SQL, "COMMIT", TAKE, IDENTITY]
READ_CYCLE = [direct.VALIDATION_SQL, BEGIN_READ, direct.RECEIPTS_SQL, "COMMIT", direct.VALIDATION_SQL]


def sql_error(code):
    # psycopg2.Error.pgcode is read-only; a subclass supplies the code.
    return type("ScriptedError", (direct.psycopg2.Error,), {"pgcode": code})("scripted")


def lsn_text(value):
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"


def exact_token(request):
    return (f"TXA1:v2:exact:{SYSTEM}:{DATABASE}:2:{XID}:{lsn_text(START)}:{lsn_text(END)}:"
            f"820000000001000000:{lineage.ancestry_digest(((1, FORK),))}:{request}")


# One row of the negotiation statement from the backend of these tests.
answer = partial(negotiation_answer, SYSTEM, DATABASE, BACKEND, STARTED)
READY = answer()
UNPROVED = answer(state="PROTOCOL_UNPROVED")
UNQUALIFIED = answer(state="SERVER_VERSION_UNQUALIFIED", capabilities=())


class Declarations:
    """The operator's file with one writer and one reader."""

    def load(self):
        endpoints = {label: declared.Endpoint(label, "direct", f"{label}.invalid", "127.0.0.1", 27001,
                                              Path("/ca"), None) for label in ("writer", "reader")}
        return declared.Declaration("writer", "postgres", AUTHORITY, MappingProxyType(endpoints),
                                    (64768, 131, 640, 1, 1, "ab" * 32), MappingProxyType({}))


class Server:
    """One backend.  The answers of the negotiation statement, of validate and of arm follow a script."""

    def __init__(self, negotiations, *, writer, validations=(), arms=(), failing=None, identity=None,
                 pid=BACKEND, on_negotiate=None):
        self.negotiations, self.validations, self.arms = list(negotiations), list(validations), list(arms)
        self.writer, self.failing, self.pid, self.on_negotiate = writer, failing or {}, pid, on_negotiate
        self.row = identity or (str(SYSTEM), DATABASE, BACKEND, STARTED, not writer)
        self.file = tempfile.TemporaryFile()
        self.info = SimpleNamespace(ssl_in_use=True, transaction_status=0)
        self.autocommit, self.closed = False, False
        self.statements, self.requests = [], []

    def fileno(self):
        return self.file.fileno()

    def get_backend_pid(self):
        return self.pid

    def close(self):
        self.closed = True

    def cursor(self):
        return Cursor(self)

    def cycle(self):
        """The statements since the last call."""
        sent, self.statements = self.statements, []
        return sent

    def answer(self, sql, params):
        self.statements.append(sql)
        code = self.failing.get(sql)
        if code is not None:
            raise sql_error(code)
        if sql == NEGOTIATE:
            if self.on_negotiate is not None:
                self.on_negotiate()
            scripted = self.negotiations.pop(0)
            if isinstance(scripted, Exception):
                raise scripted
            return scripted
        if sql == REPEAT:
            return (1,)
        if sql == IDENTITY:
            return self.row
        if sql == direct.VALIDATION_SQL:
            outcome = self.validations.pop(0)
            return (*self.row, outcome, lsn_text(REPLAYED), 2, lsn_text(REPLAYED), 2, 2,
                    f"1\t{lsn_text(FORK)}\tno recovery target specified\n")
        if sql == direct.RECEIPTS_SQL:
            return "760:760:", STARTED, [[params[0][0], "op", str(XID)]]
        if sql == ARM:
            self.requests.append(params[0])
            return (self.arms.pop(0) if self.arms else "ARMED",)
        if sql == WRITE:
            return ("CAPTURED",)
        if sql == XID_SQL:
            return (str(XID),)
        if sql == TAKE:
            return (exact_token(params[0]),)
        if sql == "COMMIT":
            return "COMMIT"
        return None


class Cursor:
    def __init__(self, server):
        self.server, self.row, self.statusmessage = server, None, None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    @property
    def description(self):
        return None if self.row is None else [("column",)]

    def execute(self, sql, params=None):
        result = self.server.answer(sql, params)
        if isinstance(result, str):
            self.statusmessage = result
        else:
            self.row = result

    def fetchone(self):
        return self.row


def open_session(test, server, kind=None):
    """The session of the client on a scripted backend, as the lab fixture builds it."""
    test.addCleanup(server.file.close)
    declaration = Declarations().load()
    endpoint = declaration.endpoint("writer" if server.writer else "reader", writer=server.writer)
    return (kind or traced.TracedSession)(Declarations(), server, endpoint, declaration, server.writer)


def refused(test, server, kind=None):
    with test.assertRaises(Refusal) as refusal:
        open_session(test, server, kind)
    return refusal.exception.outcome


class OpeningTests(unittest.TestCase):
    def test_negotiation_is_the_first_statement_of_a_session(self):
        for writer in (True, False):
            with self.subTest(writer=writer):
                server = Server([READY], writer=writer)
                session = open_session(self, server)
                self.assertEqual([NEGOTIATE, IDENTITY], server.statements)
                self.assertTrue(server.autocommit)
                self.assertEqual("ready", session._negotiation.state)
                self.assertEqual((negotiation.Incarnation(SYSTEM, DATABASE, BACKEND, STARTED_US, RANDOM),
                                  "txa_role", "txa_role"), session._negotiation.key)
                # The lab audits read the trace of a session; the negotiation adds no phase to it.
                self.assertEqual([], session.trace)

    def test_every_vector_decides_a_session_before_any_other_statement(self):
        """A refusal comes before the identity statement, which calls validate."""
        cases = [vector for vector in vectors.load_vectors()["negotiation"] if "error" not in vector]
        self.assertGreater(len(cases), 50)
        for vector in cases:
            for writer in (True, False):
                expected = vector["write" if writer else "read"]
                if expected == "REPEAT":
                    continue
                with self.subTest(vector=vector["name"], writer=writer):
                    row = list(vectors.negotiation_row(vector))
                    if expected == "PROCEED":
                        # The answer names the backend of this session.
                        document = json.loads(row[0])
                        document["incarnation"].update(system_identifier=str(SYSTEM), database_oid=DATABASE,
                                                       backend_pid=BACKEND, backend_start_us=STARTED_US)
                        row[0] = json.dumps(document)
                    server = Server([tuple(row)], writer=writer)
                    kind = traced.TracedSession
                    if vector.get("required"):
                        kind = type("Requiring", (kind,), {"_required": frozenset(vector["required"])})
                    if expected == "PROCEED":
                        open_session(self, server, kind)
                        self.assertEqual([NEGOTIATE, IDENTITY], server.statements)
                    else:
                        self.assertEqual(expected, refused(self, server, kind))
                        self.assertEqual([NEGOTIATE], server.statements)

    def test_a_writer_answered_protocol_unproved_repeats_once(self):
        server = Server([UNPROVED, READY], writer=True)
        session = open_session(self, server)
        self.assertEqual([NEGOTIATE, REPEAT, NEGOTIATE, IDENTITY], server.statements)
        self.assertEqual("ready", session._negotiation.state)

    def test_a_second_protocol_unproved_refuses_the_writer(self):
        server = Server([UNPROVED, UNPROVED, READY], writer=True)
        self.assertEqual("UNSUPPORTED:PROTOCOL_UNPROVED", refused(self, server))
        self.assertEqual([NEGOTIATE, REPEAT, NEGOTIATE], server.statements)

    def test_the_repetition_is_decided_again_in_full(self):
        server = Server([UNPROVED, UNQUALIFIED], writer=True)
        self.assertEqual("UNSUPPORTED:SERVER_VERSION_UNQUALIFIED", refused(self, server))
        self.assertEqual([NEGOTIATE, REPEAT, NEGOTIATE], server.statements)

    def test_the_answer_must_name_the_backend_of_the_session(self):
        others = dict(pid=answer(backend_pid=BACKEND + 1),
                      start=answer(backend_start_us=STARTED_US + 1),
                      system=answer(system_identifier=str(SYSTEM + 1)),
                      database=answer(database_oid=DATABASE + 1))
        for name, other in others.items():
            with self.subTest(differs=name):
                server = Server([other], writer=True)
                self.assertEqual("TOPOLOGY_CHANGED", refused(self, server))
                self.assertEqual([NEGOTIATE, IDENTITY], server.statements)

    def test_the_identity_checks_keep_their_outcomes(self):
        elsewhere = Server([answer(system_identifier=str(SYSTEM + 1))], writer=True,
                           identity=(str(SYSTEM + 1), DATABASE, BACKEND, STARTED, False))
        self.assertEqual("CLUSTER_MISMATCH", refused(self, elsewhere))
        standby = Server([READY], writer=True, identity=(str(SYSTEM), DATABASE, BACKEND, STARTED, True))
        self.assertEqual("TOPOLOGY_CHANGED", refused(self, standby))

    def test_the_session_without_tls_sends_nothing(self):
        server = Server([READY], writer=True)
        server.info.ssl_in_use = False
        self.assertEqual("AUTHORITY_UNKNOWN", refused(self, server))
        self.assertEqual([], server.statements)


class ClientTests(unittest.TestCase):
    """The outcome that DirectClient.open gives when the negotiation statement fails."""

    def open(self, server, *, deadline=None):
        self.addCleanup(server.file.close)
        client = traced.TracedClient(Declarations(), user="u", passfile="/p")
        with mock.patch.object(direct.DirectClient, "_connect", return_value=server):
            with self.assertRaises(Refusal) as refusal:
                with client.open(None if server.writer else "reader", writer=server.writer, deadline=deadline):
                    self.fail("the session opened")
        return refusal.exception.outcome

    def test_statement_errors_follow_the_vectors(self):
        cases = [vector for vector in vectors.load_vectors()["negotiation"] if "error" in vector]
        self.assertGreater(len(cases), 10)
        for vector in cases:
            for writer in (True, False):
                with self.subTest(vector=vector["name"], writer=writer):
                    server = Server([sql_error(vector["error"])], writer=writer)
                    self.assertEqual(vector["write" if writer else "read"], self.open(server))
                    self.assertEqual([NEGOTIATE], server.statements)
                    # After an error the backend is discarded.
                    self.assertTrue(server.closed)

    def test_an_error_of_the_repeated_statement_is_mapped_in_the_same_way(self):
        server = Server([UNPROVED], writer=True, failing={REPEAT: "57014"})
        self.assertEqual("CANCELLED", self.open(server))
        self.assertEqual([NEGOTIATE, REPEAT], server.statements)

    def test_errors_of_the_identity_statement_keep_their_outcomes(self):
        for code, outcome in (("42501", "UNSUPPORTED"), ("XX000", "AUTHORITY_UNKNOWN")):
            with self.subTest(code=code):
                server = Server([READY], writer=False, failing={IDENTITY: code})
                self.assertEqual(outcome, self.open(server))

    def test_a_deadline_that_passes_during_the_negotiation_is_a_timeout(self):
        now = [100.0]
        deadline = direct.Deadline(5, clock=lambda: now[0])

        def late():
            now[0] += 10

        for name, scripted in (("cancel", sql_error("57014")), ("lost", sql_error(None)),
                               ("refusal", UNQUALIFIED)):
            with self.subTest(answer=name):
                now[0] = 100.0
                server = Server([scripted], writer=True, on_negotiate=late)
                # No watchdog thread: the scripted clock is what the test moves.
                with mock.patch.object(direct, "_watching", lambda *args: mock.MagicMock()):
                    outcome = self.open(server, deadline=deadline)
                self.assertEqual("TIMEOUT", outcome)

    def test_after_a_late_ready_answer_the_first_cycle_is_a_timeout_and_sends_nothing(self):
        now = [100.0]
        deadline = direct.Deadline(5, clock=lambda: now[0])
        server = Server([READY], writer=True, on_negotiate=lambda: now.__setitem__(0, 110.0))
        self.addCleanup(server.file.close)
        client = traced.TracedClient(Declarations(), user="u", passfile="/p")
        # No watchdog thread: the scripted clock is what the test moves.
        watchdog = mock.MagicMock()
        watchdog.return_value.fired = False
        with mock.patch.object(direct.DirectClient, "_connect", return_value=server), \
                mock.patch.object(direct, "_watching", lambda *args: mock.MagicMock()), \
                mock.patch.object(direct, "_Watchdog", watchdog):
            with client.open(writer=True, deadline=deadline) as session:
                self.assertEqual("TIMEOUT", session.capture("request", "op").outcome)
        self.assertEqual([NEGOTIATE, IDENTITY], server.statements)


class CycleTests(unittest.TestCase):
    def test_a_write_cycle_sends_no_load_statement_and_no_second_negotiation(self):
        server = Server([READY], writer=True)
        session = open_session(self, server)
        self.assertEqual([NEGOTIATE, IDENTITY], server.cycle())
        for request in ("first", "second"):
            result = session.capture(request, "op")
            self.assertEqual(("EXACT", exact_token(request)), (result.outcome, result.token))
            self.assertEqual(WRITE_CYCLE, server.cycle())
        self.assertFalse([sql for sql in WRITE_CYCLE if "probe_version" in sql or "negotiate" in sql])

    def test_a_read_cycle_sends_no_second_negotiation(self):
        server = Server([READY], writer=False, validations=["COVERED"] * 4)
        session = open_session(self, server)
        server.cycle()
        for _ in range(2):
            result = session.protected_read("dependency", exact_token("dependency"))
            self.assertEqual("SATISFIED", result.outcome)
            self.assertEqual(READ_CYCLE, server.cycle())

    def test_protocol_unproved_does_not_concern_a_reader_and_is_not_kept(self):
        server = Server([UNPROVED, READY], writer=False, validations=["COVERED"] * 6)
        session = open_session(self, server)
        self.assertEqual([NEGOTIATE, IDENTITY], server.cycle())
        token = exact_token("dependency")
        # The first cycle rests on the answer of this backend; the next one asks again.
        self.assertEqual("SATISFIED", session.protected_read("dependency", token).outcome)
        self.assertEqual(READ_CYCLE, server.cycle())
        self.assertEqual("SATISFIED", session.protected_read("dependency", token).outcome)
        self.assertEqual([NEGOTIATE, *READ_CYCLE], server.cycle())
        # The second answer is ready and is kept.
        self.assertEqual("SATISFIED", session.protected_read("dependency", token).outcome)
        self.assertEqual(READ_CYCLE, server.cycle())

    def test_an_arm_refusal_with_a_state_reason_ends_the_kept_result(self):
        for reply, ends in (("UNSUPPORTED:PROTOCOL_UNPROVED", True),
                            ("UNSUPPORTED:SERVER_VERSION_UNQUALIFIED", True),
                            ("UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS", False),
                            ("UNSUPPORTED:WRITER_REQUIRED", False)):
            with self.subTest(reply=reply):
                server = Server([READY], writer=True, arms=[reply])
                session = open_session(self, server)
                self.assertEqual(reply, session.capture("request", "op").outcome)
                self.assertIs(ends, session._negotiation is None)

    def test_a_validate_refusal_ends_the_kept_result_and_the_next_cycle_negotiates_first(self):
        server = Server([READY, UNQUALIFIED], writer=False, validations=["UNSUPPORTED"])
        session = open_session(self, server)
        server.cycle()
        token = exact_token("dependency")
        self.assertEqual("UNSUPPORTED", session.protected_read("dependency", token).outcome)
        self.assertEqual([direct.VALIDATION_SQL], server.cycle())
        self.assertIsNone(session._negotiation)
        # The next cycle on this backend negotiates before it validates, and is refused there.
        self.assertEqual("UNSUPPORTED:SERVER_VERSION_UNQUALIFIED",
                         session.protected_read("dependency", token).outcome)
        self.assertEqual([NEGOTIATE], server.cycle())

    def test_other_validate_outcomes_keep_the_result(self):
        server = Server([READY], writer=False, validations=["HISTORY_UNKNOWN", "COVERED", "COVERED"])
        session = open_session(self, server)
        server.cycle()
        token = exact_token("dependency")
        self.assertEqual("HISTORY_UNKNOWN", session.protected_read("dependency", token).outcome)
        self.assertEqual("SATISFIED", session.protected_read("dependency", token).outcome)
        self.assertNotIn(NEGOTIATE, server.cycle())

    def test_a_later_answer_of_another_incarnation_ends_the_cycle(self):
        other = answer(random="6f" * 16)
        server = Server([READY, other], writer=False, validations=["UNSUPPORTED"])
        session = open_session(self, server)
        token = exact_token("dependency")
        session.protected_read("dependency", token)
        server.cycle()
        self.assertEqual("TOPOLOGY_CHANGED", session.protected_read("dependency", token).outcome)
        self.assertEqual([NEGOTIATE], server.cycle())

    def test_an_error_of_a_later_negotiation_ends_the_cycle_and_the_session(self):
        server = Server([READY, sql_error("42883")], writer=False, validations=["UNSUPPORTED"])
        session = open_session(self, server)
        token = exact_token("dependency")
        session.protected_read("dependency", token)
        self.assertEqual("UNSUPPORTED:42883", session.protected_read("dependency", token).outcome)
        self.assertTrue(server.closed)

    def test_a_negotiation_is_never_sent_inside_a_transaction_block(self):
        server = Server([READY, READY], writer=True)
        session = open_session(self, server)
        server.cycle()
        session._negotiation = None
        server.info.transaction_status = 2  # inside a transaction block
        with self.assertRaises(Refusal) as refusal:
            session._negotiated()
        self.assertEqual("UNSUPPORTED", refusal.exception.outcome)
        self.assertEqual([], server.cycle())

    def test_a_later_negotiation_of_a_writer_comes_before_begin(self):
        server = Server([READY, READY], writer=True)
        session = open_session(self, server)
        server.cycle()
        session._negotiation = None
        self.assertEqual("EXACT", session.capture("request", "op").outcome)
        self.assertEqual([NEGOTIATE, *WRITE_CYCLE], server.cycle())


class Recording:
    """A connection of the fixture's superuser that records the statements and answers none."""

    def __init__(self):
        self.statements = []

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    description, rowcount = None, 1

    def execute(self, sql, params=None):
        self.statements.append(" ".join(sql.split()))


class FixtureGrantTests(unittest.TestCase):
    """Every laboratory role that opens client sessions may execute the negotiation function."""

    def statements(self, kind, **attributes):
        recording = Recording()
        node = SimpleNamespace(connection=lambda: contextlib.nullcontext(recording))
        fixture = kind.__new__(kind)
        fixture.__dict__.update(attributes, evidence=mock.MagicMock())
        # The fixture creates its probe role with this text; any will do here.
        setattr(fixture, "password", "x")
        base = kind.__mro__[1]
        with mock.patch.object(base, "init_writer", lambda self, name: node), \
                mock.patch.object(application, "need_oracle", lambda *args: None), \
                mock.patch.object(application, "settle_catalogs", lambda conn: None):
            kind.init_writer(fixture, "writer")
        return recording.statements

    def granted(self, statements):
        """The roles that a GRANT statement of the fixture lets execute the function."""
        roles = set()
        for sql in statements:
            if sql.startswith("GRANT EXECUTE ON FUNCTION") and "txanchor.negotiate()" in sql:
                roles.update(role.strip() for role in sql.rsplit(" TO ", 1)[1].split(","))
        return roles

    def test_the_client_role_of_the_direct_fixture(self):
        statements = self.statements(traced.ProtocolFixture, barrier=False)
        self.assertEqual({"txanchor_client"}, self.granted(statements))
        # The diagnostics role does not negotiate.
        self.assertIn("GRANT EXECUTE ON FUNCTION txanchor.history() TO txanchor_diagnostics", statements)

    def test_the_writer_and_reader_roles_of_the_application_fixture(self):
        statements = self.statements(application.ApplicationFixture,
                                     app_passwords={application.APP_WRITER: "x", application.APP_READER: "y"})
        self.assertEqual({application.APP_WRITER, application.APP_READER}, self.granted(statements))


if __name__ == "__main__":
    unittest.main()
