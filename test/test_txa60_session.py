"""TXA-60: the direct session of the laboratory client negotiates the contract.

A session sets its state, then negotiates, before every call of validate or arm.  These tests run the
client's own session, read cycle and write cycle against scripted server answers; they need no server.
"""

import contextlib
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
import scripted_backend as sb  # noqa: E402
from scripted_backend import (  # noqa: E402
    Backend, Clock, Deadline, Script, exact_token, opened, refused, sql_error, statements, traced,
)

application = sb.application_fixture
SESSION, NEGOTIATE, REPEAT = statements.SESSION_SQL, statements.NEGOTIATE_SQL, statements.REPEAT_SQL
IDENTITY = statements.IDENTITY_SQL
ROLE, OBSERVE = sb.receipts.READER_ROLE_SQL, statements.OBSERVE_SQL
DEPENDENCY = exact_token("dependency")
# The statements of one write cycle and of one read cycle on a session that holds a result.
WRITE_CYCLE = ["BEGIN", statements.ARM_SQL, sb.receipts.WRITE_SQL, statements.TRANSACTION_ID_SQL, "COMMIT",
               statements.TAKE_SQL]
READ_CYCLE = [ROLE, OBSERVE, statements.BEGIN_READ["read committed"], sb.receipts.ReceiptRead.statement, "COMMIT",
              OBSERVE]
UNPROVED = sb.negotiation_answer(state="PROTOCOL_UNPROVED")
UNQUALIFIED = sb.negotiation_answer(state="SERVER_VERSION_UNQUALIFIED", capabilities=())


def vectors(*, errors):
    return [vector for vector in sb.vectors.load_vectors()["negotiation"] if ("error" in vector) is errors]


class OpeningTests(unittest.TestCase):
    def test_negotiation_is_the_first_statement_of_the_protocol(self):
        for writer in (True, False):
            with self.subTest(writer=writer):
                backend = Backend(writer=writer)
                session, _ = opened(self, backend)
                self.assertEqual([SESSION, NEGOTIATE, IDENTITY], backend.statements())
                kept = session._backend._kept
                self.assertEqual(("ready", (session._backend.incarnation, "txa_role", "txa_role")),
                                 (kept.state, kept.key))
                # The lab audits read the trace of a session; the negotiation adds no phase to it.
                self.assertEqual([], session.trace)

    def test_every_vector_decides_a_session_before_any_call_of_the_protocol(self):
        """A refusal comes before the identity statement, which calls validate."""
        cases = vectors(errors=False)
        self.assertGreater(len(cases), 50)
        for vector in cases:
            for writer in (True, False):
                expected = vector["write" if writer else "read"]
                if expected == "REPEAT":
                    continue
                with self.subTest(vector=vector["name"], writer=writer):
                    row = list(sb.vectors.negotiation_row(vector))
                    if expected == "PROCEED":
                        # The answer names the backend of this session.
                        document = json.loads(row[0])
                        document["incarnation"] = json.loads(sb.negotiation_answer()[0])["incarnation"]
                        row[0] = json.dumps(document)
                    backend = Backend(writer=writer, negotiations=[tuple(row)])
                    words = frozenset(vector.get("required", ()))
                    required = mock.patch.object(sb.client, "VerifiedBackend",
                                                 lambda *args, writer: sb.leases.VerifiedBackend(
                                                     *args, writer=writer, required=words))
                    with required:
                        if expected == "PROCEED":
                            opened(self, backend)
                            self.assertEqual([SESSION, NEGOTIATE, IDENTITY], backend.statements())
                        else:
                            self.assertEqual(expected, refused(self, backend))
                            self.assertEqual([SESSION, NEGOTIATE], backend.statements())
                            self.assertTrue(backend.closed)

    def test_a_writer_answered_protocol_unproved_repeats_once(self):
        backend = Backend(writer=True, negotiations=[UNPROVED])
        session, _ = opened(self, backend)
        self.assertEqual([SESSION, NEGOTIATE, REPEAT, NEGOTIATE, IDENTITY], backend.statements())
        self.assertEqual("ready", session._backend._kept.state)

    def test_a_second_protocol_unproved_refuses_the_writer(self):
        backend = Backend(writer=True, negotiations=[UNPROVED, UNPROVED])
        self.assertEqual("UNSUPPORTED:PROTOCOL_UNPROVED", refused(self, backend))
        self.assertEqual([SESSION, NEGOTIATE, REPEAT, NEGOTIATE], backend.statements())

    def test_the_repetition_is_decided_again_in_full(self):
        backend = Backend(writer=True, negotiations=[UNPROVED, UNQUALIFIED])
        self.assertEqual("UNSUPPORTED:SERVER_VERSION_UNQUALIFIED", refused(self, backend))
        self.assertEqual([SESSION, NEGOTIATE, REPEAT, NEGOTIATE], backend.statements())

    def test_the_answer_must_name_the_backend_of_the_session(self):
        others = dict(pid=dict(backend_pid=sb.BACKEND + 1), start=dict(backend_start_us=1),
                      system=dict(system_identifier=str(sb.SYSTEM + 1)), database=dict(database_oid=sb.DATABASE + 1),
                      random=dict(random="6f" * 16))
        for name, members in others.items():
            with self.subTest(differs=name):
                backend = Backend(writer=True, negotiations=[sb.negotiation_answer(**members)])
                self.assertEqual("TOPOLOGY_CHANGED", refused(self, backend))
                self.assertEqual([SESSION, NEGOTIATE, IDENTITY], backend.statements())


class ClientTests(unittest.TestCase):
    """The outcome that DirectClient.open gives when the negotiation statement fails."""

    def test_statement_errors_follow_the_vectors(self):
        cases = vectors(errors=True)
        self.assertGreater(len(cases), 10)
        for vector in cases:
            for writer in (True, False):
                with self.subTest(vector=vector["name"], writer=writer):
                    backend = Backend(writer=writer, answers={NEGOTIATE: sql_error(vector["error"])})
                    self.assertEqual(vector["write" if writer else "read"], refused(self, backend))
                    self.assertEqual([SESSION, NEGOTIATE], backend.statements())
                    # After an error the backend is discarded.
                    self.assertTrue(backend.closed)

    def test_an_error_of_the_repeated_statement_is_mapped_in_the_same_way(self):
        backend = Backend(writer=True, negotiations=[UNPROVED], answers={REPEAT: sql_error("57014")})
        self.assertEqual("CANCELLED", refused(self, backend))
        self.assertEqual([SESSION, NEGOTIATE, REPEAT], backend.statements())

    def test_a_deadline_that_passes_during_the_negotiation_is_a_timeout(self):
        for name, answer in (("cancel", sql_error("57014")), ("lost", sql_error(None)), ("refusal", UNQUALIFIED)):
            with self.subTest(answer=name):
                clock = Clock()

                def late(params):
                    clock.now += 10
                    return answer

                backend = Backend(writer=True, answers={NEGOTIATE: late})
                self.assertEqual("TIMEOUT", refused(self, backend, deadline=Deadline(5, clock=clock)))

    def test_after_a_late_ready_answer_the_session_does_not_open(self):
        clock = Clock()

        def late(params):
            clock.now += 10

        backend = Backend(writer=True, answers={NEGOTIATE: late})
        self.assertEqual("TIMEOUT", refused(self, backend, deadline=Deadline(5, clock=clock)))
        self.assertEqual([SESSION, NEGOTIATE], backend.statements())


class CycleTests(unittest.TestCase):
    def test_a_write_cycle_sends_no_load_statement_and_no_second_negotiation(self):
        backend = Backend(writer=True)
        session, _ = opened(self, backend)
        backend.statements()
        for request in ("first", "second"):
            result = session.capture(request, "op")
            self.assertEqual(("EXACT", exact_token(request)), (result.outcome, result.token))
            self.assertEqual(WRITE_CYCLE, backend.statements())
        self.assertFalse([sql for sql in WRITE_CYCLE if "probe_version" in sql or "negotiate" in sql])

    def read(self, session):
        return session.protected_read("dependency", DEPENDENCY).outcome

    def test_a_read_cycle_sends_no_second_negotiation(self):
        backend = Backend()
        session, _ = opened(self, backend)
        backend.statements()
        for _ in range(2):
            self.assertEqual("SATISFIED", self.read(session))
            self.assertEqual(READ_CYCLE, backend.statements())

    def test_protocol_unproved_does_not_concern_a_reader_and_is_not_kept(self):
        backend = Backend(negotiations=[UNPROVED])
        session, _ = opened(self, backend)
        self.assertEqual([SESSION, NEGOTIATE, IDENTITY], backend.statements())
        # The first cycle rests on the answer of this backend; the next one asks again.
        self.assertEqual("SATISFIED", self.read(session))
        self.assertEqual(READ_CYCLE, backend.statements())
        self.assertEqual("SATISFIED", self.read(session))
        self.assertEqual([NEGOTIATE, *READ_CYCLE], backend.statements())
        # The second answer is ready and is kept.
        self.assertEqual("SATISFIED", self.read(session))
        self.assertEqual(READ_CYCLE, backend.statements())

    def test_an_arm_refusal_with_a_state_reason_ends_the_kept_result(self):
        for reply, ends in (("UNSUPPORTED:PROTOCOL_UNPROVED", True),
                            ("UNSUPPORTED:SERVER_VERSION_UNQUALIFIED", True),
                            ("UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS", False),
                            ("UNSUPPORTED:WRITER_REQUIRED", False)):
            with self.subTest(reply=reply):
                session, _ = opened(self, Backend(writer=True, answers={statements.ARM_SQL: (reply,)}))
                result = session.capture("request", "op")
                self.assertEqual((reply, "NOT_COMMITTED"), (result.outcome, result.state))
                self.assertIs(ends, session._backend._kept is None)

    def test_a_validate_refusal_ends_the_kept_result_and_the_next_cycle_negotiates_first(self):
        backend = Backend(validations=[("UNSUPPORTED", sb.REPLAYED)])
        backend.negotiations = [backend.negotiation(), UNQUALIFIED]
        session, _ = opened(self, backend)
        backend.statements()
        self.assertEqual("UNSUPPORTED", self.read(session))
        self.assertEqual([ROLE, OBSERVE], backend.statements())
        self.assertIsNone(session._backend._kept)
        # The next cycle on this backend negotiates before it validates, and is refused there.
        self.assertEqual("UNSUPPORTED:SERVER_VERSION_UNQUALIFIED", self.read(session))
        self.assertEqual([NEGOTIATE], backend.statements())

    def test_other_validate_outcomes_keep_the_result(self):
        backend = Backend(validations=[("HISTORY_UNKNOWN", sb.REPLAYED), sb.COVERED])
        session, _ = opened(self, backend)
        backend.statements()
        self.assertEqual("HISTORY_UNKNOWN", self.read(session))
        self.assertEqual("SATISFIED", self.read(session))
        self.assertNotIn(NEGOTIATE, backend.statements())

    def test_an_error_of_a_later_negotiation_ends_the_cycle_and_the_session(self):
        backend = Backend(validations=[("UNSUPPORTED", sb.REPLAYED)],
                          answers={NEGOTIATE: Script(None, sql_error("42883"))})
        session, _ = opened(self, backend)
        self.read(session)
        self.assertEqual("UNSUPPORTED:42883", self.read(session))
        self.assertTrue(backend.closed)

    def test_a_negotiation_is_never_sent_inside_a_transaction_block(self):
        backend = Backend(writer=True)
        session, _ = opened(self, backend)
        backend.statements()
        session._backend.forget_negotiation()
        backend.info.transaction_status = sb.INTRANS
        with self.assertRaises(sb.Refusal) as refusal:
            session._backend.negotiated()
        self.assertEqual("UNSUPPORTED", refusal.exception.outcome)
        self.assertEqual([], backend.statements())

    def test_a_later_negotiation_of_a_writer_comes_before_begin(self):
        backend = Backend(writer=True)
        session, _ = opened(self, backend)
        backend.statements()
        session._backend.forget_negotiation()
        self.assertEqual("EXACT", session.capture("request", "op").outcome)
        self.assertEqual([NEGOTIATE, *WRITE_CYCLE], backend.statements())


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
        # The fixture creates its own roles with these texts; any will do here.
        fixture.passwords = {traced.PROBE_USER: "x", traced.READER_USER: "y"}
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
        self.assertEqual({"txanchor_client", "txanchor_reader"}, self.granted(statements))
        # The diagnostics role does not negotiate.
        self.assertIn("GRANT EXECUTE ON FUNCTION txanchor.history() TO txanchor_diagnostics", statements)

    def test_the_reader_of_the_direct_fixture_holds_no_call_of_the_write_protocol(self):
        statements = [sql for sql in self.statements(traced.ProtocolFixture, barrier=False)
                      if sql.startswith("GRANT ") and "txanchor_reader" in sql]
        self.assertIn(f"GRANT txanchor_reader TO {traced.READER_USER}", statements)
        for call in ("arm(", "take_commit_token(", "capture_write("):
            self.assertFalse([sql for sql in statements if call in sql])

    def test_the_writer_and_reader_roles_of_the_application_fixture(self):
        statements = self.statements(application.ApplicationFixture,
                                     app_passwords={application.APP_WRITER: "x", application.APP_READER: "y"})
        self.assertEqual({application.APP_WRITER, application.APP_READER}, self.granted(statements))


if __name__ == "__main__":
    unittest.main()
