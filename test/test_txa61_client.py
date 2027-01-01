"""TXA-61: what a request gets back from the client, for both of its callers.

The receipt workload and the application table call the same cycle.  Around it the client keeps the
deadline, the bounds, the envelope and the counters.  A workload's own check comes after the cycle
and can only refuse, and the last look at the deadline comes after both."""

import dataclasses
import functools
import os
import signal
import sys
import threading
import time
import types
import unittest
from decimal import Decimal
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
import scripted_backend as sb  # noqa: E402
from scripted_backend import (  # noqa: E402
    Backend, Client, Clock, Deadline, Due, Script, exact_token, opened, statements,
)

DEPENDENCY = exact_token("dependency")
SHORT, SLACK = 0.2, 1.5
# What no part around the cycle can say: a decision of the cycle, a code that nobody knows, no code at
# all, or a text in place of a reason.
FOREIGN = [sb.Refusal(code, "WHY") for code in (
    "SATISFIED", "DIVERGED", "EXACT", "COMMITTED_NO_TOKEN", "COMMIT_UNKNOWN", "LEASE_LOST", "timeout", None, 7)]
FOREIGN += [sb.Refusal("UNSUPPORTED", "the server's own text"), KeyError("a defect"), TypeError(), AssertionError()]


class Caller:
    """One of the two callers of the client, with the same three calls."""

    def __init__(self, name):
        self.name = name
        self.read_sql = sb.receipts.ReceiptRead.statement if name == "receipt" else sb.application._RowRead.statement
        self.write_sql = sb.receipts.WRITE_SQL if name == "receipt" else sb.application.WRITE_SQL["insert"]

    def facade(self, session):
        return sb.application._ApplicationSession(session, "issuer")

    def dependency(self, issued=sb.LINEAGE[2], token=DEPENDENCY):
        return sb.application._Dependency(token, "issuer", issued)

    def read(self, session, **options):
        if self.name == "receipt":
            options.setdefault("lineage", sb.LINEAGE[2])
            return session.protected_read("dependency", DEPENDENCY, **options)
        return self.facade(session).read(self.dependency(options.pop("lineage", sb.LINEAGE[2])), sb.KEY, **options)

    def write(self, session, **options):
        if self.name == "receipt":
            return session.capture("request", "op", **options)
        return self.facade(session).capture("request", "insert", sb.KEY, 7, **options)

    @staticmethod
    def rows(result):
        return result.receipt if isinstance(result, sb.client.ReadResult) else result.rows

    @staticmethod
    def token(result):
        if isinstance(result, sb.client.CaptureResult):
            return result.token
        return result.dependency.token if result.dependency else None


CALLERS = [Caller("receipt"), Caller("application")]


def both(test):
    """Run a test once for each caller."""
    @functools.wraps(test)
    def run(self):
        for caller in CALLERS:
            with self.subTest(caller=caller.name):
                test(self, caller)
    return run


class EnvelopeTests(unittest.TestCase):
    @both
    def test_a_satisfied_read_names_what_it_rests_on(self, caller):
        session, _ = opened(self, Backend())
        result = caller.read(session)
        envelope = result.envelope
        self.assertEqual(("SATISFIED", "SATISFIED", True, "issuing-lineage"),
                         (result.outcome, envelope.core, envelope.in_time, envelope.binding))
        self.assertIsNotNone(caller.rows(result))
        self.assertEqual(sb.Declarations().revision(), envelope.authority)
        self.assertEqual(("reader", session._backend.incarnation, sb.lineage.Point(sb.REPLAYED, 2),
                          sb.lineage.Point(sb.REPLAYED, 2)), dataclasses.astuple(envelope.validity)[:1] +
                         (envelope.validity.incarnation, envelope.validity.completed, envelope.validity.started))
        self.assertEqual(sb.outcomes.PROFILE, envelope.profile)

    @both
    def test_a_refused_read_has_no_rows_and_names_no_observation(self, caller):
        session, _ = opened(self, Backend(validations=[sb.BEHIND]))
        result = caller.read(session)
        self.assertEqual(("BEHIND", None, None, None), (result.outcome, caller.rows(result),
                                                        result.envelope.authority, result.envelope.validity))

    @both
    def test_a_committed_write_names_its_state(self, caller):
        session, _ = opened(self, Backend(writer=True))
        result = caller.write(session)
        self.assertEqual(("EXACT", "COMMITTED", "EXACT", "issuing-lineage"),
                         (result.outcome, result.state, result.envelope.core, result.envelope.binding))
        self.assertEqual(exact_token("request"), caller.token(result))

    @both
    def test_a_result_names_the_backend_that_served_it(self, caller):
        """Whatever the outcome.  Without a cycle no backend served the request."""
        for writer, validations in ((False, [sb.COVERED]), (False, [sb.BEHIND]), (True, [sb.COVERED])):
            session, _ = opened(self, Backend(writer=writer, validations=validations))
            call = caller.write if writer else caller.read
            result = call(session)
            self.assertIsNotNone(session._backend.incarnation)
            self.assertEqual(session._backend.incarnation, result.envelope.incarnation)
            with session._backend.lease(Deadline(5)):
                self.assertIsNone(call(session).envelope.incarnation)

    @both
    def test_a_write_with_an_answer_of_the_workload_that_is_not_its_own(self, caller):
        for answer in (None, ("UNAVAILABLE:REQUEST_MISMATCH", 0, 0), (0, 0, 0), ("text with spaces: x", 1, 1)):
            backend = Backend(writer=True)
            backend.answers[caller.write_sql] = [answer] if answer else []
            session, _ = opened(self, backend)
            result = caller.write(session)
            self.assertEqual(("WRITE_FAILED", "NOT_COMMITTED", None),
                             (result.outcome, result.state, caller.token(result)))
            self.assertNotIn("COMMIT", backend.statements())

    def test_a_refusal_before_the_session_is_a_result_as_well(self):
        direct = Client(sb.psycopg2.OperationalError("refused"), sb.psycopg2.OperationalError("refused"))
        read = direct.read_once("reader", "dependency", DEPENDENCY, deadline=Deadline(5))
        self.assertEqual(("AUTHORITY_UNKNOWN", "CONNECTION", "dependency"),
                         (read.outcome, read.reason, read.envelope.request))
        write = direct.capture_once("request", "op", deadline=Deadline(5))
        self.assertEqual(("AUTHORITY_UNKNOWN", "NOT_STARTED", "request"),
                         (write.outcome, write.state, write.envelope.request))
        application = sb.application.ApplicationClient(direct, direct)
        expired = Deadline(1, clock=(clock := Clock()))
        clock.now += 1
        read = application.read_once("reader", None, sb.KEY, deadline=expired, request="mine")
        self.assertEqual(("TIMEOUT", "mine"), (read.outcome, read.envelope.request))
        write = application.capture_once("request", "insert", sb.KEY, 1, deadline=expired)
        self.assertEqual(("TIMEOUT", "NOT_STARTED"), (write.outcome, write.state))

    def test_a_result_says_whether_it_was_decided_before_the_deadline(self):
        """Also a result that no cycle decided: a refused connection, a refused opening, a refused argument
        and a request on a session that is open already."""
        def failing(clock, late):
            def dial():
                clock.now += 10 if late else 0
                raise sb.psycopg2.OperationalError("refused")
            return dial

        def one_call(late, writer, application):
            clock = Clock()
            direct = Client(failing(clock, late))
            profile, deadline = sb.application.ApplicationClient(direct, direct), Deadline(5, clock=clock)
            if application:
                return (profile.capture_once("request", "insert", sb.KEY, 1, deadline=deadline) if writer else
                        profile.read_once("reader", CALLERS[1].dependency(), sb.KEY, deadline=deadline))
            return (direct.capture_once("request", "op", deadline=deadline) if writer else
                    direct.read_once("reader", "dependency", DEPENDENCY, deadline=deadline))

        def in_session(late, writer, application):
            clock = Clock()
            session, _ = opened(self, Backend(writer=writer), deadline=Deadline(5, clock=clock))
            clock.now += 10 if late else 0
            facade = CALLERS[1].facade(session)
            if application:
                return (facade.capture("request", "insert", "key", 7) if writer else
                        facade.read(CALLERS[1].dependency(), "key"))
            return (session.capture("request", "op", delivery="push") if writer else
                    session.protected_read("another", DEPENDENCY))

        for call in (one_call, in_session):
            for late in (False, True):
                for writer in (False, True):
                    for application in (False, True):
                        with self.subTest(call.__name__, late=late, writer=writer, application=application):
                            result = call(late, writer, application)
                            self.assertEqual((not late, None), (result.envelope.in_time, result.envelope.core))
                            if writer:
                                self.assertEqual(late, result.expired)

    def test_a_request_that_starts_after_its_deadline_was_not_decided_in_time(self):
        for writer in (False, True):
            clock, backend = Clock(), Backend(writer=writer)
            session, _ = opened(self, backend, deadline=Deadline(5, clock=clock))
            clock.now += 10
            result = CALLERS[0].write(session) if writer else CALLERS[0].read(session)
            self.assertEqual(("TIMEOUT", False), (result.outcome, result.envelope.in_time))

    def test_a_result_without_a_request_of_its_own_names_the_one_of_its_dependency(self):
        session, direct = opened(self, Backend())
        facade, dependency = CALLERS[1].facade(session), CALLERS[1].dependency()
        self.assertEqual("dependency", facade.read(dependency, "key").envelope.request)
        self.assertEqual("mine", facade.read(dependency, "key", request="mine").envelope.request)
        expired = Deadline(1, clock=(clock := Clock()))
        clock.now += 1
        profile = sb.application.ApplicationClient(direct, direct)
        for given, named in ((None, "dependency"), ("mine", "mine")):
            self.assertEqual(named, profile.read_once("reader", dependency, sb.KEY, deadline=expired,
                                                      request=given).envelope.request)
        # What is no dependency, or has no readable token, names nothing.
        for value in (None, DEPENDENCY, CALLERS[1].dependency(token="TXA1:v2:exact:broken")):
            self.assertIsNone(facade.read(value, sb.KEY).envelope.request)

    @both
    def test_a_result_names_the_profile_that_decided_it(self, caller):
        """Also when that profile is not qualified, and for a request that got no session."""
        pooled = sb.outcomes.ActiveProfile("txa-physical/1", "session-pool", "operator-declaration")
        with mock.patch.object(sb.transport.DirectTransport, "adapter", "session-pool"):
            for writer in (False, True):
                session, direct = opened(self, Backend(writer=writer))
                result = caller.write(session) if writer else caller.read(session)
                self.assertEqual(("UNSUPPORTED:PROFILE", pooled), (result.outcome, result.envelope.profile))
            clock = Clock()
            expired = Deadline(1, clock=clock)
            clock.now += 1
            refused = (direct.capture_once("request", "op", deadline=expired),
                       direct.read_once("reader", "dependency", DEPENDENCY, deadline=expired))
            self.assertEqual([("TIMEOUT", pooled)] * 2, [(done.outcome, done.envelope.profile) for done in refused])
        declarations = sb.Declarations()
        declarations.provider = "discovered"
        session, _ = opened(self, Backend(), declarations=declarations)
        self.assertEqual("discovered", caller.read(session).envelope.profile.provider)

    def test_one_call_requests_open_and_close_their_session(self):
        backends = [Backend(writer=True), Backend()]
        for backend in backends:
            self.addCleanup(backend.dispose)
        direct = Client(*backends)
        written = direct.capture_once("dependency", "op", deadline=Deadline(5))
        read = direct.read_once("reader", "dependency", written.token, deadline=Deadline(5), lineage=written.lineage)
        self.assertEqual(("EXACT", "SATISFIED"), (written.outcome, read.outcome))
        self.assertTrue(all(backend.closed for backend in backends))
        self.assertEqual((0, 0), tuple(direct.connections.open(target) for target in ("writer", "reader")))

    def test_a_request_without_a_deadline_is_refused_before_any_contact(self):
        for deadline in (None, 5, "5"):
            declarations = sb.Declarations()
            direct = sb.client.DirectClient(declarations, user="u", passfile="/p")
            with self.assertRaises(sb.Refusal) as refusal:
                with direct.open("reader", deadline=deadline):
                    pass
            self.assertEqual("UNSUPPORTED:DEADLINE_REQUIRED", refusal.exception.outcome)
            self.assertEqual(0, declarations.loads)


class PartTests(unittest.TestCase):
    """The parts around the cycle can only refuse: the workload, the topology provider and the adapter."""

    def judge(self, result, *, core=None, writer=False):
        self.assertEqual(("HISTORY_UNKNOWN", "INTERNAL_ERROR", core, "NOT_STARTED" if writer else None),
                         (result.outcome, result.reason, result.envelope.core, result.envelope.state))
        self.assertIsNone(CALLERS[0].token(result) if writer else CALLERS[0].rows(result))
        self.assertEqual((None, None), (result.envelope.authority, result.envelope.validity))

    def raised(self, error):
        def part(*_args, **_options):
            raise error
        return part

    @both
    def test_a_check_of_the_workload(self, caller):
        operation = sb.receipts.ReceiptRead if caller.name == "receipt" else sb.application._RowRead
        for error in (*FOREIGN, sb.Refusal("WRITE_FAILED")):
            with self.subTest(error=error), mock.patch.object(operation, "check", self.raised(error)):
                session, _ = opened(self, Backend())
                self.judge(caller.read(session), core="SATISFIED")

    @both
    def test_the_registration_of_an_operation(self, caller):
        module = sb.client if caller.name == "receipt" else sb.application
        for writer in (False, True):
            name = {"receipt": ("ReceiptRead", "ReceiptWrite"), "application": ("_RowRead", "_RowWrite")}
            for error in (*FOREIGN, *[sb.Refusal(code) for code in (("BEHIND", "NOT_COVERED") if writer else
                                                                    ("WRITE_FAILED",))]):
                with (self.subTest(writer=writer, error=error),
                      mock.patch.object(module, name[caller.name][writer], self.raised(error))):
                    backend = Backend(writer=writer)
                    session, _ = opened(self, backend)
                    backend.statements()
                    self.judge(caller.write(session) if writer else caller.read(session), writer=writer)
                    self.assertEqual([], backend.statements())
                    self.assertFalse(backend.closed)

    def test_a_registration_that_is_none(self):
        session, _ = opened(self, Backend())
        for registered in (None, "a read", types.SimpleNamespace(operation=None)):
            done = session.run_read(lambda: registered, "request")
            self.assertEqual(("HISTORY_UNKNOWN", "INTERNAL_ERROR"), (done.outcome, done.reason))

    def one_call(self, direct, writer, application):
        profile = sb.application.ApplicationClient(direct, direct)
        if application:
            return (profile.capture_once("request", "insert", sb.KEY, 1, deadline=Deadline(5)) if writer else
                    profile.read_once("reader", CALLERS[1].dependency(), sb.KEY, deadline=Deadline(5)))
        return (direct.capture_once("request", "op", deadline=Deadline(5)) if writer else
                direct.read_once("reader", "dependency", DEPENDENCY, deadline=Deadline(5)))

    def test_the_provider_when_the_session_is_opened(self):
        for error in FOREIGN:
            for place in ("load", "endpoint"):
                for writer in (False, True):
                    for application in (False, True):
                        with self.subTest(error=error, place=place, writer=writer, application=application):
                            declarations = sb.Declarations()
                            if place == "load":
                                declarations.load = self.raised(error)
                            else:
                                declarations.load = lambda: types.SimpleNamespace(
                                    writer="writer", endpoint=self.raised(error))
                            direct = Client(declarations=declarations)
                            self.judge(self.one_call(direct, writer, application), writer=writer)
                            self.assertEqual([], direct.dials)

    def test_a_code_that_only_the_other_kind_of_request_has(self):
        """BEHIND says nothing about a write, and WRITE_FAILED nothing about a read."""
        for writer, error in ((True, sb.Refusal("BEHIND")), (False, sb.Refusal("WRITE_FAILED"))):
            with self.subTest(writer=writer, place="the provider"):
                declarations = sb.Declarations()
                declarations.load = self.raised(error)
                self.judge(self.one_call(Client(declarations=declarations), writer, False), writer=writer)
            with (self.subTest(writer=writer, place="the adapter"),
                  mock.patch.object(sb.transport.DirectTransport, "node_evidence", self.raised(error))):
                backend = Backend(writer=writer)
                self.addCleanup(backend.dispose)
                self.judge(self.one_call(Client(backend), writer, False), writer=writer)

    def test_a_defect_while_the_session_is_closed_is_an_exception(self):
        """The caller gets no result then, not even the state of its write.  The guide says so."""
        for writer in (False, True):
            with self.subTest(writer=writer), mock.patch.object(
                    sb.transport.DirectTransport, "dispose", self.raised(KeyError("a defect"))):
                backend = Backend(writer=writer)
                self.addCleanup(backend.dispose)
                direct = Client(backend)
                with self.assertRaises(KeyError):
                    self.one_call(direct, writer, False)
                self.assertEqual(0, direct.connections.open("writer" if writer else "reader"))

    def test_the_adapter_when_it_connects(self):
        for error in FOREIGN:
            for writer in (False, True):
                with self.subTest(error=error, writer=writer):
                    direct = Client(error)
                    self.judge(self.one_call(direct, writer, False), writer=writer)
                    self.assertEqual(0, direct.connections.open("writer" if writer else "reader"))

    def test_the_adapter_when_a_lease_starts(self):
        for error in FOREIGN:
            for writer in (False, True):
                for step in ("start", "idle"):
                    with self.subTest(error=error, writer=writer, step=step):
                        backend = Backend(writer=writer)
                        session, _ = opened(self, backend)
                        with mock.patch.object(session._transport, step, self.raised(error)):
                            self.judge(CALLERS[0].write(session) if writer else CALLERS[0].read(session),
                                       writer=writer)
                        # The lock of the lease is free again.
                        done = CALLERS[0].write(session) if writer else CALLERS[0].read(session)
                        self.assertEqual("EXACT" if writer else "SATISFIED", done.outcome)

    def test_the_provider_and_the_adapter_while_the_session_is_opened(self):
        for error in FOREIGN:
            for writer in (False, True):
                with self.subTest(error=error, writer=writer), mock.patch.object(
                        sb.transport.DirectTransport, "node_evidence", self.raised(error)):
                    backend = Backend(writer=writer)
                    self.addCleanup(backend.dispose)
                    self.judge(self.one_call(Client(backend), writer, False), writer=writer)
                    self.assertTrue(backend.closed)

    def test_a_refusal_that_is_theirs_to_give(self):
        for code in sb.cycle.READ_REFUSALS:
            declarations = sb.Declarations()
            declarations.load = self.raised(sb.Refusal(code, "WHY"))
            result = self.one_call(Client(declarations=declarations), False, False)
            self.assertEqual((code, "WHY"), (result.outcome, result.reason))


class ArgumentTests(unittest.TestCase):
    """What a request is refused for before the backend is asked anything."""

    @both
    def test_the_session_is_looked_at_before_the_request(self, caller):
        """A second request on a leased session, and a session of the other kind, are UNSUPPORTED whatever
        the request looks like."""
        def broken(session, writer):
            if caller.name == "receipt":
                return session.capture(None, "op", delivery="push") if writer else session.protected_read("other", None)
            facade = caller.facade(session)
            return facade.capture(None, "drop", "key") if writer else facade.read(None, "key", isolation="none")

        for writer in (False, True):
            backend = Backend(writer=writer)
            session, _ = opened(self, backend)
            backend.statements()
            self.assertEqual("INVALID_TOKEN" if writer or caller.name == "receipt" else "UNSUPPORTED",
                             broken(session, writer).outcome)
            with session._backend.lease(Deadline(5)):
                result = broken(session, writer)
            self.assertEqual(("UNSUPPORTED", "LEASE_BUSY"), (result.outcome, result.reason))
            result = broken(session, not writer)
            self.assertEqual(("UNSUPPORTED", "READER_SESSION" if not writer else "WRITER_SESSION"),
                             (result.outcome, result.reason))
            self.assertEqual([], backend.statements())
            self.assertFalse(backend.closed)

    @both
    def test_a_broken_argument_is_refused_before_the_connection_is_looked_at(self, caller):
        backend = Backend(writer=True)
        session, _ = opened(self, backend)
        backend.close()
        result = (session.capture("two words", "op") if caller.name == "receipt" else
                  caller.facade(session).capture("two words", "insert", sb.KEY, 7))
        self.assertEqual(("INVALID_TOKEN", "REQUEST_ID"), (result.outcome, result.reason))

    @both
    def test_a_value_that_the_driver_cannot_send_is_no_lost_connection(self, caller):
        """The connection is as good as before, and no server had a part in it: it is a defect."""
        errors = {sb.psycopg2.ProgrammingError("can't adapt type 'object'"): "INTERNAL_ERROR",
                  sb.psycopg2.DataError("a value that the driver cannot read"): "INTERNAL_ERROR",
                  ValueError("A string literal cannot contain NUL (0x00) characters."): "INTERNAL_ERROR",
                  sb.psycopg2.OperationalError("server closed the connection unexpectedly"): "CONNECTION_LOST",
                  sb.sql_error("22P02"): "22P02"}
        for error, reason in errors.items():
            for writer in (False, True):
                with self.subTest(error=error, writer=writer):
                    backend = Backend(writer=writer)
                    backend.answers[caller.write_sql if writer else caller.read_sql] = error
                    session, _ = opened(self, backend)
                    result = caller.write(session) if writer else caller.read(session)
                    self.assertEqual((reason, "NOT_COMMITTED" if writer else None),
                                     (result.reason, result.envelope.state))
                    self.assertEqual("WRITE_FAILED" if writer else "TOPOLOGY_CHANGED" if reason == "CONNECTION_LOST"
                                     else "HISTORY_UNKNOWN", result.outcome)
                    self.assertTrue(backend.closed)

    @both
    def test_an_error_of_a_connection_that_is_gone_is_a_lost_connection(self, caller):
        """Whatever class of error the driver gives it."""
        backend = Backend(writer=True)

        def gone(params):
            backend.closed = 2
            return sb.psycopg2.DatabaseError("error with status PGRES_FATAL_ERROR and no message from the libpq")

        backend.answers[caller.write_sql] = gone
        session, _ = opened(self, backend)
        result = caller.write(session)
        self.assertEqual(("WRITE_FAILED", "CONNECTION_LOST"), (result.outcome, result.reason))

    @both
    def test_a_connection_whose_descriptor_somebody_else_closed(self, caller):
        """libpq does not notice it, and its number can belong to another file by then."""
        def close(backend):
            os.close(backend.local.detach())

        for writer in (False, True):
            for step in (None, "before_arm" if writer else "before_history"):
                with self.subTest(writer=writer, step=step):
                    backend = Backend(writer=writer)
                    session, _ = opened(self, backend)
                    if step is None:
                        close(backend)
                    else:
                        session.handler = lambda session, name, details: name == step and close(backend)
                    backend.statements()
                    result = caller.write(session) if writer else caller.read(session)
                    self.assertEqual(("TOPOLOGY_CHANGED", "CONNECTION"), (result.outcome, result.reason))
                    self.assertTrue(backend.closed)
                    self.assertNotIn(caller.write_sql if writer else caller.read_sql, backend.statements())

    def test_the_identifier_of_a_write_comes_before_its_parameters(self):
        session, _ = opened(self, Backend(writer=True))
        result = CALLERS[1].facade(session).capture("two words", "drop", "key")
        self.assertEqual(("INVALID_TOKEN", "REQUEST_ID"), (result.outcome, result.reason))
        self.assertEqual("INVALID_TOKEN", session.capture("two words", "op", delivery="push").outcome)

    def nothing_sent(self, writer, refusals):
        backend = Backend(writer=writer)
        session, _ = opened(self, backend)
        backend.statements()
        for call, outcome, reason in refusals:
            with self.subTest(outcome=outcome, reason=reason):
                result = call(session)
                self.assertEqual((outcome, reason), (result.outcome, result.reason))
                self.assertEqual([], backend.statements())
                self.assertFalse(backend.closed)

    @both
    def test_the_options_of_a_read(self, caller):
        for name, values, reason in (("isolation", ("serializable", "", None, 7, ["read committed"]), "ISOLATION"),
                                     ("wait_ms", (0, -1, 60001, 1.0, True, "100"), "WAIT_LIMIT")):
            self.nothing_sent(False, [(lambda session, options={name: value}: caller.read(session, **options),
                                       "UNSUPPORTED", reason) for value in values])

    def test_a_token_that_is_not_the_one_of_the_request(self):
        older = "TXA1:v1:" + DEPENDENCY.split(":", 2)[2]
        self.nothing_sent(False, [
            (lambda session: session.protected_read("another", DEPENDENCY), "INVALID_TOKEN", "REQUEST_MISMATCH"),
            (lambda session: session.protected_read("dependency", older), "UNSUPPORTED", "TOKEN_VERSION"),
            *((lambda session, token=token: session.protected_read("dependency", token), "INVALID_TOKEN", "MALFORMED")
              for token in (None, 7, "", "TXA1:v3:exact", older + "\0", older + "x" * 4096, older + "\u017e"))])
        # The older version is named up to the length that a token can have.
        longest = older.ljust(sb.client.TOKEN_LIMIT, "x")
        self.nothing_sent(False, [
            (lambda session: session.protected_read("dependency", longest), "UNSUPPORTED", "TOKEN_VERSION"),
            (lambda session: session.protected_read("dependency", longest + "x"), "INVALID_TOKEN", "MALFORMED")])

    @both
    def test_the_identifier_of_a_write(self, caller):
        def write(session, request):
            if caller.name == "receipt":
                return session.capture(request, "op")
            return caller.facade(session).capture(request, "insert", sb.KEY, 7)

        self.nothing_sent(True, [(lambda session, request=request: write(session, request),
                                  "INVALID_TOKEN", "REQUEST_ID")
                                 for request in (None, 7, "", "two words", "r" * 65, "line\n", "\u017e")])

    def test_the_delivery_of_a_receipt_write(self):
        self.nothing_sent(True, [(lambda session, way=way: session.capture("request", "op", delivery=way),
                                  "UNSUPPORTED", "DELIVERY") for way in (None, "", "TAKE", "push")])


class WorkloadCheckTests(unittest.TestCase):
    """The workload looks at its rows after the cycle has decided, and can only refuse."""

    def test_the_core_outcome_is_recorded_before_the_check(self):
        backend = Backend()
        backend.answers[sb.receipts.ReceiptRead.statement] = lambda params: (
            backend.document(), "1:1:", sb.STARTED, 1, sb.json.dumps([["dependency", "op", str(sb.XID + 1)]]))
        session, _ = opened(self, backend)
        result = session.protected_read("dependency", DEPENDENCY)
        self.assertEqual(("HISTORY_UNKNOWN", "RECEIPT_MISMATCH", None, "SATISFIED"),
                         (result.outcome, result.reason, result.receipt, result.envelope.core))

    def test_a_missing_receipt_is_no_result(self):
        backend = Backend()
        backend.answers[sb.receipts.ReceiptRead.statement] = lambda params: (
            backend.document(), "1:1:", sb.STARTED, 0, "[]")
        session, _ = opened(self, backend)
        result = session.protected_read("dependency", DEPENDENCY)
        self.assertEqual(("HISTORY_UNKNOWN", "SATISFIED"), (result.outcome, result.envelope.core))

    @both
    def test_the_check_never_runs_after_a_refusal(self, caller):
        for name in ("ReceiptRead", "_RowRead"):
            module = sb.receipts if name == "ReceiptRead" else sb.application
            with mock.patch.object(getattr(module, name), "check") as check:
                session, _ = opened(self, Backend(validations=[sb.COVERED, ("HISTORY_UNKNOWN", sb.REPLAYED)]))
                self.assertEqual("HISTORY_UNKNOWN", caller.read(session).outcome)
                check.assert_not_called()

    @both
    def test_a_check_that_fails_itself_is_a_refusal(self, caller):
        """Every error ends a request with a result, a defect of the workload as well."""
        module = sb.receipts if caller.name == "receipt" else sb.application
        operation = module.ReceiptRead if caller.name == "receipt" else module._RowRead
        for error in (TypeError("defect"), ZeroDivisionError(), KeyError("row")):
            with self.subTest(error=error), mock.patch.object(operation, "check", side_effect=error):
                session, _ = opened(self, backend := Backend())
                result = caller.read(session)
                self.assertEqual(("HISTORY_UNKNOWN", "INTERNAL_ERROR", None, "SATISFIED"),
                                 (result.outcome, result.reason, caller.rows(result), result.envelope.core))
                self.assertFalse(backend.closed)
        with mock.patch.object(operation, "check", side_effect=KeyboardInterrupt):
            session, _ = opened(self, Backend())
            with self.assertRaises(KeyboardInterrupt):
                caller.read(session)

    def test_rows_that_are_not_released_stay_with_nobody(self):
        """The workload's module gets the decision of the cycle, but not the rows of a refused read."""
        def finished(operation, **options):
            session, _ = opened(self, Backend(), **options)
            return session.run_read(lambda: sb.client.DependentRead(
                operation, sb.lineage.parse_exact_token(DEPENDENCY), sb.LINEAGE[2]), "dependency")

        def operation(check=lambda held: None):
            return types.SimpleNamespace(role=sb.receipts.READER_ROLE_SQL, statement=sb.receipts.ReceiptRead.statement,
                                         parameters=(["dependency"], 2, 1, 256), isolation="read committed",
                                         accept=lambda columns: "the rows", check=check)

        def refuse(held):
            raise sb.Refusal("HISTORY_UNKNOWN", "OWN_CHECK")

        done = finished(operation())
        self.assertEqual(("SATISFIED", "the rows", "the rows"), (done.outcome, done.held, done.decision.held))
        done = finished(operation(refuse))
        self.assertEqual(("HISTORY_UNKNOWN", None, None, "SATISFIED"),
                         (done.outcome, done.held, done.decision.held, done.decision.outcome))
        clock = Clock()
        done = finished(operation(lambda held: setattr(clock, "now", clock.now + 10)), deadline=Deadline(5, clock=clock))
        self.assertEqual(("TIMEOUT", None, None, "SATISFIED"),
                         (done.outcome, done.held, done.decision.held, done.decision.outcome))

    @both
    def test_a_result_beyond_its_limits_is_refused_and_never_shortened(self, caller):
        row = ["dependency", "op", str(sb.XID)] if caller.name == "receipt" else [sb.KEY, 7]
        for count, payload in ((2, None), (2, [row, row]), (1, None), (1, [[*row[:-1], "7" * 300]])):
            with self.subTest(count=count, payload=payload):
                backend = Backend()
                backend.answers[caller.read_sql] = lambda params: (
                    backend.document(), "1:1:", sb.STARTED, count, payload and sb.json.dumps(payload))
                session, _ = opened(self, backend)
                result = caller.read(session)
                self.assertEqual(("UNSUPPORTED:RESULT_LIMIT", None), (result.outcome, caller.rows(result)))
                self.assertTrue(backend.closed)

    @both
    def test_the_server_gets_the_limits_with_the_statement(self, caller):
        backend = Backend()
        session, _ = opened(self, backend)
        caller.read(session)
        parameters, = [params for sql, params in backend.log if sql == caller.read_sql]
        self.assertEqual((2, 1), parameters[1:3])
        self.assertGreater(parameters[3], 0)
        self.assertIn("LIMIT %s", caller.read_sql)

    def test_a_number_keeps_its_value(self):
        """A numeric or a bigint of the server has more digits than a float."""
        held = '[[123456789012345678901234567890.5, 0.1, 9223372036854775807, -7]]'
        *_, rows = sb.receipts.decode(("1:1:", sb.STARTED, 1, held), rows=1, octets=100)
        self.assertEqual([[Decimal("123456789012345678901234567890.5"), Decimal("0.1"), 9223372036854775807, -7]], rows)

    def test_the_limit_counts_the_bytes_of_the_text_in_utf_8(self):
        """The server may keep the text in another encoding, in which it is shorter."""
        decode, held = sb.receipts.decode, sb.json.dumps([["\u00e9" * 10]], ensure_ascii=False)
        decode(("1:1:", sb.STARTED, 1, held), rows=1, octets=len(held) + 10)
        with self.assertRaisesRegex(sb.Refusal, "RESULT_LIMIT"):
            decode(("1:1:", sb.STARTED, 1, held), rows=1, octets=len(held) + 9)
        for statement in (sb.receipts.ReceiptRead.statement, sb.application.APPLICATION_SQL):
            self.assertIn("pg_catalog.octet_length(pg_catalog.convert_to(payload, 'UTF8')) OPERATOR(pg_catalog.<=) %s",
                          statement)

    @both
    def test_an_answer_of_another_shape_is_refused(self, caller):
        row = ["dependency", "op", str(sb.XID)] if caller.name == "receipt" else [sb.KEY, 7]
        for columns in ((None, sb.STARTED, 0, "[]"), ("", sb.STARTED, 0, "[]"), ("1:1:", sb.STARTED, None, "[]"),
                        ("1:1:", sb.STARTED, -1, "[]"), ("1:1:", sb.STARTED, True, sb.json.dumps([row])),
                        ("1:1:", sb.STARTED, "1", sb.json.dumps([row])), ("1:1:", sb.STARTED, 1, [row]),
                        ("1:1:", sb.STARTED, 1, "[]"), ("1:1:", sb.STARTED, 1, "{"), ("1:1:", sb.STARTED, 1, "[7]"),
                        ("1:1:", sb.STARTED, 1, "7"), ("1:1:", sb.STARTED, 1, '{"rows": []}'),
                        ("1:1:", sb.STARTED, 1, "[[]]"), ("1:1:", sb.STARTED, 0),
                        ("x" * 8193, sb.STARTED, 0, "[]")):
            with self.subTest(columns=columns[2:]):
                backend = Backend()
                backend.answers[caller.read_sql] = lambda params: (backend.document(), *columns)
                session, _ = opened(self, backend)
                result = caller.read(session)
                self.assertEqual(("HISTORY_UNKNOWN", "UNEXPECTED_ANSWER", None),
                                 (result.outcome, result.reason, caller.rows(result)))

    def test_an_answer_of_the_receipt_write_that_is_no_receipt(self):
        """A known refusal gives its reason; what the client does not know does not get through."""
        for answer, reason in (("UNAVAILABLE:REQUEST_MISMATCH", "REQUEST_MISMATCH"), ("UNAVAILABLE", "UNKNOWN_ANSWER"),
                               ("UNAVAILABLE:", "UNKNOWN_ANSWER"), ("UNAVAILABLE:mixed_Case", "UNKNOWN_ANSWER"),
                               ("UNAVAILABLE:TWO WORDS", "UNKNOWN_ANSWER"), ("OTHER:REASON", "UNKNOWN_ANSWER"),
                               ("OTHER:REQUEST_MISMATCH", "UNKNOWN_ANSWER"),
                               ("CAPTURED:REQUEST_MISMATCH", "UNKNOWN_ANSWER"),
                               ("UNAVAILABLE:BRAND_NEW", "UNKNOWN_ANSWER"), ("UNAVAILABLE:\u00c9", "UNKNOWN_ANSWER"),
                               ("UNAVAILABLE:" + "A" * 65, "UNKNOWN_ANSWER"),
                               ("captured", "UNKNOWN_ANSWER"), (None, "UNKNOWN_ANSWER"), (7, "UNKNOWN_ANSWER"),
                               ("UNAVAILABLE:TRANSACTION_INELIGIBLE", "TRANSACTION_INELIGIBLE"),
                               ("UNAVAILABLE:CONTROLLED_CALL_REQUIRED", "CONTROLLED_CALL_REQUIRED"),
                               ("UNAVAILABLE:CAPTURE_TABLE_INELIGIBLE", "CAPTURE_TABLE_INELIGIBLE")):
            with self.subTest(answer=answer):
                session, _ = opened(self, Backend(writer=True, answers={sb.receipts.WRITE_SQL: (answer,)}))
                result = session.capture("request", "op")
                self.assertEqual(("WRITE_FAILED", reason, "NOT_COMMITTED", None),
                                 (result.outcome, result.reason, result.state, result.token))

    def test_the_observation_point_of_the_receipt_read(self):
        """The audits compare the receipts, the snapshot and its time with the server's own records."""
        session, _ = opened(self, Backend())
        seen = {}
        session.handler = lambda session, name, details: seen.setdefault(name, details)
        session.protected_read("dependency", DEPENDENCY, isolation="repeatable read")
        self.assertEqual(dict(isolation="repeatable read", snapshot="760:760:", stamp=sb.STARTED,
                              receipts={"dependency": ("dependency", "op", sb.XID)}), seen["snapshot"])

    def test_the_dependency_of_another_client_is_refused_before_the_lease(self):
        session, _ = opened(self, backend := Backend())
        backend.statements()
        facade = CALLERS[1].facade(session)
        for dependency in (DEPENDENCY, None, sb.application._Dependency(DEPENDENCY, object(), sb.LINEAGE[2]),
                           sb.application._Dependency(DEPENDENCY, "issuer", None),
                           sb.application._Dependency("TXA1:v2:exact:broken", "issuer", sb.LINEAGE[2]),
                           sb.application._Dependency(None, "issuer", sb.LINEAGE[2])):
            self.assertEqual("INVALID_TOKEN", facade.read(dependency, sb.KEY).outcome)
        self.assertEqual([], backend.statements())


class LineageTests(unittest.TestCase):
    """The issuing lineage decides before any position of the token is used."""

    @both
    def test_a_sibling_lineage_is_refused_before_the_backend_is_asked(self, caller):
        backend = Backend()
        session, _ = opened(self, backend, declarations=sb.Declarations(issued={1: sb.LINEAGE[1], 2: sb.SIBLING}))
        backend.statements()
        result = caller.read(session)
        self.assertEqual(("AUTHORITY_UNKNOWN", "LINEAGE", "AUTHORITY_UNKNOWN"),
                         (result.outcome, result.reason, result.envelope.core))
        self.assertEqual([], backend.statements())

    @both
    def test_a_write_without_a_declared_lineage_does_not_start(self, caller):
        """Its token could not be bound to the branch that issues it."""
        backend = Backend(writer=True)
        session, _ = opened(self, backend, kind=sb.StrictClient, deadline=Deadline(5),
                            declarations=sb.Declarations(issued={1: sb.LINEAGE[1]}))
        backend.statements()
        result = caller.write(session)
        self.assertEqual(("AUTHORITY_UNKNOWN", "LINEAGE", "NOT_STARTED"), (result.outcome, result.reason, result.state))
        self.assertEqual([], backend.statements())

    def test_the_laboratory_captures_such_a_token_and_the_result_says_so(self):
        session, _ = opened(self, Backend(writer=True), declarations=sb.Declarations(issued={1: sb.LINEAGE[1]}))
        captured = CALLERS[0].write(session)
        self.assertEqual(("EXACT", None, None), (captured.outcome, captured.lineage, captured.envelope.binding))
        # The application table never does.
        self.assertEqual("AUTHORITY_UNKNOWN", CALLERS[1].write(session).outcome)

    def test_nobody_but_the_laboratory_can_ask_for_an_unbound_read(self):
        """The mode belongs to the client.  Whoever presents a token cannot choose it."""
        backend = Backend()
        session, _ = opened(self, backend, kind=sb.StrictClient, deadline=Deadline(5))
        backend.statements()
        result = session.protected_read("dependency", DEPENDENCY, lineage=sb.cycle.UNBOUND)
        self.assertEqual(("INVALID_TOKEN", "BINDING", None), (result.outcome, result.reason, result.envelope.binding))
        self.assertEqual([], backend.statements())

    def test_a_capture_names_the_lineage_that_its_reader_has_to_present(self):
        session, _ = opened(self, Backend(writer=True))
        captured, applied = CALLERS[0].write(session), CALLERS[1].write(session)
        self.assertEqual((sb.LINEAGE[2],) * 2, (captured.lineage, applied.dependency.lineage))
        self.assertEqual(("issuing-lineage",) * 2, (captured.envelope.binding, applied.envelope.binding))
        # A write that is not EXACT gives no dependency, and so no lineage for one.
        backend = Backend(writer=True, answers={statements.TAKE_SQL: ("UNAVAILABLE:SUBXACT_ABORT",)})
        session, _ = opened(self, backend)
        result = CALLERS[0].write(session)
        self.assertEqual(("COMMITTED_NO_TOKEN", None, None), (result.outcome, result.token, result.lineage))

    def test_a_token_that_nobody_bound_to_its_lineage_is_no_dependency(self):
        backend = Backend()
        session, _ = opened(self, backend, kind=sb.StrictClient, deadline=Deadline(5))
        backend.statements()
        result = session.protected_read("dependency", DEPENDENCY)
        self.assertEqual(("INVALID_TOKEN", "BINDING", "INVALID_TOKEN", None),
                         (result.outcome, result.reason, result.envelope.core, result.envelope.binding))
        self.assertEqual([], backend.statements())
        self.assertEqual("SATISFIED", session.protected_read("dependency", DEPENDENCY, lineage=sb.LINEAGE[2],
                                                             deadline=Deadline(5)).outcome)

    def test_only_the_laboratory_reads_such_a_token_and_the_result_says_so(self):
        """Its suites check the content of what they read."""
        session, direct = opened(self, Backend())
        self.assertTrue(direct.unbound_tokens)
        result = session.protected_read("dependency", DEPENDENCY)
        self.assertEqual(("SATISFIED", "none"), (result.outcome, result.envelope.binding))
        self.assertFalse(sb.client.DirectClient(sb.Declarations(), user="u", passfile="/p").unbound_tokens)


class DeadlineTests(unittest.TestCase):
    def test_the_deadline_of_the_session_serves_its_first_request_alone(self):
        for own in (None, Deadline(5)):
            with self.subTest(own=own):
                backend = Backend()
                session, _ = opened(self, backend, kind=sb.StrictClient, deadline=Deadline(5))
                options = dict(lineage=sb.LINEAGE[2])
                self.assertEqual("SATISFIED", session.protected_read(
                    "dependency", DEPENDENCY, deadline=own, **options).outcome)
                backend.statements()
                self.assertEqual("UNSUPPORTED:DEADLINE_REQUIRED",
                                 session.protected_read("dependency", DEPENDENCY, **options).outcome)
                self.assertEqual([], backend.statements())
                self.assertEqual("SATISFIED", session.protected_read("dependency", DEPENDENCY, deadline=Deadline(5),
                                                                     **options).outcome)
        backend = Backend(writer=True)
        session, _ = opened(self, backend, kind=sb.StrictClient, deadline=Deadline(5))
        self.assertEqual("EXACT", session.capture("request", "op").outcome)
        result = session.capture("request", "op")
        self.assertEqual(("UNSUPPORTED:DEADLINE_REQUIRED", "NOT_STARTED"), (result.outcome, result.state))

    def test_a_dial_that_cannot_end_in_time_does_not_start(self):
        """libpq before version 17 waits at least two seconds for a connection."""
        for minimum, left, outcome, dials in ((2, 0.9, "TIMEOUT", 0), (2, 1.0, "EXACT", 1), (1, 0.1, "EXACT", 1)):
            with self.subTest(minimum=minimum, left=left), mock.patch.object(sb.client, "CONNECT_MINIMUM_S", minimum):
                backend = Backend(writer=True)
                self.addCleanup(backend.dispose)
                direct = Client(backend)
                result = direct.capture_once("request", "op", deadline=Deadline(left, clock=Clock()))
                self.assertEqual((outcome, dials), (result.outcome, len(direct.connects)))

    def test_a_connection_that_came_too_late_is_not_used(self):
        """libpq counts its limit in whole seconds, so a connect can end after the deadline."""
        clock, backend = Clock(), Backend()
        self.addCleanup(backend.dispose)

        def late():
            clock.now += 2
            return backend

        direct = Client(read_reserve_s=0)
        direct.backends = [late]
        result = direct.read_once("reader", "dependency", DEPENDENCY, deadline=Deadline(1, clock=clock))
        self.assertEqual(("TIMEOUT", "CONNECTION"), (result.outcome, result.reason))
        self.assertEqual(([], 1), (backend.statements(), backend.closed))

    @both
    def test_a_late_decision_is_a_timeout_without_rows(self, caller):
        clock = Clock()
        backend = Backend()

        def late(params):
            clock.now += 10

        session, _ = opened(self, backend, deadline=Deadline(5, clock=clock))
        backend.answers[statements.OBSERVE_SQL] = Script(None, late)
        result = caller.read(session)
        self.assertEqual(("TIMEOUT", "DEADLINE", None, False),
                         (result.outcome, result.reason, caller.rows(result), result.envelope.in_time))
        self.assertEqual("TIMEOUT", result.envelope.core)

    @both
    def test_a_decision_that_was_made_in_time_is_not_released_after_the_deadline(self, caller):
        clock = Clock()
        session, _ = opened(self, Backend(), deadline=Deadline(5, clock=clock))

        def pause(held):
            clock.now += 10

        operation = sb.receipts.ReceiptRead if caller.name == "receipt" else sb.application._RowRead
        with mock.patch.object(operation, "check", side_effect=pause):
            result = caller.read(session)
        self.assertEqual(("TIMEOUT", "DEADLINE", None, "SATISFIED"),
                         (result.outcome, result.reason, caller.rows(result), result.envelope.core))

    @both
    def test_a_late_refusal_keeps_the_reason_of_its_cycle(self, caller):
        clock = Clock()
        backend = Backend()
        session, _ = opened(self, backend, deadline=Deadline(5, clock=clock))

        def lost(params):
            clock.now += 10
            raise sb.sql_error("57P01")

        backend.answers[statements.OBSERVE_SQL] = lost
        result = caller.read(session)
        self.assertEqual(("TIMEOUT", "57P01", "TOPOLOGY_CHANGED"),
                         (result.outcome, result.reason, result.envelope.core))

    @both
    def test_the_deadline_never_changes_what_is_known_of_a_write(self, caller):
        cases = ((statements.ARM_SQL, None, "TIMEOUT", "NOT_COMMITTED"),
                 ("COMMIT", None, "EXACT", "COMMITTED"),
                 ("COMMIT", sb.sql_error(None), "COMMIT_UNKNOWN", "UNKNOWN"),
                 (statements.TAKE_SQL, sb.sql_error("57014"), "COMMITTED_NO_TOKEN", "COMMITTED"))
        for sql, answer, outcome, state in cases:
            with self.subTest(sql=sql, answer=answer):
                clock, backend = Clock(), Backend(writer=True)

                def late(params):
                    clock.now += 10
                    return answer

                session, _ = opened(self, backend, deadline=Deadline(5, clock=clock))
                backend.answers[sql] = late
                result = caller.write(session)
                self.assertEqual((outcome, state, True), (result.outcome, result.state, result.expired))

    @both
    def test_the_cancel_reaches_a_blocked_statement(self, caller):
        for writer in (False, True):
            with self.subTest(writer=writer):
                backend, due, cancelled = Backend(writer=writer), Due(), threading.Event()

                def blocked(params):
                    self.assertTrue(cancelled.wait(10))
                    return sb.sql_error("57014")

                backend.answers[caller.write_sql if writer else caller.read_sql] = due.during(blocked)
                session, direct = opened(self, backend, deadline=due, cancel=cancelled.set)
                result = caller.write(session) if writer else caller.read(session)
                self.assertEqual("TIMEOUT", result.outcome)
                self.assertTrue(direct.cancels.join(5))
                self.assertEqual([(backend.writer and "writer" or "reader", f"{'writer' if writer else 'reader'}_role",
                                   sb.BACKEND, sb.STARTED)], direct.cancelled)
                self.assertTrue(backend.closed)

    @both
    def test_a_statement_that_ignores_the_cancel_loses_its_socket(self, caller):
        backend, due = Backend(), Due()
        backend.answers[caller.read_sql] = due.during(backend.cut)
        session, direct = opened(self, backend, deadline=due)
        direct.watchdog._grace = SHORT
        result = caller.read(session)
        elapsed = time.monotonic() - due.at
        self.assertEqual("TIMEOUT", result.outcome)
        self.assertGreaterEqual(elapsed, SHORT)
        self.assertLess(elapsed, SHORT + SLACK)
        counts = direct.counters.snapshot()
        self.assertEqual((1, 1), (counts["deadline", "expired"], counts["deadline", "abandoned"]))

    @both
    def test_no_cancel_once_the_commit_is_acknowledged(self, caller):
        """The transaction is committed; a cancel could only cost its token."""
        backend, due = Backend(writer=True), Due()
        backend.answers[statements.TAKE_SQL] = due.during()
        session, direct = opened(self, backend, deadline=due)
        result = caller.write(session)
        self.assertEqual(("EXACT", True), (result.outcome, result.expired))
        self.assertTrue(direct.cancels.join(5))
        self.assertEqual([], direct.cancelled)

    @both
    def test_an_operation_that_begins_after_the_deadline_is_not_watched(self, caller):
        clock, backend = Clock(), Backend()
        session, direct = opened(self, backend, deadline=Deadline(5, clock=clock))
        backend.statements()
        clock.now += 10
        with mock.patch.object(direct.watchdog, "watch") as watch:
            self.assertEqual("TIMEOUT", caller.read(session).outcome)
        watch.assert_not_called()
        self.assertEqual(([], []), (backend.statements(), direct.cancelled))

    @both
    def test_a_deadline_of_its_own_for_each_request_of_a_session(self, caller):
        clock, backend = Clock(), Backend()
        session, _ = opened(self, backend, deadline=Deadline(5, clock=clock))
        clock.now += 10
        self.assertEqual("TIMEOUT", caller.read(session).outcome)
        self.assertEqual("SATISFIED", caller.read(session, deadline=Deadline(5, clock=clock)).outcome)

    @both
    def test_after_a_fired_deadline_the_session_serves_nothing_more(self, caller):
        """The cancel may still be on its way."""
        backend, due = Backend(), Due()
        backend.answers[caller.read_sql] = due.during()
        session, direct = opened(self, backend, deadline=due)
        self.assertEqual("TIMEOUT", caller.read(session).outcome)
        self.assertTrue(backend.closed)
        self.assertEqual(1, direct.counters.snapshot()["lease", "DEADLINE"])
        backend.statements()
        self.assertEqual("TOPOLOGY_CHANGED", caller.read(session, deadline=Deadline(5)).outcome)
        self.assertEqual([], backend.statements())

    @both
    def test_without_a_watchdog_no_operation_starts(self, caller):
        session, direct = opened(self, backend := Backend())
        backend.statements()
        self.assertTrue(direct.close())
        result = caller.read(session)
        self.assertEqual(("REJECTED", "NOT_WATCHED"), (result.outcome, result.reason))
        self.assertEqual([], backend.statements())


class BoundTests(unittest.TestCase):
    def test_the_connection_bound_holds_for_every_kind_of_session(self):
        backends = [Backend(), Backend(writer=True), Backend()]
        for backend in backends:
            self.addCleanup(backend.dispose)
        direct = Client(*backends, connection_limit=3)
        with direct.open("reader"):
            with self.assertRaises(sb.Refusal) as refusal:
                with direct.open("reader"):
                    pass
            self.assertEqual("REJECTED:CONNECTION_LIMIT", refusal.exception.outcome)
            with direct.open(writer=True):
                self.assertEqual((1, 1), (direct.connections.open("reader"), direct.connections.open("writer")))
        self.assertEqual((0, 0), (direct.connections.open("reader"), direct.connections.open("writer")))
        self.assertEqual(1, direct.counters.snapshot()["admission", "connection_limit"])
        with direct.open("reader"):
            pass

    def test_a_place_is_given_back_after_every_failure(self):
        failures = [sb.psycopg2.OperationalError("refused"), lambda: Backend(tls=False),
                    lambda: Backend(answers={statements.SESSION_SQL: sb.sql_error("XX000")})]
        direct = Client(*failures)
        for _ in failures:
            with self.assertRaises(sb.Refusal):
                with direct.open("reader"):
                    pass
        self.assertEqual((0, (0, 0)), (direct.connections.open("reader"), direct.admission.state()))

    def test_a_place_is_given_back_when_closing_fails(self):
        backend = Backend()
        self.addCleanup(backend.dispose)
        direct = Client(backend)
        with mock.patch.object(sb.client.DirectSession, "dispose", side_effect=ZeroDivisionError):
            with self.assertRaises(ZeroDivisionError):
                with direct.open("reader"):
                    pass
        self.assertEqual((0, (0, 0)), (direct.connections.open("reader"), direct.admission.state()))

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    def test_a_forked_process_is_refused_and_never_blocks(self):
        """Another thread may hold any lock of the client at the moment of the fork."""
        session, direct = opened(self, Backend())
        writer, writing = opened(self, Backend(writer=True))
        locks = [direct.watchdog._condition, direct.counters._lock, direct.connections._lock, direct.admission._lock]
        for lock in locks:
            lock.acquire()
        try:
            child = os.fork()
            if child == 0:
                status = 1
                try:
                    signal.alarm(5)
                    outcomes = [direct.read_once("reader", "dependency", DEPENDENCY, deadline=Deadline(5)),
                                session.protected_read("dependency", DEPENDENCY),
                                writer.capture("request", "op")]
                    status = 0 if [(done.outcome, done.reason) for done in outcomes] == \
                        [("REJECTED", "FORKED")] * 3 and direct.close() and writing.close() else 2
                finally:
                    os._exit(status)
        finally:
            for lock in locks:
                lock.release()
        self.assertEqual(0, os.waitstatus_to_exitcode(os.waitpid(child, 0)[1]))
        self.assertEqual("SATISFIED", session.protected_read("dependency", DEPENDENCY).outcome)

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    def test_a_forked_process_leaves_the_session_of_its_parent_alone(self):
        """Closing the connection there would end the parent's session on the server, and any lock of the
        client may be held for good."""
        for writer in (False, True):
            with self.subTest(writer=writer):
                backend = Backend(writer=writer)
                self.addCleanup(backend.dispose)
                direct = Client(backend)
                manager = direct.open(None if writer else "reader", writer=writer, deadline=Deadline(60))
                session = manager.__enter__()
                locks = [direct.connections._lock, direct.admission._lock, direct.counters._lock]
                for lock in locks:
                    lock.acquire()
                try:
                    child = os.fork()
                    if child == 0:
                        status = 1
                        try:
                            signal.alarm(5)
                            manager.__exit__(None, None, None)
                            session._transport.discard("ERROR")
                            status = 2 if backend.closed else 0
                        finally:
                            os._exit(status)
                finally:
                    for lock in locks:
                        lock.release()
                self.assertEqual(0, os.waitstatus_to_exitcode(os.waitpid(child, 0)[1]))
                result = CALLERS[0].write(session) if writer else CALLERS[0].read(session)
                self.assertEqual("EXACT" if writer else "SATISFIED", result.outcome)
                manager.__exit__(None, None, None)
                self.assertTrue(backend.closed)
                self.assertEqual(0, direct.connections.open("writer" if writer else "reader"))

    def test_closing_waits_for_the_cancels_as_well(self):
        direct, release = Client(), threading.Event()
        self.addCleanup(release.set)
        self.assertTrue(direct.cancels.start("reader", lambda: release.wait(10)))
        self.assertFalse(direct.close(SHORT))
        release.set()
        self.assertTrue(direct.close(SLACK))

    def test_the_client_without_a_reader_login_uses_one_for_both(self):
        direct = sb.client.DirectClient(sb.Declarations(), user="one", passfile="/p")
        self.assertEqual(("one", "one"), (direct.user, direct.reader_user))

    def test_each_side_connects_with_its_own_login(self):
        backends = [Backend(writer=True), Backend()]
        direct = Client(*backends)
        for backend in backends:
            self.addCleanup(backend.dispose)
            with direct.open(None if backend.writer else "reader", writer=backend.writer):
                pass
        self.assertEqual(["writer_role", "reader_role"], [options["user"] for _, options in direct.connects])

    def test_only_the_writer_is_opened_without_its_label(self):
        """A session on a named target goes there or nowhere, and a reader has to name one: also where the
        declaration has the writer among the readers."""
        everywhere = dataclasses.replace(sb.AUTHORITY, endpoints=frozenset({"writer", "reader"}))
        for authority, label, writer, outcome in ((sb.AUTHORITY, "writer", True, None),
                                                  (sb.AUTHORITY, "reader", True, "AUTHORITY_UNKNOWN"),
                                                  (sb.AUTHORITY, "writer", False, "AUTHORITY_UNKNOWN"),
                                                  (sb.AUTHORITY, None, False, "AUTHORITY_UNKNOWN"),
                                                  (everywhere, None, False, "AUTHORITY_UNKNOWN")):
            with self.subTest(label=label, writer=writer, readers=sorted(authority.endpoints)):
                backend = Backend(writer=True)
                self.addCleanup(backend.dispose)
                direct = Client(backend, declarations=sb.Declarations(authority))
                try:
                    with direct.open(label, writer=writer, deadline=Deadline(5)):
                        got = None
                except sb.Refusal as refusal:
                    got = refusal.outcome
                self.assertEqual((outcome, 0 if outcome else 1), (got, len(direct.connects)))


class ReasonTests(unittest.TestCase):
    """A refusal without a reason is what the comparison of the token with an observation found.  Every
    other one says what stood in its way."""

    def test_a_request_that_gets_no_session(self):
        clock = Clock()
        passed = Deadline(5, clock=clock)
        clock.now += 10
        withdrawn, pooled = sb.Declarations(), sb.Declarations()
        withdrawn.withdraw()
        pooled.route = "transaction-pool"
        another_cluster = Backend()
        another_cluster.system += 1
        cases = (
            (dict(declarations=withdrawn), "reader", Deadline(5), ("AUTHORITY_UNKNOWN", "DECLARATION")),
            ({}, "nowhere", Deadline(5), ("AUTHORITY_UNKNOWN", "DESIGNATION")),
            ({}, "writer", Deadline(5), ("AUTHORITY_UNKNOWN", "DESIGNATION")),
            (dict(declarations=pooled), "reader", Deadline(5), ("UNSUPPORTED", "ROUTE")),
            ({}, "reader", passed, ("TIMEOUT", "DEADLINE")),
            (dict(backend=another_cluster), "reader", Deadline(5), ("CLUSTER_MISMATCH", "BACKEND")))
        for options, label, deadline, expected in cases:
            with self.subTest(expected=expected, label=label):
                backend = options.pop("backend", None) or Backend()
                self.addCleanup(backend.dispose)
                direct = Client(backend, **options)
                result = direct.read_once(label, "dependency", DEPENDENCY, deadline=deadline)
                self.assertEqual(expected, (result.outcome, result.reason))

    def test_a_writer_whose_deadline_passes_while_it_opens(self):
        clock, backend = Clock(), Backend(writer=True)
        self.addCleanup(backend.dispose)
        passed = Deadline(5, clock=clock)
        clock.now += 10
        result = Client(backend).capture_once("request", "op", deadline=passed)
        self.assertEqual(("TIMEOUT", "DEADLINE", "NOT_STARTED"), (result.outcome, result.reason, result.state))
        clock = Clock()

        def slow(params):
            clock.now += 10

        backend.answers[statements.NEGOTIATE_SQL] = slow
        result = Client(backend).capture_once("request", "op", deadline=Deadline(5, clock=clock))
        self.assertEqual(("TIMEOUT", "DEADLINE", "NOT_STARTED"), (result.outcome, result.reason, result.state))

    @both
    def test_a_request_whose_deadline_has_passed(self, caller):
        clock = Clock()
        for writer in (False, True):
            session, _ = opened(self, Backend(writer=writer))
            deadline = Deadline(5, clock=clock)
            clock.now += 10
            call = caller.write if writer else caller.read
            result = call(session, deadline=deadline)
            self.assertEqual(("TIMEOUT", "DEADLINE"), (result.outcome, result.reason))

    @both
    def test_a_token_that_is_none(self, caller):
        session, _ = opened(self, Backend())
        result = (session.protected_read("dependency", "a text") if caller.name == "receipt" else
                  caller.facade(session).read(caller.dependency(token="a text"), sb.KEY))
        self.assertEqual(("INVALID_TOKEN", "MALFORMED"), (result.outcome, result.reason))

    def test_an_operation_that_is_not_registered(self):
        session, _ = opened(self, Backend(writer=True))
        facade = CALLERS[1].facade(session)
        for operation, key, value in (("drop", sb.KEY, 7), ("insert", "key", 7), ("insert", sb.KEY, None),
                                      ("delete", sb.KEY, 7)):
            with self.subTest(operation=operation, key=key, value=value):
                result = facade.capture("request", operation, key, value)
                self.assertEqual(("UNSUPPORTED", "PARAMETER", "NOT_STARTED"),
                                 (result.outcome, result.reason, result.state))

    @both
    def test_what_the_comparison_found_has_no_reason(self, caller):
        session, _ = opened(self, Backend(validations=[sb.BEHIND]))
        result = caller.read(session)
        self.assertEqual(("BEHIND", None), (result.outcome, result.reason))

    @both
    def test_the_server_that_does_not_find_a_covered_token_covered(self, caller):
        for wait_ms, validation, expected in ((None, ("HISTORY_UNKNOWN", sb.REPLAYED), "HISTORY_UNKNOWN"),
                                              (None, ("BEHIND", sb.REPLAYED), "BEHIND"),
                                              (100, ("INVALID_TOKEN", sb.END - 8), "HISTORY_UNKNOWN")):
            with self.subTest(wait_ms=wait_ms, validation=validation):
                session, _ = opened(self, Backend(validations=[validation]))
                result = caller.read(session, wait_ms=wait_ms)
                self.assertEqual((expected, "VALIDATE"), (result.outcome, result.reason))


class CounterTests(unittest.TestCase):
    @both
    def test_outcomes_states_and_admission_are_counted(self, caller):
        session, direct = opened(self, Backend(validations=[sb.COVERED, sb.COVERED, sb.BEHIND]))
        for _ in range(2):
            caller.read(session)
        counts = direct.counters.snapshot()
        self.assertEqual((1, 1, 1), (counts["admission", "admitted"], counts["outcome", "read", "SATISFIED", None],
                                     counts["outcome", "read", "BEHIND", None]))
        session, direct = opened(self, Backend(writer=True, answers={"COMMIT": "ROLLBACK"}))
        caller.write(session)
        counts = direct.counters.snapshot()
        self.assertEqual((1, 1), (counts["outcome", "write", "WRITE_FAILED", "ROLLED_BACK"],
                                  counts["state", "NOT_COMMITTED"]))

    @both
    def test_no_identifier_reaches_a_counter(self, caller):
        session, direct = opened(self, Backend())
        caller.read(session)
        labels = {label for labels in direct.counters.snapshot() for label in labels if label}
        for identifier in ("dependency", "reader", str(sb.KEY), "reader_role", str(sb.BACKEND)):
            self.assertNotIn(identifier, labels - {"read"})


class DiagnosticsTests(unittest.TestCase):
    """One timeout record for each caller, handed over once the outcome is fixed."""

    def recorder(self, error=None):
        recorder = types.SimpleNamespace(contexts=[])

        def submit(context):
            recorder.contexts.append(context)
            if error is not None:
                raise error

        recorder.submit = submit
        return recorder

    @both
    def test_a_timeout_of_the_wait_is_recorded_for_both_callers(self, caller):
        recorder = self.recorder()
        session, _ = opened(self, Backend(validations=[sb.BEHIND], answers={statements.WAIT_SQL: ("timeout",)}),
                            diagnostics=recorder)
        result = caller.read(session, wait_ms=1000)
        self.assertEqual(("TIMEOUT", "WAIT"), (result.outcome, result.reason))
        context, = recorder.contexts
        self.assertEqual(("dependency", "read", "wait", "TIMEOUT", "timeout"),
                         tuple(context[key] for key in ("request", "side", "phase", "outcome", "phase_result")))
        self.assertEqual(sb.END, context["target"]["lsn"])
        self.assertNotIn(DEPENDENCY, repr(context))

    @both
    def test_the_outcome_does_not_depend_on_the_diagnostics(self, caller):
        for recorder in (None, self.recorder(), self.recorder(RuntimeError("broken"))):
            session, _ = opened(self, Backend(validations=[sb.BEHIND], answers={statements.WAIT_SQL: ("timeout",)}),
                                diagnostics=recorder)
            self.assertEqual("TIMEOUT", caller.read(session, wait_ms=1000).outcome)

    @both
    def test_a_timeout_that_no_wait_caused_is_not_recorded(self, caller):
        """The record describes a WAIT.  The time was over before one could begin."""
        recorder = self.recorder()
        session, _ = opened(self, Backend(validations=[sb.BEHIND]), diagnostics=recorder)
        result = caller.read(session, wait_ms=1000, deadline=Deadline(0.5, clock=Clock()))
        self.assertEqual(("TIMEOUT", []), (result.outcome, recorder.contexts))

    @both
    def test_a_wait_that_timed_out_under_another_outcome_is_not_recorded(self, caller):
        recorder = self.recorder()
        session, _ = opened(self, Backend(validations=[sb.BEHIND], answers={statements.WAIT_SQL: ("timeout",)}),
                            diagnostics=recorder)

        def handler(session, name, details):
            if name == "wait_finished":
                raise sb.Refusal("AUTHORITY_UNKNOWN")

        session.handler = handler
        self.assertEqual("AUTHORITY_UNKNOWN", caller.read(session, wait_ms=1000).outcome)
        self.assertEqual([], recorder.contexts)

    @both
    def test_no_other_outcome_is_recorded(self, caller):
        for backend in (Backend(), Backend(validations=[sb.BEHIND],
                                           answers={statements.WAIT_SQL: ("not in recovery",)})):
            recorder = self.recorder()
            session, _ = opened(self, backend, diagnostics=recorder)
            caller.read(session, wait_ms=1000)
            self.assertEqual([], recorder.contexts)


if __name__ == "__main__":
    unittest.main()
