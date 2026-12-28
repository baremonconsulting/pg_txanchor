"""TXA-61: the backend lease and the direct transport under the protected cycle.  Scripted backends
answer over real sockets; the client, its lease and its transport are the real ones.

The groups follow the contract: what a session proves before its first cycle, one request per
lease, where every deciding answer comes from, and what ends a lease."""

import sys
import threading
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
import scripted_backend as sb  # noqa: E402
from scripted_backend import Backend, Script, exact_token, opened, refused, statements  # noqa: E402

DEPENDENCY = exact_token("dependency")
OTHER = "6f" * 16
OPENING = [statements.SESSION_SQL, statements.NEGOTIATE_SQL, statements.IDENTITY_SQL]
READ = [sb.receipts.READER_ROLE_SQL, statements.OBSERVE_SQL, statements.BEGIN_READ["read committed"],
        sb.receipts.ReceiptRead.statement, "COMMIT", statements.OBSERVE_SQL]
WRITE = ["BEGIN", statements.ARM_SQL, sb.receipts.WRITE_SQL, statements.TRANSACTION_ID_SQL, "COMMIT",
         statements.TAKE_SQL]


def elsewhere(backend, sql, **changes):
    """The answer that a statement gets when another backend executes it."""
    def answer(params):
        swapped = Backend(writer=backend.writer, **{"pid": backend.pid + 1, "random": OTHER, **changes})
        try:
            return swapped.default(sql, params)
        finally:
            swapped.dispose()
    return answer


class OpeningTests(unittest.TestCase):
    def test_the_session_state_comes_before_the_negotiation_and_the_identity_after_it(self):
        """The negotiation can wait for a lock; the server ends it by the timeout that is set before."""
        for writer in (False, True):
            with self.subTest(writer=writer):
                backend = Backend(writer=writer)
                session, _ = opened(self, backend)
                self.assertEqual(OPENING, backend.statements())
                self.assertTrue(backend.autocommit)
                self.assertEqual(sb.negotiation.Incarnation(sb.SYSTEM, sb.DATABASE, sb.BACKEND, 851677200123456,
                                                            sb.RANDOM), session._backend.incarnation)

    def test_a_connection_that_did_not_authenticate_its_node_gets_no_statement(self):
        backend = Backend(tls=False)
        self.assertEqual("AUTHORITY_UNKNOWN", refused(self, backend))
        self.assertEqual([], backend.statements())
        self.assertTrue(backend.closed)

    def test_the_process_of_the_connection_is_the_one_that_answers(self):
        backend = Backend()
        backend.startup_pid += 1
        self.assertEqual("TOPOLOGY_CHANGED", refused(self, backend))
        self.assertTrue(backend.closed)

    def test_the_identity_comes_from_the_negotiated_backend(self):
        backend = Backend()
        backend.answers[statements.IDENTITY_SQL] = elsewhere(backend, statements.IDENTITY_SQL, pid=backend.pid)
        self.assertEqual("TOPOLOGY_CHANGED", refused(self, backend))

    def test_another_cluster_or_database_is_refused(self):
        for name, value in (("system", sb.SYSTEM + 1), ("database", sb.DATABASE + 1)):
            with self.subTest(name):
                backend = Backend()
                setattr(backend, name, value)
                self.assertEqual("CLUSTER_MISMATCH", refused(self, backend))

    def test_a_backend_in_the_wrong_role_is_refused(self):
        for writer in (False, True):
            with self.subTest(writer=writer):
                backend = Backend(writer=writer)
                backend.recovery = writer
                self.assertEqual("TOPOLOGY_CHANGED", refused(self, backend))

    def test_an_error_of_the_identity_statement(self):
        for code, outcome in (("42501", "UNSUPPORTED"), ("42883", "UNSUPPORTED"), ("3F000", "UNSUPPORTED"),
                              ("XX000", "AUTHORITY_UNKNOWN"), (None, "AUTHORITY_UNKNOWN")):
            with self.subTest(code=code):
                backend = Backend(answers={statements.IDENTITY_SQL: sb.sql_error(code)})
                self.assertEqual(outcome, refused(self, backend))
                self.assertTrue(backend.closed)

    def test_an_error_while_the_session_state_is_set(self):
        for code, outcome in (("57014", "CANCELLED"), ("57P01", "TOPOLOGY_CHANGED"), (None, "TOPOLOGY_CHANGED"),
                              ("42501", "UNSUPPORTED:42501")):
            with self.subTest(code=code):
                backend = Backend(answers={statements.SESSION_SQL: sb.sql_error(code)})
                self.assertEqual(outcome, refused(self, backend))
                self.assertEqual(OPENING[:1], backend.statements())
                self.assertTrue(backend.closed)

    def test_the_session_state_is_set_by_a_statement(self):
        """An intermediary may drop startup parameters; a statement reaches the backend."""
        for name in ("search_path", "statement_timeout", "client_min_messages", "client_connection_check_interval"):
            self.assertIn(f"pg_catalog.set_config('{name}', ", statements.SESSION_SQL)
        # With pg_catalog alone, a temporary type would come before the one of pg_catalog.
        self.assertIn("'pg_catalog, pg_temp'", statements.SESSION_SQL)
        self.assertNotIn("txanchor.", statements.SESSION_SQL)

    def test_the_driver_has_no_reason_to_send_a_statement_of_its_own(self):
        """psycopg2 sends SET datestyle inside connect() when the server's default is not ISO: before
        the first statement of the contract, and outside connect_timeout and the watchdog.  An own
        `options` also keeps the environment's PGOPTIONS away from the session."""
        direct = sb.traced.TracedClient(sb.Declarations(), user="u", passfile="/p")
        declaration = sb.Declarations().load()
        for cancel in (False, True):
            with mock.patch.object(sb.psycopg2, "connect") as connect:
                direct._connect(declaration.endpoint("reader"), declaration, cancel=cancel)
            self.assertEqual("-c datestyle=ISO", connect.call_args.kwargs["options"])

    def test_without_a_second_descriptor_there_is_no_session(self):
        """The watchdog could not end a statement that does not return."""
        for writer in (False, True):
            with self.subTest(writer=writer):
                backend = Backend(writer=writer)
                with mock.patch.object(sb.transport.os, "dup", side_effect=OSError(24, "too many open files")):
                    self.assertEqual("REJECTED", refused(self, backend))
                self.assertEqual([], backend.statements())
                self.assertTrue(backend.closed)


class OneRequestTests(unittest.TestCase):
    """A second request on a leased session is refused at once, whichever caller sends it."""

    def busy(self, first, second, *, writer=False):
        """Start the second request while the first one is inside its write or read statement."""
        backend = Backend(writer=writer)
        session, _ = opened(self, backend)
        backend.statements()
        facade = sb.application._ApplicationSession(session, "issuer")
        entered, release, results = threading.Event(), threading.Event(), []

        def block(params):
            entered.set()
            release.wait(10)

        for sql in (sb.receipts.WRITE_SQL, sb.receipts.ReceiptRead.statement, sb.application._RowRead.statement,
                    sb.application.WRITE_SQL["insert"]):
            backend.answers[sql] = block
        thread = threading.Thread(target=lambda: results.append(first(session, facade)))
        thread.start()
        try:
            self.assertTrue(entered.wait(5))
            sent = len(backend.log)
            refusal = second(session, facade)
            self.assertEqual(sent, len(backend.log), "the refused request sent a statement")
        finally:
            release.set()
            thread.join(10)
        return results[0], refusal

    def test_every_pair_of_callers(self):
        dependency = sb.application._Dependency(DEPENDENCY, "issuer", sb.LINEAGE[2])
        reads = dict(receipt=lambda session, facade: session.protected_read("dependency", DEPENDENCY),
                     application=lambda session, facade: facade.read(dependency, sb.KEY))
        writes = dict(receipt=lambda session, facade: session.capture("request", "op"),
                      application=lambda session, facade: facade.capture("request", "insert", sb.KEY, 7))
        for writer, calls, outcome in ((False, reads, "SATISFIED"), (True, writes, "EXACT")):
            for first in calls:
                for second in calls:
                    with self.subTest(writer=writer, first=first, second=second):
                        finished, refusal = self.busy(calls[first], calls[second], writer=writer)
                        self.assertEqual(outcome, finished.outcome)
                        self.assertEqual(("UNSUPPORTED", "LEASE_BUSY"), (refusal.outcome, refusal.reason))

    def test_a_session_with_an_open_transaction_is_refused_and_stays(self):
        backend = Backend()
        session, _ = opened(self, backend)
        backend.statements()
        backend.info.transaction_status = sb.INTRANS
        result = session.protected_read("dependency", DEPENDENCY)
        self.assertEqual(("UNSUPPORTED", "SESSION_BUSY"), (result.outcome, result.reason))
        self.assertEqual([], backend.statements())
        self.assertFalse(backend.closed)
        backend.info.transaction_status = sb.IDLE
        self.assertEqual("SATISFIED", session.protected_read("dependency", DEPENDENCY).outcome)

    def test_a_session_of_the_other_role_is_refused(self):
        reader, _ = opened(self, Backend())
        writer, _ = opened(self, Backend(writer=True))
        self.assertEqual("UNSUPPORTED", reader.capture("request", "op").outcome)
        self.assertEqual("UNSUPPORTED", writer.protected_read("dependency", DEPENDENCY).outcome)


class ReadAnswerTests(unittest.TestCase):
    """Every answer that decides a read names the leased backend, or the read ends without rows."""

    def read(self, backend, **options):
        session, _ = opened(self, backend)
        backend.statements()
        return session.protected_read("dependency", DEPENDENCY, **options)

    def test_the_statements_of_a_read(self):
        backend = Backend()
        self.assertEqual("SATISFIED", self.read(backend).outcome)
        self.assertEqual(READ, backend.statements())

    def test_an_answer_of_another_backend(self):
        cases = dict(role=(sb.receipts.READER_ROLE_SQL, 1), rows=(sb.receipts.ReceiptRead.statement, 4))
        for name, (sql, sent) in cases.items():
            with self.subTest(name):
                backend = Backend()
                backend.answers[sql] = elsewhere(backend, sql)
                result = self.read(backend)
                self.assertEqual(("TOPOLOGY_CHANGED", "INCARNATION", None),
                                 (result.outcome, result.reason, result.receipt))
                self.assertEqual(READ[:sent], backend.statements())
                self.assertTrue(backend.closed)

    def test_an_observation_of_another_backend(self):
        """Also when the other backend has the same process ID and start time."""
        for changes in ({}, dict(pid=sb.BACKEND)):
            for stage in range(2):
                with self.subTest(stage=stage, changes=changes):
                    backend = Backend()
                    own = [None] * stage
                    backend.answers[statements.OBSERVE_SQL] = Script(
                        *own, elsewhere(backend, statements.OBSERVE_SQL, **changes))
                    result = self.read(backend)
                    self.assertEqual(("TOPOLOGY_CHANGED", None), (result.outcome, result.receipt))
                    self.assertTrue(backend.closed)

    def test_an_answer_without_a_readable_incarnation(self):
        for document in (None, "", "{}", "[]", '{"incarnation": null}', '{"incarnation": {}}', 7):
            with self.subTest(document=document):
                backend = Backend()
                backend.answers[sb.receipts.ReceiptRead.statement] = (document, "1:1:", sb.STARTED, 0, "[]")
                self.assertEqual("TOPOLOGY_CHANGED", self.read(backend).outcome)

    def test_a_promoted_reader(self):
        backend = Backend()

        def promoted(params):
            backend.recovery = False

        backend.answers[statements.OBSERVE_SQL] = promoted
        self.assertEqual("TOPOLOGY_CHANGED", self.read(backend).outcome)
        self.assertTrue(backend.closed)

    def test_a_deciding_statement_has_exactly_one_row(self):
        for sql in (sb.receipts.READER_ROLE_SQL, statements.OBSERVE_SQL, sb.receipts.ReceiptRead.statement):
            for rows in (0, 2):
                with self.subTest(sql=sql.split()[2], rows=rows):
                    backend = Backend()
                    backend.answers[sql] = lambda params, sql=sql, rows=rows: [backend.default(sql, params)] * rows
                    result = self.read(backend)
                    self.assertEqual(("HISTORY_UNKNOWN", None), (result.outcome, result.receipt))

    def test_the_wait_is_no_evidence(self):
        """A successful WAIT only leads to the next observation."""
        backend = Backend(validations=[sb.BEHIND, sb.BEHIND])
        self.assertEqual("BEHIND", self.read(backend, wait_ms=1000).outcome)
        self.assertEqual(1, backend.statements().count(statements.WAIT_SQL))

    def test_the_role_is_asked_in_every_read(self):
        backend = Backend()
        session, _ = opened(self, backend)
        for _ in range(3):
            self.assertEqual("SATISFIED", session.protected_read("dependency", DEPENDENCY).outcome)
        self.assertEqual(3, backend.statements().count(sb.receipts.READER_ROLE_SQL))

    def test_a_reader_that_holds_a_call_of_the_write_protocol(self):
        for forbidden, needed, outcome in ((True, True, "UNSUPPORTED:READER_ROLE"),
                                           (None, True, "UNSUPPORTED:READER_ROLE"),
                                           (False, False, "UNSUPPORTED:PRIVILEGE_MISSING"),
                                           (False, None, "UNSUPPORTED:PRIVILEGE_MISSING")):
            with self.subTest(forbidden=forbidden, needed=needed):
                backend = Backend()
                backend.answers[sb.receipts.READER_ROLE_SQL] = (backend.document(), *sb.USERS, forbidden, needed)
                self.assertEqual(outcome, self.read(backend).outcome)
                self.assertEqual(READ[:1], backend.statements())
                self.assertFalse(backend.closed)

    def test_a_read_that_ran_outside_its_read_only_transaction(self):
        """BEGIN then went to another backend, and the statement could have written."""
        backend, sql = Backend(), sb.receipts.ReceiptRead.statement

        def alone(params):
            backend.info.transaction_status = sb.IDLE
            return backend.default(sql, params)

        backend.answers[sql] = alone
        result = self.read(backend)
        self.assertEqual(("TOPOLOGY_CHANGED", "OUTSIDE_TRANSACTION", None),
                         (result.outcome, result.reason, result.receipt))
        self.assertEqual(READ[:4], backend.statements())
        self.assertTrue(backend.closed)

    def test_a_backend_that_has_a_transaction_open_already(self):
        """The read would run on a snapshot that somebody else took, perhaps before the write."""
        backend = Backend()
        other = backend.answers.setdefault

        def meanwhile(params):
            backend.info.transaction_status = sb.INTRANS
            backend.answers.pop(statements.BEGIN_READ["read committed"])
            return backend.answer(statements.BEGIN_READ["read committed"], params)

        other(statements.BEGIN_READ["read committed"], meanwhile)
        result = self.read(backend)
        self.assertEqual(("TOPOLOGY_CHANGED", "FOREIGN_TRANSACTION", None),
                         (result.outcome, result.reason, result.receipt))
        self.assertNotIn(sb.receipts.ReceiptRead.statement, backend.statements())
        self.assertTrue(backend.closed)

    def test_a_session_that_runs_as_another_user_now(self):
        """The kept negotiation result belongs to the users that asked for it."""
        for users in (("another", sb.USERS[1]), (sb.USERS[0], "another"), (None, None)):
            with self.subTest(users=users):
                backend = Backend()
                backend.answers[sb.receipts.READER_ROLE_SQL] = (backend.document(), *users, False, True)
                result = self.read(backend)
                self.assertEqual(("TOPOLOGY_CHANGED", "SESSION_USER"), (result.outcome, result.reason))
                self.assertEqual(READ[:1], backend.statements())
                self.assertTrue(backend.closed)


class WriteAnswerTests(unittest.TestCase):
    """The write side: the connection stays the one of the lease, and the backend says after each
    statement that the transaction is still open."""

    def capture(self, backend, **options):
        session, _ = opened(self, backend)
        backend.statements()
        return session.capture("request", "op", **options)

    def test_the_statements_of_a_write(self):
        backend = Backend(writer=True)
        result = self.capture(backend)
        self.assertEqual(("EXACT", exact_token("request"), "COMMITTED"), (result.outcome, result.token, result.state))
        self.assertEqual(WRITE, backend.statements())

    def test_a_transaction_that_was_open_before_begin(self):
        backend = Backend(writer=True)

        def meanwhile(params):
            backend.info.transaction_status = sb.INTRANS
            backend.notices.append("WARNING:  25001\n")
            return "BEGIN"

        backend.answers["BEGIN"] = meanwhile
        result = self.capture(backend)
        self.assertEqual(("TOPOLOGY_CHANGED", "FOREIGN_TRANSACTION", "NOT_COMMITTED"),
                         (result.outcome, result.reason, result.state))
        self.assertEqual(WRITE[:1], backend.statements())
        self.assertTrue(backend.closed)

    def test_a_transaction_that_is_not_open_any_more(self):
        """A backend without a transaction runs the next statement on its own."""
        def closing(backend, sql):
            def answer(params):
                row = backend.default(sql, params)
                backend.info.transaction_status = sb.IDLE
                return row
            return answer

        for sql, sent, state in ((statements.ARM_SQL, 2, "NOT_COMMITTED"), (sb.receipts.WRITE_SQL, 3, "UNKNOWN"),
                                 (statements.TRANSACTION_ID_SQL, 4, "NOT_COMMITTED")):
            with self.subTest(sql=sql):
                backend = Backend(writer=True)
                backend.answers[sql] = closing(backend, sql)
                result = self.capture(backend)
                self.assertEqual((None, state, "OUTSIDE_TRANSACTION"), (result.token, result.state, result.reason))
                self.assertEqual("COMMIT_UNKNOWN" if state == "UNKNOWN" else "TOPOLOGY_CHANGED", result.outcome)
                self.assertEqual(WRITE[:sent], backend.statements())
                self.assertTrue(backend.closed)

    def test_a_commit_without_a_transaction_is_not_committed(self):
        """The backend under the connection was replaced after the last statement: COMMIT is
        acknowledged, with a warning, and says nothing about the transaction of this client."""
        backend = Backend(writer=True)

        def replaced(params):
            backend.info.transaction_status = sb.IDLE
            backend.notices.append("WARNING:  25P01\n")
            return "COMMIT"

        backend.answers["COMMIT"] = replaced
        result = self.capture(backend)
        self.assertEqual(("COMMIT_UNKNOWN", "UNKNOWN", "NO_TRANSACTION", None),
                         (result.outcome, result.state, result.reason, result.token))
        self.assertEqual(WRITE[:5], backend.statements())
        self.assertTrue(backend.closed)

    def test_other_warnings_of_commit_are_reported_with_the_result(self):
        """A cancelled wait for a synchronous standby: committed, with a warning."""
        backend = Backend(writer=True)

        def warned(params):
            backend.notices.append("VAROVÁNÍ:  01000\n")
            return "COMMIT"

        backend.answers["COMMIT"] = warned
        result = self.capture(backend)
        self.assertEqual(("EXACT", ("01000",)), (result.outcome, result.envelope.warnings))

    def test_a_warning_that_cannot_be_read_proves_nothing(self):
        for text, verbosity in (("WARNING:  there is no transaction in progress\n", lambda connection, level: level),
                                ("WARNING:  25P01\n", None)):
            with self.subTest(text=text), mock.patch.object(sb.transport, "_SET_VERBOSITY", verbosity):
                backend = Backend(writer=True)

                def warned(params):
                    backend.notices.append(text)
                    return "COMMIT"

                backend.answers["COMMIT"] = warned
                result = self.capture(backend)
                self.assertEqual(("COMMIT_UNKNOWN", "WARNING_UNREADABLE"), (result.outcome, result.reason))

    def test_warnings_from_before_the_commit_do_not_count(self):
        backend = Backend(writer=True)
        backend.notices.append("WARNING:  25P01\n")
        self.assertEqual("EXACT", self.capture(backend).outcome)

    def test_a_commit_of_an_aborted_transaction(self):
        backend = Backend(writer=True, answers={"COMMIT": "ROLLBACK"})
        result = self.capture(backend)
        self.assertEqual(("WRITE_FAILED", "NOT_COMMITTED"), (result.outcome, result.state))

    def test_a_token_that_belongs_to_another_transaction(self):
        # Another transaction or cluster proves nothing about this COMMIT; another history does.
        others = dict(request=(exact_token("another"), "UNKNOWN"),
                      xid=(exact_token("request", xid=sb.XID + 1), "UNKNOWN"),
                      system=(exact_token("request", system=sb.SYSTEM + 1), "UNKNOWN"),
                      timeline=(exact_token("request", timeline=3), "COMMITTED"),
                      history=(exact_token("request", forks=((1, 0x1000028),)), "COMMITTED"))
        for name, (token, state) in others.items():
            with self.subTest(name):
                backend = Backend(writer=True, answers={statements.TAKE_SQL: (token,)})
                result = self.capture(backend)
                self.assertEqual((state, "TOKEN_MISMATCH", None), (result.state, result.reason, result.token))
                self.assertEqual("COMMIT_UNKNOWN" if state == "UNKNOWN" else "COMMITTED_NO_TOKEN", result.outcome)
                self.assertTrue(backend.closed)

    def test_a_commit_on_another_backend_without_a_warning(self):
        """The other backend has a transaction of its own or keeps warnings to itself: COMMIT looks
        good, and only the delivery shows that this backend never armed the transaction."""
        for delivery, lost in (("take", {statements.TAKE_SQL: ("UNAVAILABLE:NO_TOKEN",)}), ("report", {})):
            with self.subTest(delivery=delivery):
                backend = Backend(writer=True, answers=lost)

                def replaced(params):
                    backend.armed = None
                    return "COMMIT"

                backend.answers["COMMIT"] = replaced
                result = self.capture(backend, delivery=delivery)
                self.assertEqual(("COMMIT_UNKNOWN", "UNKNOWN", None), (result.outcome, result.state, result.token))
                self.assertTrue(backend.closed)

    def test_messages_that_are_no_warnings_do_not_count(self):
        """INFO always reaches the client, whatever client_min_messages says."""
        backend = Backend(writer=True)

        def informed(params):
            backend.notices.append("INFO:  00000\n")
            return "COMMIT"

        backend.answers["COMMIT"] = informed
        result = self.capture(backend)
        self.assertEqual(("EXACT", ()), (result.outcome, result.envelope.warnings))

    def test_a_refused_take(self):
        backend = Backend(writer=True, answers={statements.TAKE_SQL: ("UNAVAILABLE:DURABILITY_UNPROVED",)})
        result = self.capture(backend)
        self.assertEqual(("COMMITTED_NO_TOKEN", "DURABILITY_UNPROVED", "COMMITTED"),
                         (result.outcome, result.reason, result.state))

    def test_report_delivery(self):
        backend = Backend(writer=True)
        result = self.capture(backend, delivery="report")
        self.assertEqual(("EXACT", exact_token("request")), (result.outcome, result.token))
        self.assertEqual([statements.REPORT_ARM_SQL if sql == statements.ARM_SQL else sql for sql in WRITE[:5]],
                         backend.statements())

    def test_without_the_word_or_the_privilege_the_token_is_taken(self):
        for changes in (dict(capabilities=()), dict(privileges=(True, True, True, False))):
            with self.subTest(changes=changes):
                backend = Backend(writer=True)
                backend.negotiations = [backend.negotiation(**changes)]
                self.assertEqual("EXACT", self.capture(backend, delivery="report").outcome)
                self.assertEqual(WRITE, backend.statements())

    def test_a_replaced_connection_object(self):
        """The session is re-established or exchanged before a step of the write: the next statement
        is not sent, on either connection, and the state is the one of what was sent before."""
        for phase, sent, outcome, state in (("before_arm", 1, "TOPOLOGY_CHANGED", "NOT_COMMITTED"),
                                            ("before_write", 2, "TOPOLOGY_CHANGED", "NOT_COMMITTED"),
                                            ("before_commit", 4, "TOPOLOGY_CHANGED", "NOT_COMMITTED"),
                                            ("before_take", 5, "COMMITTED_NO_TOKEN", "COMMITTED")):
            with self.subTest(phase=phase):
                backend, replacement = Backend(writer=True), Backend(writer=True, pid=sb.BACKEND + 1, random=OTHER)
                self.addCleanup(replacement.dispose)
                session, _ = opened(self, backend)
                backend.statements()

                def swap(session, name, details):
                    if name == phase:
                        session._connection = replacement

                session.handler = swap
                result = session.capture("request", "op")
                self.assertEqual((outcome, state, None), (result.outcome, result.state, result.token))
                self.assertEqual(WRITE[:sent], backend.statements())
                self.assertEqual([], replacement.statements())
                self.assertTrue(backend.closed)


class InvalidationTests(unittest.TestCase):
    def test_an_error_ends_the_session(self):
        for code, outcome in (("57014", "CANCELLED"), ("57P01", "TOPOLOGY_CHANGED"), ("08006", "TOPOLOGY_CHANGED"),
                              (None, "TOPOLOGY_CHANGED"), ("40001", "TOPOLOGY_CHANGED"), ("XX000", "HISTORY_UNKNOWN")):
            for sql in (sb.receipts.READER_ROLE_SQL, statements.OBSERVE_SQL, statements.BEGIN_READ["read committed"],
                        sb.receipts.ReceiptRead.statement, "COMMIT"):
                with self.subTest(code=code, sql=sql.split()[:2]):
                    backend = Backend()
                    session, direct = opened(self, backend)
                    backend.answers[sql] = sb.sql_error(code)
                    result = session.protected_read("dependency", DEPENDENCY)
                    self.assertEqual((outcome, None), (result.outcome, result.receipt))
                    self.assertTrue(backend.closed)
                    self.assertEqual(1, direct.counters.snapshot()["lease", "ERROR"])
                    backend.statements()
                    # The next request is refused before any statement.
                    self.assertEqual("TOPOLOGY_CHANGED", session.protected_read("dependency", DEPENDENCY).outcome)
                    self.assertEqual([], backend.statements())

    def test_no_server_text_reaches_a_result(self):
        backend = Backend(answers={sb.receipts.ReceiptRead.statement: sb.sql_error("XX000", "secret row value")})
        session, _ = opened(self, backend)
        result = session.protected_read("dependency", DEPENDENCY)
        self.assertEqual("XX000", result.reason)
        self.assertNotIn("secret", repr(result) + repr(result.envelope))

    def test_a_replaced_declaration(self):
        for phase, statements_sent in (("pre_snapshot", 2), ("before_release", 6)):
            with self.subTest(phase=phase):
                backend, declarations = Backend(), sb.Declarations()
                session, direct = opened(self, backend, declarations=declarations)
                backend.statements()

                def replace(session, name, details):
                    if name == phase:
                        declarations.replace()

                session.handler = replace
                result = session.protected_read("dependency", DEPENDENCY)
                self.assertEqual(("TOPOLOGY_CHANGED", "GENERATION", None),
                                 (result.outcome, result.reason, result.receipt))
                self.assertEqual(READ[:statements_sent], backend.statements())
                self.assertEqual(1, direct.counters.snapshot()["lease", "GENERATION"])

    def test_a_declaration_replaced_before_the_delivery_ends_the_writer_session(self):
        """The backend still holds the result of the write; the next write would be refused there."""
        backend, declarations = Backend(writer=True), sb.Declarations()
        session, _ = opened(self, backend, declarations=declarations)

        def replace(session, name, details):
            if name == "before_take":
                declarations.replace()

        session.handler = replace
        result = session.capture("request", "op")
        self.assertEqual(("COMMITTED_NO_TOKEN", "GENERATION", "COMMITTED"),
                         (result.outcome, result.reason, result.state))
        self.assertTrue(backend.closed)

    def test_a_label_that_moved_to_another_node(self):
        """The session was authenticated against the endpoint of the older declaration."""
        for writer in (False, True):
            with self.subTest(writer=writer):
                backend, declarations = Backend(writer=writer), sb.Declarations()
                session, direct = opened(self, backend, declarations=declarations)
                backend.statements()
                declarations.addresses["writer" if writer else "reader"] = "127.0.0.2"
                declarations.replace()
                result = (session.capture("request", "op") if writer else
                          session.protected_read("dependency", DEPENDENCY))
                self.assertEqual(("TOPOLOGY_CHANGED", "DESIGNATION"), (result.outcome, result.reason))
                self.assertEqual([], backend.statements())
                self.assertTrue(backend.closed)

    def test_a_replaced_declaration_leaves_an_idle_reader_usable(self):
        """The next lease verifies the session again, under the declaration that is then in force."""
        backend, declarations = Backend(), sb.Declarations()
        session, _ = opened(self, backend, declarations=declarations)

        def replace(session, name, details):
            if name == "before_release":
                declarations.replace()

        session.handler = replace
        self.assertEqual("TOPOLOGY_CHANGED", session.protected_read("dependency", DEPENDENCY).outcome)
        self.assertFalse(backend.closed)
        session.handler = None
        self.assertEqual("SATISFIED", session.protected_read("dependency", DEPENDENCY).outcome)

    def test_a_target_that_is_not_designated_any_more(self):
        backend, declarations = Backend(), sb.Declarations()
        session, _ = opened(self, backend, declarations=declarations)
        backend.statements()
        load = declarations.load
        declarations.load = lambda: _without_reader(load())
        self.assertEqual("AUTHORITY_UNKNOWN", session.protected_read("dependency", DEPENDENCY).outcome)
        self.assertEqual([], backend.statements())

    def test_a_kept_result_ends_with_a_refusal_that_names_the_state(self):
        backend = Backend(validations=[("UNSUPPORTED", sb.REPLAYED), sb.COVERED])
        session, _ = opened(self, backend)
        backend.statements()
        self.assertEqual("UNSUPPORTED", session.protected_read("dependency", DEPENDENCY).outcome)
        self.assertNotIn(statements.NEGOTIATE_SQL, backend.statements())
        self.assertEqual("SATISFIED", session.protected_read("dependency", DEPENDENCY).outcome)
        self.assertEqual([statements.NEGOTIATE_SQL, *READ], backend.statements())

    def test_a_later_negotiation_with_another_backend(self):
        backend = Backend(validations=[("UNSUPPORTED", sb.REPLAYED)])
        backend.negotiations = [backend.negotiation(), backend.negotiation(random=OTHER)]
        session, _ = opened(self, backend)
        session.protected_read("dependency", DEPENDENCY)
        backend.statements()
        result = session.protected_read("dependency", DEPENDENCY)
        self.assertEqual(("TOPOLOGY_CHANGED", "INCARNATION"), (result.outcome, result.reason))
        self.assertEqual([statements.NEGOTIATE_SQL], backend.statements())
        self.assertTrue(backend.closed)

    def test_an_exception_of_an_observer_ends_the_session_and_goes_on(self):
        """An observation point belongs to the laboratory: its failed check is no result of a request."""
        for error in (KeyboardInterrupt, AssertionError("a check of the suite")):
            for writer in (False, True):
                with self.subTest(error=error, writer=writer):
                    backend = Backend(writer=writer)
                    session, _ = opened(self, backend)

                    def fail(session, name, details):
                        raise error

                    session.handler = fail
                    with self.assertRaises(error if isinstance(error, type) else type(error)):
                        if writer:
                            session.capture("request", "op")
                        else:
                            session.protected_read("dependency", DEPENDENCY)
                    self.assertTrue(backend.closed)


def _without_reader(declaration):
    """The declaration of this moment, without a reader."""
    endpoints = {"writer": declaration.endpoints["writer"]}
    authority = sb.lineage.Authority(sb.SYSTEM, sb.DATABASE, sb.HISTORY, frozenset())
    return sb.declared.Declaration("writer", declaration.database, authority, endpoints, declaration.revision,
                                   declaration.lineage)


if __name__ == "__main__":
    unittest.main()
