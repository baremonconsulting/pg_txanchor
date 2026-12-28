"""TXA-60: the helpers of the laboratory checks that run the client against real servers.

The checks themselves need servers; these tests cover how they read the statement log
of a server and how they judge what a session of the client sent.  They need no server.
"""

import json
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))

import scripted_backend as sb  # noqa: E402  (the loader of the lab modules)

statement_log, unqualified, negotiation, contract, checks, matrix, matrix_audit = sb.load(
    "statement_log", "verify_unqualified_client", "negotiation", "contract_sql", "verify_negotiation",
    "verify_candidate_matrix", "audit_candidate_matrix")

SESSION, NEGOTIATE, IDENTITY = (" ".join(sql.split()) for sql in (
    contract.SESSION_SQL, contract.NEGOTIATE_SQL, contract.IDENTITY_SQL))


def logged(pid, sql, prefix=""):
    """The lines that a server writes for one statement with log_statement = all."""
    first, *rest = sql.split("\n")
    lines = [f"2026-12-27 09:00:00.001 UTC [{pid}] {prefix}LOG:  statement: {first}"]
    return "\n".join(lines + ["\t" + line for line in rest]) + "\n"


class StatementLogTests(unittest.TestCase):
    def test_statements_are_read_in_log_order_with_their_backend(self):
        text = (logged(4242, "SELECT 1") + logged(4243, "BEGIN") + logged(4242, "COMMIT"))
        self.assertEqual([(4242, "SELECT 1"), (4243, "BEGIN"), (4242, "COMMIT")],
                         statement_log.statements(text))

    def test_a_statement_of_several_lines_is_one_statement(self):
        text = logged(4242, contract.NEGOTIATE_SQL) + logged(4242, contract.IDENTITY_SQL)
        self.assertEqual([(4242, NEGOTIATE), (4242, IDENTITY)], statement_log.statements(text))

    def test_the_application_name_field_of_the_lab_prefix_is_accepted(self):
        self.assertEqual([(77, "SELECT 1")],
                         statement_log.statements(logged(77, "SELECT 1", prefix="[txa4-direct] ")))

    def test_other_entries_are_no_statements(self):
        text = ("2026-12-27 09:00:00.001 UTC [4242] ERROR:  function txanchor.negotiate() does not exist at character 8\n"
                "2026-12-27 09:00:00.001 UTC [4242] HINT:  No function matches the given name and argument types.\n"
                "2026-12-27 09:00:00.001 UTC [4242] STATEMENT:  SELECT txanchor.negotiate()\n"
                "2026-12-27 09:00:00.002 UTC [77] LOG:  checkpoint starting: time\n"
                "2026-12-27 09:00:00.003 UTC [4242] WARNING:  TXAnchor capture is disabled on this PostgreSQL release\n"
                "2026-12-27 09:00:00.003 UTC [4242] DETAIL:  statement: not one\n"
                "TRAP: failed Assert(\"statement: no\"), File: \"x.c\", Line: 1, PID: 4242\n")
        self.assertEqual([], statement_log.statements(text))
        self.assertEqual([(4242, "function txanchor.negotiate() does not exist at character 8")],
                         statement_log.errors(text))

    def test_a_continuation_line_belongs_only_to_a_statement(self):
        text = ("2026-12-27 09:00:00.001 UTC [4242] ERROR:  syntax error\n"
                "\tSELECT 2\n" + logged(4242, "SELECT 1") +
                "2026-12-27 09:00:00.002 UTC [4242] LOG:  disconnection\n\tSELECT 3\n")
        self.assertEqual([(4242, "SELECT 1")], statement_log.statements(text))

    def test_the_shape_of_a_statement_hides_its_literals(self):
        self.assertEqual("SELECT txanchor.arm('?')", statement_log.shape("SELECT txanchor.arm('request-7')"))
        self.assertEqual("SELECT f('?', '?') -- '?'", statement_log.shape("SELECT f('a''b', '') -- 'c'"))
        self.assertEqual("BEGIN", statement_log.shape("BEGIN"))


class UnqualifiedClientTests(unittest.TestCase):
    """What the check of an unqualified release accepts as a refused session."""

    REFUSED = "UNSUPPORTED:SERVER_VERSION_UNQUALIFIED"

    def test_a_session_refused_by_its_negotiation_passes(self):
        unqualified.judge("writer", self.REFUSED, [SESSION, NEGOTIATE])

    def test_a_session_that_opened_fails(self):
        with self.assertRaisesRegex(RuntimeError, "writer session: expected .*UNQUALIFIED, got None"):
            unqualified.judge("writer", None, [SESSION, NEGOTIATE, IDENTITY])

    def test_another_refusal_fails(self):
        # The refusal of arm, which a session reaches only after its negotiation.
        with self.assertRaisesRegex(RuntimeError, "reader session: expected .*UNQUALIFIED, got UNSUPPORTED$"):
            unqualified.judge("reader", "UNSUPPORTED", [SESSION, NEGOTIATE])

    def test_a_failure_names_the_error_behind_the_refusal(self):
        with self.assertRaisesRegex(RuntimeError, r"got AUTHORITY_UNKNOWN \(connection refused\)$"):
            unqualified.judge("writer", "AUTHORITY_UNKNOWN", [], cause="connection refused\n")

    def test_a_session_that_sent_another_statement_fails(self):
        for sent in ([SESSION, NEGOTIATE, IDENTITY], [SESSION, IDENTITY], [SESSION], [], [NEGOTIATE],
                     [NEGOTIATE, SESSION], [SESSION, NEGOTIATE, NEGOTIATE]):
            with self.subTest(statements=len(sent)):
                with self.assertRaisesRegex(RuntimeError, "writer session: sent"):
                    unqualified.judge("writer", self.REFUSED, sent)

    def test_another_expected_refusal_is_judged_the_same_way(self):
        unqualified.judge("reader", "UNSUPPORTED:42883", [SESSION, NEGOTIATE], want="UNSUPPORTED:42883")
        with self.assertRaisesRegex(RuntimeError, "reader session: expected UNSUPPORTED:42883, got UNSUPPORTED:58P01"):
            unqualified.judge("reader", "UNSUPPORTED:58P01", [SESSION, NEGOTIATE], want="UNSUPPORTED:42883")

    def test_the_identity_statement_calls_validate(self):
        # The reason the negotiation comes before it.  The settings call nothing of the extension.
        self.assertIn("txanchor.validate(", IDENTITY)
        self.assertNotIn("txanchor.validate(NULL", NEGOTIATE)
        self.assertNotIn("txanchor", SESSION)

    def test_the_cause_of_a_refusal_keeps_the_code_alone(self):
        # The text of a server's error may name objects and values; the checks read it in the log.
        failure = sb.sql_error("42883", "function txanchor.negotiate() does not exist")
        backend = sb.Backend(writer=True, answers={contract.NEGOTIATE_SQL: failure})
        self.addCleanup(backend.dispose)
        with self.assertRaises(sb.Refusal) as refused, sb.Client(backend).open(writer=True):
            self.fail("the session opened")
        self.assertEqual("UNSUPPORTED:42883", refused.exception.outcome)
        self.assertEqual("42883", refused.exception.__cause__.sqlstate)
        self.assertNotIn("negotiate", str(refused.exception.__cause__))


class NegotiationCheckTests(unittest.TestCase):
    """The parts of lab/verify_negotiation.py that need no server."""

    def test_the_previous_version_is_the_source_of_the_update_script_to_the_candidate(self):
        with tempfile.TemporaryDirectory() as directory:
            for name in ("pg_txanchor--0.1.0.sql", "pg_txanchor--0.1.0--0.2.0.sql", "pg_txanchor--0.2.0--0.3.0.sql",
                         "pg_txanchor--0.3.0.sql"):
                (Path(directory) / name).touch()
            self.assertEqual("0.2.0", checks.previous_version(Path(directory), "0.3.0"))
            self.assertEqual("0.1.0", checks.previous_version(Path(directory), "0.2.0"))
            with self.assertRaisesRegex(RuntimeError, "one update script to version 0.1.0"):
                checks.previous_version(Path(directory), "0.1.0")
            (Path(directory) / "pg_txanchor--0.1.0--0.3.0.sql").touch()
            with self.assertRaisesRegex(RuntimeError, "one update script to version 0.3.0"):
                checks.previous_version(Path(directory), "0.3.0")

    def test_the_previous_version_of_this_tree_is_the_released_one(self):
        # The candidate adds negotiate(); the version before it does not have the function.
        self.assertEqual("0.7.0", checks.candidate_version())
        self.assertEqual("0.6.0", checks.previous_version(ROOT / "sql", "0.7.0"))

    def test_the_line_of_the_protocol_client_is_read_by_field(self):
        line = "first=PROTOCOL_UNPROVED second=PROTOCOL_UNPROVED after_simple=ready arm=ARMED take=UNAVAILABLE:NO_TOKEN\n"
        self.assertEqual(dict(first="PROTOCOL_UNPROVED", second="PROTOCOL_UNPROVED", after_simple="ready",
                              arm="ARMED", take="UNAVAILABLE:NO_TOKEN"), checks.protocol_states(line))

    def test_another_line_of_the_protocol_client_is_refused(self):
        for line in ("", "first=ready second=ready after_simple=ready arm=ARMED",
                     "first=ready second=ready after_simple=ready arm=ARMED take=x extra=1",
                     "second=ready first=ready after_simple=ready arm=ARMED take=x",
                     "first=ready second=ready after_simple=ready arm=ARMED take=x\nfirst=ready"):
            with self.subTest(line=line):
                with self.assertRaisesRegex(RuntimeError, "protocol client printed"):
                    checks.protocol_states(line)

    PRELOADED = dict(first="PROTOCOL_UNPROVED", second="PROTOCOL_UNPROVED", after_simple="ready", arm="ARMED",
                     take="UNAVAILABLE:ABORTED")

    def test_a_preloaded_backend_that_answers_as_every_run_saw_passes(self):
        checks.preloaded_states(self.PRELOADED, "ready", "ARMED")

    def test_a_preloaded_backend_must_answer_unproved_to_a_first_extended_statement(self):
        # The Parse of that statement comes before the first hook of the backend.  An answer
        # ready would mean that the backend lost the rule.
        for changed in (dict(first="ready", second="ready"), dict(first="ready"), dict(second="ready")):
            with self.subTest(changed=changed):
                with self.assertRaisesRegex(RuntimeError, "the extended protocol was answered with"):
                    checks.preloaded_states(dict(self.PRELOADED, **changed), "ready", "ARMED")

    def test_a_preloaded_backend_must_be_proved_by_one_simple_statement(self):
        for changed in (dict(after_simple="PROTOCOL_UNPROVED"), dict(arm="UNSUPPORTED:PROTOCOL_UNPROVED")):
            with self.subTest(changed=changed):
                with self.assertRaisesRegex(RuntimeError, "one simple statement did not prove the protocol"):
                    checks.preloaded_states(dict(self.PRELOADED, **changed), "ready", "ARMED")
        with self.assertRaisesRegex(RuntimeError, "a first statement in the simple protocol was answered with"):
            checks.preloaded_states(self.PRELOADED, "PROTOCOL_UNPROVED", "ARMED")

    def test_a_backend_that_loads_the_library_on_demand_does_not_pass_as_preloaded(self):
        # A load on demand in the extended protocol gives the same states.  Only a backend that
        # has the library when its first block opens arms there; the other answers LATE_LOAD.
        for first_block in ("UNSUPPORTED:LATE_LOAD", "UNSUPPORTED:PROTOCOL_UNPROVED", "ARMED:7", ""):
            with self.subTest(first_block=first_block):
                with self.assertRaisesRegex(RuntimeError, "did not preload the library"):
                    checks.preloaded_states(self.PRELOADED, "ready", first_block)

    def test_a_line_of_another_case_of_the_protocol_client_is_read_by_its_own_fields(self):
        self.assertEqual(dict(arm="UNSUPPORTED:LATE_LOAD"),
                         checks.protocol_states("arm=UNSUPPORTED:LATE_LOAD\n", ("arm",)))
        # Without its fields a line is read as the one of negotiate-extended-first.
        with self.assertRaisesRegex(RuntimeError, "protocol client printed"):
            checks.protocol_states("arm=ARMED\n")

    def test_the_line_of_a_report_case_is_read_by_its_fields(self):
        line = "state=ready word=offered report=ARMED:<sequence>\n"
        self.assertEqual(dict(state="ready", word="offered", report="ARMED:<sequence>"),
                         checks.protocol_states(line, checks.REPORT_FIELDS))
        with self.assertRaisesRegex(RuntimeError, "protocol client printed"):
            checks.protocol_states(line)

    def test_a_regular_backend_must_offer_the_capability_word_and_arm_with_report(self):
        offered = dict(state="ready", word="offered", report="ARMED:<sequence>")
        checks.report_offered("simple first", offered, "ready")
        checks.report_offered("extended first", dict(offered, state="PROTOCOL_UNPROVED"), "PROTOCOL_UNPROVED")
        for changed in (dict(word="absent"), dict(report="UNSUPPORTED:TOKEN_DELIVERY"), dict(report="ARMED"),
                        dict(state="PROTOCOL_UNPROVED")):
            with self.subTest(changed=changed):
                with self.assertRaisesRegex(RuntimeError, "simple first: the capability word and the report arm"):
                    checks.report_offered("simple first", dict(offered, **changed), "ready")

    def test_a_node_without_the_library_keeps_every_other_library_of_its_installation(self):
        # The WAL receiver loads its library through dynamic_library_path as well: a directory
        # that held nothing would describe a standby that cannot follow its primary.
        with tempfile.TemporaryDirectory() as directory:
            installed, node = Path(directory, "installed"), Path(directory, "node")
            installed.mkdir()
            node.mkdir()
            for name in ("libpqwalreceiver.so", "plpgsql.so", "pg_txanchor.so"):
                (installed / name).write_text(name)
            checks.link_libraries(installed, node, without="pg_txanchor.so")
            self.assertEqual(["libpqwalreceiver.so", "plpgsql.so"], sorted(path.name for path in node.iterdir()))
            self.assertEqual("libpqwalreceiver.so", (node / "libpqwalreceiver.so").read_text())

    def test_a_node_without_the_library_needs_an_installation_that_has_it(self):
        # Otherwise the case would pass on an installation that never had the file.
        with tempfile.TemporaryDirectory() as directory:
            installed, node = Path(directory, "installed"), Path(directory, "node")
            installed.mkdir()
            node.mkdir()
            (installed / "plpgsql.so").touch()
            with self.assertRaisesRegex(RuntimeError, "pg_txanchor.so is not in"):
                checks.link_libraries(installed, node, without="pg_txanchor.so")

    def test_the_error_behind_a_refusal_names_what_the_case_is_about(self):
        message = 'could not find function "pg_txanchor_negotiate_0_7" in file "/lib/pg_txanchor.so"'
        self.assertEqual(message, checks.explained("old-library-in-session", [message],
                                                   'could not find function "pg_txanchor_'))

    def test_a_refusal_for_another_reason_with_the_same_sqlstate_fails(self):
        # A catalogue without the function and a library without the symbol both give 42883.
        other, about = "function txanchor.negotiate() does not exist", 'could not find function "pg_txanchor_'
        with self.assertRaisesRegex(RuntimeError, "standby-with-older-library: the refusal does not name"):
            checks.explained("standby-with-older-library", [other], about)
        # Nor does a refusal without an error, or with a second one that this case does not know.
        for messages in ([], [about, other]):
            with self.assertRaisesRegex(RuntimeError, "node-without-library: the refusal does not name"):
                checks.explained("node-without-library", messages, about)

    def test_an_update_in_a_session_with_the_previous_library_must_fail_and_change_nothing(self):
        class Failure(Exception):
            pgcode = "42883"

        error = Failure('could not find function "pg_txanchor_negotiate_0_7" in file "/lib/pg_txanchor.so"\n')
        case = "old-library-in-session"
        self.assertEqual('could not find function "pg_txanchor_negotiate_0_7" in file "/lib/pg_txanchor.so"',
                         checks.update_refused(case, error, "0.6.0", "0.6.0"))
        with self.assertRaisesRegex(RuntimeError, "updated the extension"):
            checks.update_refused(case, None, "0.7.0", "0.6.0")
        with self.assertRaisesRegex(RuntimeError, "left version 0.7.0"):
            checks.update_refused(case, error, "0.7.0", "0.6.0")
        Failure.pgcode = "42501"
        with self.assertRaisesRegex(RuntimeError, "failed with 42501"):
            checks.update_refused(case, error, "0.6.0", "0.6.0")
        Failure.pgcode = "42883"
        with self.assertRaisesRegex(RuntimeError, "does not name"):
            checks.update_refused(case, Failure("function txanchor.negotiate() does not exist"), "0.6.0", "0.6.0")

    def test_the_authority_file_supplies_an_incarnation_for_the_writer(self):
        """The client starts no write without one.  Each cluster is a branch of its own and keeps its value."""
        written = []

        class Connection:
            __enter__ = lambda self: self  # noqa: E731
            __exit__ = lambda self, *error: None  # noqa: E731

        run = checks.Run.__new__(checks.Run)
        run.fixture = SimpleNamespace(endpoint=lambda node: {}, replace_declaration=written.append, incarnations={})
        primary, standby, other = (SimpleNamespace(name=name, db="postgres", connection=Connection)
                                   for name in ("primary", "standby", "other"))
        with mock.patch.object(checks, "value", lambda conn, sql: 1):
            for writer, readers in ((primary, [standby]), (primary, []), (other, [])):
                run.declare(writer, readers)
        first, again, second = (document["lineage"]["1"] for document in written)
        self.assertRegex(first, "^[0-9a-f]{32}$")
        self.assertEqual(first, again)
        self.assertNotEqual(first, second)

    def test_every_case_runs_with_an_older_installation_and_injection_points(self):
        self.assertEqual({}, checks.unavailable(old_installation=True, injection_points=True))

    def test_cases_that_need_an_older_library_are_named_as_not_run_without_one(self):
        missing = checks.unavailable(old_installation=False, injection_points=True)
        self.assertEqual({"old-library-in-session", "standby-with-older-library"}, set(missing))
        for reason in missing.values():
            self.assertIn("--old-pg-config", reason)

    def test_the_failed_draw_is_named_as_not_run_without_injection_points(self):
        missing = checks.unavailable(old_installation=True, injection_points=False)
        self.assertEqual({"incarnation-unavailable"}, set(missing))
        self.assertIn("injection points", missing["incarnation-unavailable"])

    def test_cases_that_cannot_run_are_cases_of_the_check(self):
        self.assertLessEqual(set(checks.unavailable(old_installation=False, injection_points=False)),
                             set(checks.CASES))
        self.assertEqual(len(checks.CASES), len(set(checks.CASES)))

    def test_the_verdict_counts_passed_cases_and_names_those_not_run(self):
        cases = [dict(case="database-not-updated", result="PASS", sqlstate="42883"),
                 dict(case="incarnation-unavailable", result="NOT RUN", reason="needs injection points")]
        self.assertEqual("PASS 1 case(s); NOT RUN 1: incarnation-unavailable (needs injection points)",
                         checks.verdict(cases, ("database-not-updated", "incarnation-unavailable")))
        self.assertEqual("PASS 1 case(s)", checks.verdict(cases[:1], ("database-not-updated",)))

    def test_the_verdict_fails_when_a_case_has_no_result_or_another_result(self):
        with self.assertRaisesRegex(RuntimeError, "no result for: node-without-library"):
            checks.verdict([dict(case="database-not-updated", result="PASS")],
                           ("database-not-updated", "node-without-library"))
        with self.assertRaisesRegex(RuntimeError, "database-not-updated: FAIL"):
            checks.verdict([dict(case="database-not-updated", result="FAIL")], ("database-not-updated",))
        with self.assertRaisesRegex(RuntimeError, "two results for: database-not-updated"):
            checks.verdict([dict(case="database-not-updated", result="PASS")] * 2, ("database-not-updated",))


class CandidateMatrixTests(unittest.TestCase):
    """Case T34 of the seeded matrix reads from a database that replaced the declared one.

    The replacement has no extension, so the session ends at its negotiation statement.
    The matrix runs only where a debugger may attach to a server process.
    """

    CLIENT = negotiation.error_outcome("3F000")

    def read(self, outcome):
        """Run case T34 against a client whose session is refused with this outcome."""
        dials, saved = [], []

        def refuse(name):
            dials.append(name)
            raise sb.Refusal(outcome)

        with tempfile.TemporaryDirectory() as path:
            document = Path(path) / "authority.json"
            document.write_text(json.dumps({"readers": ["replica"]}))
            fixture = object.__new__(matrix.CandidateFixture)
            vars(fixture).update(
                client=SimpleNamespace(dials=dials, open=refuse), document=document,
                evidence=SimpleNamespace(save=lambda name, row: saved.append((name, row))),
                authority_writers={("system", "database", "history"): "writer"},
                candidate_cases=Counter(), candidate_outcomes=Counter(),
                declare=lambda authority, writer, readers: {"readers": [node.name for node in readers]})
            fixture.reference_read(
                "T34", SimpleNamespace(name="replica"),
                SimpleNamespace(system="system", database="database", history="history"),
                [SimpleNamespace(request="request", token="TXA1:v2:exact:token", xid=7, watermark=False)],
                "CLUSTER_MISMATCH", before=matrix.Point(16, 1), gate=None, history_dir=None,
                unsupported=False, marker=None, missing_receipts=True)
        return saved

    def test_the_matrix_expects_the_refusal_that_the_client_reports(self):
        (name, row), = self.read(self.CLIENT)
        observed, = row["observations"]
        self.assertEqual(("candidate-observations", "UNSUPPORTED:3F000", "UNSUPPORTED:3F000", None, []),
                         (name, observed["expected"], observed["actual"], observed["receipt"], observed["trace"]))

    def test_the_matrix_refuses_another_outcome(self):
        for outcome in ("UNSUPPORTED", "UNSUPPORTED:42883", "CLUSTER_MISMATCH", "AUTHORITY_UNKNOWN"):
            with self.subTest(outcome=outcome), self.assertRaisesRegex(RuntimeError, "T34 wanted"):
                self.read(outcome)

    def test_the_audit_expects_the_same_refusal_and_knows_it(self):
        self.assertEqual(self.CLIENT, matrix_audit.WIRE_REFUSALS["T34"])
        self.assertIn(self.CLIENT, matrix_audit.WIRE_OUTCOMES)
        self.assertNotIn("UNSUPPORTED:42883", matrix_audit.WIRE_OUTCOMES)

    def audited(self, outcome, **changes):
        """The counters of the audit for a seed that holds only the row that the matrix saved for T34."""
        (_, row), = self.read(self.CLIENT)
        row["observations"][0].update(changes, actual=outcome)
        result = dict(seed=1, result="PASS", outcomes={outcome: 1}, cases={"T34": 1})
        fork = 2 ** 24 + 8192
        records = {
            "run": dict(seed=1, candidate=True, controls=True, verify_records=True, common_minimum=100,
                        source_manifest_sha256="0" * 64),
            "writer": dict(system=1, wal_page_size=8192, wal_segment_size=2 ** 24),
            "observations": dict(case="T34", target="replica", before=row["oracle_before"], marker=None,
                                 observations=[dict(request="request", expected="CLUSTER_MISMATCH")]),
            "candidate-observations": row,
            "oracle": dict(request="request", token="TXA1:v2:exact:token", observed_receipt=["op-request", 7]),
            "fork-oracle": dict(fork=f"0/{fork:X}"),
            "candidate-fork-placement": dict(case="page-end", start=1, boundary=fork, end=fork),
            "concurrent-writers": dict(commits_during_common_capture=[1, 1]),
            "storage": dict(verified_archive_files=1),
            "candidate-result": result,
        }
        # The lineage audit of a seed and the cases that a whole seed must hold are not part of this test.
        lineage = Counter(completed_only_false_acceptances=0)
        with tempfile.TemporaryDirectory() as path, mock.patch.multiple(
                matrix_audit, audit_seed=lambda *_args, **_options: (lineage, []), CORE_VIEWS=set(), LOSSY=set()):
            for name, record in records.items():
                (Path(path) / f"{name}.jsonl").write_text(json.dumps(record) + "\n")
            return matrix_audit.candidate_seed(Path(path), result)["verdicts"]

    def test_the_audit_judges_the_row_that_the_matrix_saved(self):
        self.assertEqual(0, self.audited(self.CLIENT)["outcome_mismatches"])
        self.assertEqual(1, self.audited("UNSUPPORTED")["outcome_mismatches"])
        with self.assertRaisesRegex(RuntimeError, "T34: invalid read outcome"):
            self.audited("UNSUPPORTED:42883")

    def test_the_audit_asks_whether_the_cycle_itself_refused(self):
        # The matrix records whole results, also of a session that was refused.
        self.assertEqual(0, self.audited(self.CLIENT)["core_disagreements"])
        # The outcome is as required, and only the workload's own check of the rows gave it.
        self.assertEqual(1, self.audited(self.CLIENT, core="SATISFIED", in_time=True)["core_disagreements"])


if __name__ == "__main__":
    unittest.main()
