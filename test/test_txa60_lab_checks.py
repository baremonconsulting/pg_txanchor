"""TXA-60: the helpers of the laboratory checks that run the client against real servers.

The checks themselves need servers; these tests cover how they read the statement log
of a server and how they judge what a session of the client sent.  They need no server.
"""

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))

from test_txa28_timeout_diagnostics import load  # noqa: E402  (the psycopg2 stand-in loader)

statement_log, unqualified, negotiation, direct = load(
    "statement_log", "verify_unqualified_client", "negotiation", "direct_client")

NEGOTIATE = " ".join(negotiation.NEGOTIATE_SQL.split())
IDENTITY = " ".join(direct.IDENTITY_SQL.split())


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
        text = logged(4242, negotiation.NEGOTIATE_SQL) + logged(4242, direct.IDENTITY_SQL)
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

    def test_a_session_refused_by_its_only_statement_passes(self):
        unqualified.judge("writer", self.REFUSED, [NEGOTIATE])

    def test_a_session_that_opened_fails(self):
        with self.assertRaisesRegex(RuntimeError, "writer session: expected .*UNQUALIFIED, got None"):
            unqualified.judge("writer", None, [NEGOTIATE, IDENTITY])

    def test_another_refusal_fails(self):
        # The refusal of arm, which a session reaches only after its negotiation.
        with self.assertRaisesRegex(RuntimeError, "reader session: expected .*UNQUALIFIED, got UNSUPPORTED$"):
            unqualified.judge("reader", "UNSUPPORTED", [NEGOTIATE])

    def test_a_failure_names_the_error_behind_the_refusal(self):
        with self.assertRaisesRegex(RuntimeError, r"got AUTHORITY_UNKNOWN \(connection refused\)$"):
            unqualified.judge("writer", "AUTHORITY_UNKNOWN", [], cause="connection refused\n")

    def test_a_session_that_sent_another_statement_fails(self):
        for sent in ([NEGOTIATE, IDENTITY], [IDENTITY], [], [NEGOTIATE, NEGOTIATE]):
            with self.subTest(statements=len(sent)):
                with self.assertRaisesRegex(RuntimeError, "writer session: sent"):
                    unqualified.judge("writer", self.REFUSED, sent)

    def test_the_identity_statement_calls_validate(self):
        # The reason the negotiation comes first: the next statement of a session calls validate.
        self.assertIn("txanchor.validate(", IDENTITY)
        self.assertNotIn("txanchor.validate(NULL", NEGOTIATE)


if __name__ == "__main__":
    unittest.main()
