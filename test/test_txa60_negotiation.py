"""The laboratory client's contract negotiation follows the shared vectors."""

import json
import re
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))

import negotiation
from direct_authority import Refusal
from verify_token_vectors import load_vectors, negotiation_row as answer


def changed(vector, **members):
    """A copy of a vector whose incarnation has other members."""
    document = json.loads(vector["document"])
    document["incarnation"].update(members)
    return dict(vector, document=json.dumps(document))


class NegotiationVectorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.vectors = load_vectors()["negotiation"]
        cls.current = next(vector for vector in cls.vectors if vector["name"] == "current")

    def outcome(self, vector, write, repeated=False):
        if "error" in vector:
            return negotiation.error_outcome(vector["error"])
        try:
            result = negotiation.parse(answer(vector))
        except Refusal as refusal:
            return refusal.outcome
        return negotiation.decide(result, write=write, required=vector.get("required", ()),
                                  repeated=repeated)

    def test_names_are_unique(self):
        self.assertTrue(self.vectors)
        self.assertEqual(len(self.vectors), len({vector["name"] for vector in self.vectors}))

    def test_read_cycle(self):
        for vector in self.vectors:
            with self.subTest(vector=vector["name"]):
                self.assertEqual(vector["read"], self.outcome(vector, write=False))

    def test_write_cycle(self):
        for vector in self.vectors:
            with self.subTest(vector=vector["name"]):
                self.assertEqual(vector["write"], self.outcome(vector, write=True))

    def test_second_protocol_unproved_ends_the_write_cycle(self):
        repeated = [vector for vector in self.vectors if "write_repeated" in vector]
        self.assertEqual(["protocol-unproved"], [vector["name"] for vector in repeated])
        for vector in repeated:
            self.assertEqual("REPEAT", self.outcome(vector, write=True))
            self.assertEqual(vector["write_repeated"], self.outcome(vector, write=True, repeated=True))
            # The state does not concern a read cycle, whatever came before.
            self.assertEqual("PROCEED", self.outcome(vector, write=False, repeated=True))

    def test_null_incarnation_is_read_only_with_a_state_that_a_failed_draw_can_have(self):
        """The server answers null exactly when it could not draw the random value.  The state is
        then BACKEND_INCARNATION_UNAVAILABLE, or SERVER_VERSION_UNQUALIFIED, which it reports first."""
        def without_incarnation(state):
            document = json.loads(self.current["document"])
            document["contracts"][negotiation.CONTRACT]["state"] = state
            document["incarnation"] = None
            return dict(self.current, document=json.dumps(document))

        self.assertEqual({"SERVER_VERSION_UNQUALIFIED", "BACKEND_INCARNATION_UNAVAILABLE"},
                         set(negotiation.WITHOUT_INCARNATION))
        for state in negotiation.WITHOUT_INCARNATION:
            with self.subTest(state=state):
                result = negotiation.parse(answer(without_incarnation(state)))
                self.assertEqual((state, None, False), (result.state, result.incarnation, result.kept))
                for write in (False, True):
                    self.assertEqual("UNSUPPORTED:" + state, negotiation.decide(result, write=write))
        # With every other state, known or not, a null incarnation is no answer of this server.
        for state in ("ready", "PROTOCOL_UNPROVED", "LATE_LOAD", "STATE_OF_A_LATER_VERSION", ""):
            with self.subTest(state=state):
                with self.assertRaises(Refusal) as refused:
                    negotiation.parse(answer(without_incarnation(state)))
                self.assertEqual("UNSUPPORTED:NEGOTIATION_MALFORMED", refused.exception.outcome)

    def test_an_error_value_that_is_no_sqlstate_has_no_meaning(self):
        """What a driver gives instead of an SQLSTATE says nothing of the connection or of a cancel."""
        for value in ("08 text", "57014x", "", 57014, b"08006", ["40001"]):
            with self.subTest(value=value):
                self.assertEqual("UNSUPPORTED:SQLSTATE_UNKNOWN", negotiation.error_outcome(value))

    def test_only_a_ready_result_is_kept(self):
        for vector in self.vectors:
            with self.subTest(vector=vector["name"]):
                if "error" in vector:
                    self.assertFalse(vector["kept"])
                    continue
                try:
                    kept = negotiation.parse(answer(vector)).kept
                except Refusal:
                    kept = False
                self.assertIs(vector["kept"], kept)

    def test_every_refusal_is_unsupported_or_a_named_error_code(self):
        for vector in self.vectors:
            for cycle in ("read", "write"):
                code = vector[cycle].split(":", 1)[0]
                if "error" in vector:
                    self.assertIn(code, ("UNSUPPORTED", "CANCELLED", "TOPOLOGY_CHANGED"), vector["name"])
                else:
                    self.assertIn(code, ("PROCEED", "REPEAT", "UNSUPPORTED"), vector["name"])

    def test_parsed_result(self):
        result = negotiation.parse(answer(self.current))
        self.assertEqual("ready", result.state)
        self.assertEqual(frozenset({"token-report"}), result.capabilities)
        self.assertEqual(frozenset({"explicit"}), result.modes)
        self.assertEqual(negotiation.Incarnation(7000000000000000001, 16384, 4242, 851843000123456,
                                                 "00112233445566778899aabbccddeeff"),
                         result.incarnation)
        self.assertEqual(("txa_writer", "txa_writer"), (result.session_user, result.current_user))
        self.assertEqual(frozenset({"validate", "arm", "take", "report"}), result.privileges)

    def test_key_is_the_incarnation_and_both_users(self):
        key = negotiation.parse(answer(self.current)).key
        self.assertEqual(key, negotiation.parse(answer(self.current)).key)
        others = [changed(self.current, system_identifier="7000000000000000002"),
                  changed(self.current, database_oid=16385),
                  changed(self.current, backend_pid=4243),
                  changed(self.current, backend_start_us=851843000123457),
                  changed(self.current, random="10112233445566778899aabbccddeeff"),
                  dict(self.current, session_user="txa_other"),
                  dict(self.current, current_user="txa_other")]
        keys = {negotiation.parse(answer(other)).key for other in others}
        self.assertEqual(len(others), len(keys))
        self.assertNotIn(key, keys)

    def test_diagnostics_do_not_reach_the_result(self):
        """A client must not branch on the extension version or the library build."""
        result = negotiation.parse(answer(self.current))
        self.assertFalse([name for name in vars(result) if "version" in name or "diagnostic" in name])

    def test_decoder_without_stack_left_is_a_malformed_answer(self):
        """A deeply nested member can exhaust the decoder's stack on some interpreters."""
        with patch.object(negotiation.json, "loads", side_effect=RecursionError):
            with self.assertRaises(Refusal) as refused:
                negotiation.parse(answer(self.current))
        self.assertEqual("UNSUPPORTED:NEGOTIATION_MALFORMED", refused.exception.outcome)

    def test_the_bound_of_the_document(self):
        """The server withholds a longer document and says how long it was; the client measures too."""
        document = json.loads(self.current["document"])
        document["diagnostics"]["padding"] = ""
        document["diagnostics"]["padding"] = "x" * (negotiation.LIMIT - len(json.dumps(document)))
        longest = json.dumps(document)
        self.assertEqual(negotiation.LIMIT, len(longest))
        rest = answer(self.current)[2:]
        self.assertEqual("ready", negotiation.parse((longest, negotiation.LIMIT, *rest)).state)
        self.assertIsNotNone(negotiation.incarnation_of(longest))
        self.assertIsNone(negotiation.incarnation_of(longest + " "))
        for row, outcome in (((None, negotiation.LIMIT + 1), "NEGOTIATION_LIMIT"),
                             ((longest, negotiation.LIMIT + 1), "NEGOTIATION_LIMIT"),
                             ((longest + " ", negotiation.LIMIT), "NEGOTIATION_LIMIT"),
                             ((None, negotiation.LIMIT), "NEGOTIATION_MALFORMED"),
                             ((None, None), "NEGOTIATION_MALFORMED")):
            with self.subTest(outcome=outcome, octets=row[1]), self.assertRaises(Refusal) as refused:
                negotiation.parse((*row, *rest))
            self.assertEqual("UNSUPPORTED:" + outcome, refused.exception.outcome)

    def test_a_row_of_another_shape(self):
        whole = answer(self.current)
        for row in (None, (), whole[:-1], (*whole, True), 7):
            with self.subTest(columns=row and len(row) if isinstance(row, tuple) else row):
                with self.assertRaises(Refusal) as refused:
                    negotiation.parse(row)
                self.assertEqual("UNSUPPORTED:NEGOTIATION_MALFORMED", refused.exception.outcome)

    def test_an_incarnation_is_read_with_every_state(self):
        """A state that allows null does not allow anything else in its place."""
        incarnation = negotiation.parse(answer(self.current)).incarnation
        for state in negotiation.WITHOUT_INCARNATION:
            document = json.loads(self.current["document"])
            document["contracts"][negotiation.CONTRACT]["state"] = state
            with self.subTest(state=state):
                result = negotiation.parse(answer(dict(self.current, document=json.dumps(document))))
                self.assertEqual((state, incarnation), (result.state, result.incarnation))
                document["incarnation"]["backend_pid"] = 0
                with self.assertRaises(Refusal) as refused:
                    negotiation.parse(answer(dict(self.current, document=json.dumps(document))))
                self.assertEqual("UNSUPPORTED:NEGOTIATION_MALFORMED", refused.exception.outcome)

    def test_both_users_have_a_name(self):
        for user in ("", None, 7):
            for name in ("session_user", "current_user"):
                with self.subTest(user=user, name=name), self.assertRaises(Refusal) as refused:
                    negotiation.parse(answer(dict(self.current, **{name: user})))
                self.assertEqual("UNSUPPORTED:NEGOTIATION_MALFORMED", refused.exception.outcome)

    def test_refusals_that_end_a_kept_result(self):
        for reply in ("UNSUPPORTED:SERVER_VERSION_UNQUALIFIED", "UNSUPPORTED:PROTOCOL_UNPROVED",
                      "UNSUPPORTED:BACKEND_INCARNATION_UNAVAILABLE",
                      # validate() refuses on a release it is not qualified for without a reason.
                      "UNSUPPORTED"):
            self.assertTrue(negotiation.ends_kept_result(reply), reply)
        for reply in ("ARMED", "ARMED:7", "UNSUPPORTED:LATE_LOAD", "UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS",
                      "UNSUPPORTED:WRITER_REQUIRED", "COVERED", "BEHIND", "HISTORY_UNKNOWN",
                      "TOPOLOGY_CHANGED", "", None, 7):
            self.assertFalse(negotiation.ends_kept_result(reply), reply)


class NegotiationStatementTests(unittest.TestCase):
    def test_statement_calls_the_function_once_and_bounds_the_answer(self):
        statement = " ".join(negotiation.NEGOTIATE_SQL.split())
        self.assertEqual(1, statement.count("txanchor.negotiate()"))
        # One evaluation, and the bound applies before the answer is sent.
        self.assertIn("AS MATERIALIZED (SELECT txanchor.negotiate() AS document)", statement)
        self.assertIn("CASE WHEN pg_catalog.octet_length(document) OPERATOR(pg_catalog.<=) "
                      f"{negotiation.LIMIT} THEN document END", statement)
        self.assertEqual(8192, negotiation.LIMIT)
        for column in ("session_user", "current_user",
                       "pg_catalog.has_function_privilege('txanchor.validate(pg_catalog.text)', 'EXECUTE')",
                       "pg_catalog.has_function_privilege('txanchor.arm(pg_catalog.text)', 'EXECUTE')",
                       "pg_catalog.has_function_privilege('txanchor.take_commit_token(pg_catalog.text)', "
                       "'EXECUTE')"):
            self.assertIn(column, statement)

    def test_statement_does_not_depend_on_the_search_path(self):
        """Every function, type and operator of the statement names its schema, so a
        search_path that puts another schema before pg_catalog changes nothing."""
        statement = " ".join(negotiation.NEGOTIATE_SQL.split())
        # A string literal is data.  The names inside the privilege literals are checked below.
        literals = re.findall(r"'([^']*)'", statement)
        bare = re.sub(r"'[^']*'", "''", statement)
        operators = re.findall(r"OPERATOR\(([^)]*)\)", bare)
        self.assertEqual(["pg_catalog.<="], operators)
        # What is left after the qualified operators and the casts holds no operator character.
        rest = re.sub(r"OPERATOR\([^)]*\)", " ", bare).replace("::", " ")
        self.assertEqual([], re.findall(r"[-+*/<>=~!@#%^&|`?]", rest))
        # A name in front of a parenthesis is a function with its schema, or one of two keywords.
        calls = re.findall(r"([A-Za-z_][A-Za-z_0-9.]*)\s*\(", bare)
        self.assertEqual({"MATERIALIZED", "OPERATOR", "txanchor.negotiate", "pg_catalog.octet_length",
                          "pg_catalog.has_function_privilege", "pg_catalog.to_regprocedure"}, set(calls))
        # Every cast names a type of pg_catalog.
        self.assertEqual({"pg_catalog.text"}, set(re.findall(r"::\s*([A-Za-z_0-9.]+)", bare)))
        # The functions that the privilege columns name carry their schema and that of their argument.
        self.assertEqual({"EXECUTE", "txanchor.validate(pg_catalog.text)", "txanchor.arm(pg_catalog.text)",
                          "txanchor.arm(pg_catalog.text, pg_catalog.text)",
                          "txanchor.take_commit_token(pg_catalog.text)"}, set(literals))

    def test_statement_does_not_use_the_experimental_identifiers(self):
        for call in ("capabilities(", "probe_version("):
            self.assertNotIn(call, negotiation.NEGOTIATE_SQL)

    def test_statement_is_one_plain_statement(self):
        """psycopg2 sends it with the simple query protocol, outside a transaction block."""
        self.assertNotIn(";", negotiation.NEGOTIATE_SQL)
        self.assertNotIn("%", negotiation.NEGOTIATE_SQL)
        self.assertEqual("SELECT 1", negotiation.REPEAT_SQL)

    def test_the_client_implements_one_contract_and_one_arming_mode(self):
        self.assertEqual("txa-physical/1", negotiation.CONTRACT)
        self.assertEqual("explicit", negotiation.ARMING_MODE)


if __name__ == "__main__":
    unittest.main()
