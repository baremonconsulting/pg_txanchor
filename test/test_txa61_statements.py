"""TXA-61: the statements of the client.  A temporary object of the session comes before pg_catalog
when a name has no schema, so every function, type, operator and relation names its own; and no
statement asks the server for what the negotiation has already answered."""

import ast
import inspect
import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
from scripted_backend import application, client, receipts, statements, token_report  # noqa: E402

# Constructs of the grammar that look like a call.
CONSTRUCTS = {"coalesce", "any", "as", "materialized", "with", "values", "from", "and", "or", "in", "operator",
              "select", "then", "when", "by"}
LITERAL = re.compile(r"'(?:[^']|'')*'")


def unqualified(sql, *, local=()):
    """The names in a statement that depend on search_path, whatever they turn out to be."""
    found = []
    for literal in LITERAL.findall(sql):
        # A function named in a literal is looked up like one in the statement itself.
        if "(" in literal:
            found += unqualified(literal.strip("'"), local=local)
    text = LITERAL.sub("''", sql)
    for schema, name in re.findall(r"(?:([a-z_]\w*)\.)?([a-zA-Z_]\w*)\s*\(", text):
        if not schema and name.lower() not in CONSTRUCTS:
            found.append(name + "(")
    for schema, name in re.findall(r"::(?:([a-z_]\w*)\.)?([a-zA-Z_]\w*)", text):
        if not schema:
            found.append("::" + name)
    for argument in re.findall(r"txanchor\.\w+\(([^()]*)\)", text.replace("%s", "")):
        found += [word for word in re.findall(r"[a-z_][\w.]*", argument) if "." not in word]
    relations = re.findall(r"\b(?:FROM|JOIN|INTO|UPDATE)\s+(?:([a-z_]\w*)\.)?([a-z_]\w*)", text)
    common = set(re.findall(r"\b(\w+) AS MATERIALIZED \(", text)) | set(re.findall(r"\b(\w+) AS \(", text))
    found += [name for schema, name in relations if not schema and name not in common | set(local)]
    # An assignment of UPDATE is not an operator.
    operators = re.sub(r"\bSET \w+ = %s", "", re.sub(r"OPERATOR\(pg_catalog\.[<>=]+\)", "", text))
    found += re.findall(r"(?<!:)[<>=~]+|\s[-+*/|]\s", re.sub(r"::", "", operators))
    return found


def texts():
    """Every statement text of the client, by name."""
    named = {}
    for module in (statements, receipts, application):
        for name, value in vars(module).items():
            if name.endswith("_SQL") or name == "BEGIN_READ":
                for key, text in (value.items() if isinstance(value, dict) else [("", value)]):
                    named[f"{module.__name__}.{name}{key and '.' + key}"] = text
    return named


class StatementTests(unittest.TestCase):
    def test_every_name_has_its_schema(self):
        names = texts()
        self.assertGreater(len(names), 20)
        for name, sql in names.items():
            with self.subTest(statement=name):
                self.assertEqual([], unqualified(sql))

    def test_the_check_finds_what_it_is_for(self):
        for sql, name in (("SELECT now()", "now("), ("SELECT 1::text", "::text"), ("SELECT 1 FROM orders", "orders"),
                          ("SELECT a FROM x.y WHERE a = %s", "="), ("DELETE FROM orders", "orders"),
                          ("SELECT pg_catalog.has_function_privilege('txanchor.arm(text)', 'EXECUTE')", "text"),
                          ("UPDATE x.y SET a = %s WHERE b = %s", "="), ("SELECT a <= b FROM x.y", "<="),
                          ("SELECT a FROM x.y WHERE b OPERATOR(pg_catalog.=) ANY (%s) AND c < 1", "<")):
            with self.subTest(sql=sql):
                self.assertIn(name, unqualified(sql))
        self.assertEqual([], unqualified("UPDATE x.y SET a = %s WHERE b OPERATOR(pg_catalog.=) %s RETURNING b"))

    def test_a_deciding_statement_returns_the_document_first(self):
        deciding = [statements.IDENTITY_SQL, statements.OBSERVE_SQL, receipts.ReceiptRead.statement,
                    application._RowRead.statement, receipts.READER_ROLE_SQL, application.READER_ROLE_SQL,
                    application.WRITER_ROLE_SQL]
        for sql in deciding:
            with self.subTest(sql=sql.split()[:4]):
                # The outermost SELECT is the last one that is not inside parentheses.
                outermost = " ".join(re.split(r"\)\s+(?=SELECT)", " ".join(sql.split()))[-1].split())
                self.assertTrue(outermost.startswith("SELECT txanchor.negotiate(), "), outermost[:80])
                self.assertEqual(1, sql.count("txanchor.negotiate()"))

    def test_a_role_statement_names_the_users_that_ask(self):
        for sql in (receipts.READER_ROLE_SQL, application.READER_ROLE_SQL, application.WRITER_ROLE_SQL):
            self.assertIn("session_user::pg_catalog.text, current_user::pg_catalog.text, ", sql)

    def test_a_question_about_a_table_asks_for_its_schema_first(self):
        """The server raises an error for a table in a schema that the role may not use."""
        for sql in (receipts.READER_ROLE_SQL, application.READER_ROLE_SQL, application.WRITER_ROLE_SQL):
            bare = re.sub(r"CASE WHEN pg_catalog\.has_schema_privilege\('\w+', 'USAGE'\) THEN .*? ELSE false END",
                          "", sql)
            self.assertNotRegex(bare, r"has_(?:table|column|any_column)_privilege\('")

    def test_no_statement_leaves_a_type_to_the_driver(self):
        """psycopg2 writes ::timestamptz without a schema after a datetime, and ARRAY[] for a list."""
        source = inspect.getsource(client.DirectClient._cancel_backend)
        self.assertIn("started.isoformat()", source)
        self.assertIn("%s::pg_catalog.timestamptz", statements.CANCEL_SQL)

    def test_the_negotiation_is_sent_without_parameters(self):
        for sql in (statements.NEGOTIATE_SQL, statements.REPEAT_SQL, statements.SESSION_SQL):
            self.assertNotIn("%", sql)

    def test_the_older_ways_to_ask_for_a_version_are_gone(self):
        for path in ("direct_client", "direct_transport", "backend_lease", "protected_cycle", "contract_sql",
                     "receipt_workload", "registered_read", "application_profile", "negotiation"):
            tree = ast.parse((ROOT / "lab" / f"{path}.py").read_text())
            constants = [node.value for node in ast.walk(tree)
                         if isinstance(node, ast.Constant) and isinstance(node.value, str)]
            for call in ("txanchor.capabilities", "txanchor.probe_version", "set_config('pg_txanchor"):
                with self.subTest(module=path, call=call):
                    self.assertEqual([], [text for text in constants if call in text])

    def test_the_arm_statements_agree_with_the_report_rules(self):
        self.assertEqual(token_report.ARM_SQL, statements.REPORT_ARM_SQL)

    def test_the_longest_wait_ends_before_the_statement_timeout(self):
        self.assertLess(statements.MAX_WAIT_MS, statements.STATEMENT_TIMEOUT_S * 1000)

    def test_only_one_module_of_the_client_holds_statement_texts(self):
        """The transport, the lease and the client name statements; they do not write any."""
        for path in ("direct_client", "direct_transport", "backend_lease", "protected_cycle"):
            source = (ROOT / "lab" / f"{path}.py").read_text()
            with self.subTest(module=path):
                self.assertIsNone(re.search(
                    r"\"[^\"]*\b(?:SELECT|BEGIN|WAIT FOR|INSERT|UPDATE|DELETE)\b [^\"]*\"", source))


if __name__ == "__main__":
    unittest.main()
