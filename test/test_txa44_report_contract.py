import pathlib
import re
import unittest


ROOT = pathlib.Path(__file__).resolve().parents[1]


class Txa44ReportContractTests(unittest.TestCase):
    """The packaging of report-mode delivery (extension version 0.6.0)."""

    def test_update_script_adds_arm_with_delivery(self):
        script = (ROOT / "sql/pg_txanchor--0.5.0--0.6.0.sql").read_text(encoding="utf-8")
        self.assertIn('ALTER EXTENSION pg_txanchor UPDATE TO \'0.6.0\'', script)
        self.assertIn("CREATE FUNCTION txanchor.arm(request_id pg_catalog.text, "
                      "delivery pg_catalog.text)", script)
        self.assertIn("'MODULE_PATHNAME', 'pg_txanchor_arm_report'", script)
        self.assertIn("CREATE OR REPLACE FUNCTION txanchor.capabilities()", script)
        self.assertIn("'MODULE_PATHNAME', 'pg_txanchor_capabilities_0_6'", script)
        self.assertIn("REVOKE ALL ON FUNCTION txanchor.arm(pg_catalog.text, pg_catalog.text) "
                      "FROM PUBLIC;", script)
        self.assertIn("COMMENT ON FUNCTION txanchor.arm(pg_catalog.text, pg_catalog.text) IS",
                      script)
        # The update grants nothing: an administrator grants the new function.
        self.assertNotIn("GRANT", script)

    def test_package_and_schedule(self):
        control = (ROOT / "pg_txanchor.control").read_text(encoding="utf-8")
        self.assertIn("default_version = '0.6.0'", control)
        makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
        self.assertIn("sql/pg_txanchor--0.5.0--0.6.0.sql", makefile)
        schedule = (ROOT / "test/serial_schedule").read_text(encoding="utf-8")
        self.assertIn("test: pg_txanchor_report", schedule)
        for path in ["test/sql/pg_txanchor_report.sql", "test/expected/pg_txanchor_report.out"]:
            self.assertTrue((ROOT / path).is_file(), path)

    def test_capability_symbols_keep_their_versions(self):
        source = (ROOT / "src/txa_validation.c").read_text(encoding="utf-8")
        old = re.search(r"pg_txanchor_capabilities\(PG_FUNCTION_ARGS\)\s*\{(.*?)\}", source, re.S)
        new = re.search(r"pg_txanchor_capabilities_0_6\(PG_FUNCTION_ARGS\)\s*\{(.*?)\}", source,
                        re.S)
        self.assertIsNotNone(old)
        self.assertIsNotNone(new)
        self.assertIn('"pg_txanchor/0.5.0 txa-v2-exact direct-physical"', old.group(1))
        self.assertIn('"pg_txanchor/0.6.0 txa-v2-exact direct-physical token-report"',
                      new.group(1))


if __name__ == "__main__":
    unittest.main()
