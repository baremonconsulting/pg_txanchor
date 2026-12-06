import pathlib
import unittest


ROOT = pathlib.Path(__file__).resolve().parents[1]


class Txa2RepositoryContractTests(unittest.TestCase):
    def test_exact_capture_surface_and_evidence_exist(self):
        required = [
            "sql/pg_txanchor--0.2.0.sql",
            "sql/pg_txanchor--0.1.0--0.2.0.sql",
            "sql/pg_txanchor--0.3.0.sql",
            "sql/pg_txanchor--0.2.0--0.3.0.sql",
            "sql/pg_txanchor--0.4.0.sql",
            "sql/pg_txanchor--0.3.0--0.4.0.sql",
            "sql/pg_txanchor--0.4.0--0.5.0.sql",
            "test/sql/pg_txanchor_capture.sql",
            "test/expected/pg_txanchor_capture.out",
            "test/sql/pg_txanchor_dml.sql",
            "test/expected/pg_txanchor_dml.out",
            "lab/verify_exact_capture.sh",
            "lab/verify_wal_boundaries.sh",
            "lab/verify_durability_rejection.sh",
            "lab/capture_matrix.py",
            "lab/capture_dml.py",
            "lab/capture_boundaries.py",
            "lab/capture_durability.py",
            "lab/capture_oracle.py",
            "evidence/TXA-2/result.md",
        ]
        missing = [path for path in required if not (ROOT / path).is_file()]
        self.assertEqual([], missing)

        control = (ROOT / "pg_txanchor.control").read_text()
        self.assertIn("default_version = '0.5.0'", control)

        source = (ROOT / "src/pg_txanchor.c").read_text()
        for symbol in [
            "RegisterXactCallback",
            "RegisterSubXactCallback",
            "ExecutorStart_hook",
            "ExecutorFinish_hook",
            "ProcessUtility_hook",
            "XactLastCommitEnd",
            "ProcLastRecPtr",
            "GetCurrentTransactionStopTimestamp",
            "GetTopFullTransactionIdIfAny",
            "GetWALInsertionTimeLine",
            "GetFlushRecPtr",
            "GetSystemIdentifier",
        ]:
            self.assertIn(symbol, source)

        install_sql = (ROOT / "sql/pg_txanchor--0.2.0.sql").read_text()
        for api in ["txanchor.arm", "txanchor.capture_write", "txanchor.take_commit_token"]:
            self.assertIn(api, install_sql)

        makefile = (ROOT / "Makefile").read_text()
        schedule = (ROOT / "test/serial_schedule").read_text()
        self.assertIn("serial_schedule", makefile)
        self.assertIn("test: pg_txanchor_capture", schedule)
        self.assertIn("test: pg_txanchor_dml", schedule)

        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        self.assertIn("./lab/verify_exact_capture.sh", workflow)
        self.assertIn("5c839a2a08b9b87a349be97371fac6c5a2873b10", workflow)
        self.assertLess(workflow.index("./lab/verify_exact_capture.sh"),
                        workflow.index("make installcheck"))


if __name__ == "__main__":
    unittest.main()
