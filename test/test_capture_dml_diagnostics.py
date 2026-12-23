import contextlib
import importlib.util
import io
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call, patch


ROOT = Path(__file__).resolve().parents[1]
WAIT_SQL = "WAIT FOR LSN %s WITH (MODE 'primary_flush', TIMEOUT '45000ms', NO_THROW)"


@unittest.skipUnless(importlib.util.find_spec("psycopg2"), "psycopg2 is not installed")
class CaptureDmlDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        path = str(ROOT / "lab")
        sys.path.insert(0, path)
        self.addCleanup(sys.path.remove, path)
        import capture_dml

        self.module = capture_dml

    def test_already_flushed_wal_needs_no_wait_or_checkpoint(self):
        observer = object()
        with patch.object(self.module, "value", return_value="0/40") as value:
            self.assertEqual(self.module.flushed_through(observer, "0/30"), "0/40")
        value.assert_called_once_with(observer, self.module.FLUSH_SQL)

    def test_wait_for_fixed_boundary_and_resample_primary_flush(self):
        observer = object()
        with patch.object(self.module, "value", side_effect=["0/20", "success", "0/30"]) as value:
            self.assertEqual(self.module.flushed_through(observer, "0/30"), "0/30")
        self.assertEqual(value.call_args_list, [
            call(observer, self.module.FLUSH_SQL),
            call(observer, WAIT_SQL, "0/30"),
            call(observer, self.module.FLUSH_SQL),
        ])

    def test_incomplete_flush_evidence_is_blocked(self):
        observer = object()
        for observations in (["0/20", "timeout"], ["0/20", "success", "0/28"]):
            with self.subTest(observations=observations):
                with patch.object(self.module, "value", side_effect=observations):
                    with self.assertRaisesRegex(RuntimeError, "^BLOCKED:"):
                        self.module.flushed_through(observer, "0/30")

    def test_capture_preserves_pre_take_flush_for_the_independent_commit_check(self):
        writer, observer, lab = object(), object(), Mock()
        attempt = SimpleNamespace(flush="0/20", want=self.module.EXACT)
        lab.attempt.return_value = attempt
        with (patch.object(self.module, "value", side_effect=["0/10", "0/30", "0/20", "success", "0/30"]),
              patch.object(self.module, "xid", return_value=42),
              patch.object(self.module, "query") as query):
            actual, start, end = self.module.capture(lab, writer, observer, "case", "fixture", Mock())
        self.assertIs(actual, attempt)
        self.assertEqual(attempt.flush, "0/20")
        self.assertEqual((start, end), ("0/10", "0/30"))
        query.assert_called_once_with(writer, "COMMIT")
        lab.verify.assert_called_once_with(observer, [attempt], "0/10", "0/30")

    def test_failed_capture_retains_actual_refusal_and_complete_wal_interval(self):
        observer, lab = object(), Mock()
        attempt = SimpleNamespace(case="B4-TOAST", request="fixture-toast",
                                  want=self.module.EXACT, token=self.module.UNSUPPORTED, top=42,
                                  flush="0/30")
        wal = ("0/10", "0/20", "0", "XLOG", "FPI_FOR_HINT", 2328, 2200,
               "blkref #0: rel 1663/5/2610 fork main blk 4 (FPW)")
        with patch.object(self.module, "query", side_effect=[[wal], [("pg_catalog", "pg_index", "2610")]]):
            self.module.retain_failed_capture(lab, observer, attempt, "0/10", "0/30", "0/30")
        summary, interval, relations = lab.evidence.save.call_args_list
        self.assertEqual(summary.args[0], "capture-failure")
        self.assertEqual(summary.args[1]["expected"], "EXACT")
        self.assertEqual(summary.args[1]["observed"], "UNAVAILABLE:UNSUPPORTED_EFFECT")
        self.assertEqual(interval.args[0], "capture-failure-wal")
        self.assertEqual(interval.args[1]["records"][0]["record_type"], "FPI_FOR_HINT")
        self.assertEqual(interval.args[1]["records"][0]["end_lsn"], "0/20")
        self.assertEqual(relations.args[0], "capture-failure-relations")
        self.assertEqual(relations.args[1]["relations"][0]["relation"], "pg_index")

    def test_incomplete_flush_preserves_typed_refusal_and_stops_before_wal_validation(self):
        writer, observer, lab = object(), object(), Mock()
        attempt = SimpleNamespace(case="B4-TOAST", request="fixture-toast",
                                  want=self.module.EXACT, token=self.module.UNSUPPORTED, flush="0/20")
        lab.attempt.return_value = attempt
        with (patch.object(self.module, "value", side_effect=["0/10", "0/30", "0/20", "timeout"]),
              patch.object(self.module, "xid", return_value=42),
              patch.object(self.module, "query") as query):
            with self.assertRaisesRegex(RuntimeError, "^BLOCKED:"):
                self.module.capture(lab, writer, observer, "case", "fixture", Mock())
        lab.verify.assert_not_called()
        query.assert_called_once_with(writer, "COMMIT")
        summary, = lab.evidence.save.call_args_list
        self.assertEqual(summary.args[0], "capture-failure")
        self.assertEqual(summary.args[1]["observed"], "UNAVAILABLE:UNSUPPORTED_EFFECT")
        self.assertEqual(summary.args[1]["flush_target"], "0/30")
        self.assertIsNone(summary.args[1]["scan_end"])

    def test_typed_failure_summary_survives_unavailable_wal_decoder(self):
        observer, lab = object(), Mock()
        attempt = SimpleNamespace(case="B4-TOAST", request="fixture-toast",
                                  want=self.module.EXACT, token=self.module.UNSUPPORTED,
                                  top=42, flush="0/30")
        with patch.object(self.module, "query", side_effect=OSError("decoder unavailable")):
            with self.assertRaises(OSError):
                self.module.retain_failed_capture(lab, observer, attempt, "0/10", "0/30", "0/30")
        summary, = lab.evidence.save.call_args_list
        self.assertEqual(summary.args[0], "capture-failure")
        self.assertEqual(summary.args[1]["observed"], "UNAVAILABLE:UNSUPPORTED_EFFECT")

    def test_failed_diagnostic_retention_does_not_replace_original_failure(self):
        writer, observer, lab = object(), object(), Mock()
        lab.attempt.return_value = SimpleNamespace(flush="0/20", want=self.module.EXACT)
        failure = RuntimeError("original verification error")
        lab.verify.side_effect = failure
        with (patch.object(self.module, "value", side_effect=["0/10", "0/30"]),
              patch.object(self.module, "xid", return_value=42),
              patch.object(self.module, "query"),
              patch.object(self.module, "flushed_through", return_value="0/30"),
              patch.object(self.module, "retain_failed_capture", side_effect=OSError("private detail")),
              contextlib.redirect_stderr(io.StringIO())):
            with self.assertRaises(RuntimeError) as error:
                self.module.capture(lab, writer, observer, "case", "fixture", Mock())
        self.assertIs(error.exception, failure)


if __name__ == "__main__":
    unittest.main()
