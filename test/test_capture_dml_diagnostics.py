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
PAGE_SIZE = 8192
SEGMENT_SIZE = 16 * 1024 * 1024


@unittest.skipUnless(importlib.util.find_spec("psycopg2"), "psycopg2 is not installed")
class CaptureDmlDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        path = str(ROOT / "lab")
        sys.path.insert(0, path)
        self.addCleanup(sys.path.remove, path)
        import capture_dml

        self.module = capture_dml

    def test_insert_pointer_uses_record_end_at_the_correct_header(self):
        for insert, end in (
            ("0/3C9E018", "0/3C9E000"),
            ("0/1000028", "0/1000000"),
            ("0/3C9E020", "0/3C9E020"),
            ("0/3C9E028", "0/3C9E028"),
            ("0/1000018", "0/1000018"),
            ("0/1000030", "0/1000030"),
            ("1/2000", "1/2000"),
        ):
            with self.subTest(insert=insert):
                self.assertEqual(self.module.insert_record_end(insert, PAGE_SIZE, SEGMENT_SIZE), end)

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
        writer, observer = object(), object()
        lab = Mock(page_size=PAGE_SIZE, segment_size=SEGMENT_SIZE)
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
        lab.verify.assert_called_once_with(observer, [attempt], "0/10", "0/30", insert_bounds={
            "insert_start": "0/10", "insert_target": "0/30", "flush_target": "0/30",
        })

    def test_capture_waits_for_the_record_end_at_a_segment_boundary(self):
        writer, observer = object(), object()
        lab = Mock(page_size=PAGE_SIZE, segment_size=SEGMENT_SIZE)
        attempt = SimpleNamespace(flush="0/FFFFF8", want=self.module.EXACT)
        lab.attempt.return_value = attempt
        observations = ["0/FFE018", "0/1000028", "0/FFFFF8", "success", "0/1000000"]
        with (patch.object(self.module, "value", side_effect=observations) as value,
              patch.object(self.module, "xid", return_value=42),
              patch.object(self.module, "query")):
            actual, start, end = self.module.capture(lab, writer, observer, "case", "fixture", Mock())
        self.assertIs(actual, attempt)
        self.assertEqual(attempt.flush, "0/FFFFF8")
        self.assertEqual((start, end), ("0/FFE000", "0/1000000"))
        self.assertEqual(value.call_args_list[3], call(observer, WAIT_SQL, "0/1000000"))
        lab.verify.assert_called_once_with(observer, [attempt], start, end, insert_bounds={
            "insert_start": "0/FFE018", "insert_target": "0/1000028", "flush_target": end,
        })

    def test_no_new_wal_at_a_header_has_an_empty_record_interval(self):
        from capture_oracle import Lab

        for insert, end in (("0/3C9E018", "0/3C9E000"), ("0/1000028", "0/1000000")):
            with self.subTest(insert=insert):
                writer, observer = object(), object()
                lab = Mock(page_size=PAGE_SIZE, segment_size=SEGMENT_SIZE)
                attempt = SimpleNamespace(case="B4-T03", request="zero", flush=end, top=None,
                                          want=self.module.NO_WRITE, receipt=False, record=None,
                                          token=self.module.NO_WRITE, second=self.module.NO_TOKEN)
                lab.attempt.return_value = attempt
                lab.verify.side_effect = lambda *args, **kwargs: Lab.verify(lab, *args, **kwargs)
                with (patch.object(self.module, "value", side_effect=[insert, insert, end]),
                      patch.object(self.module, "xid", return_value=None),
                      patch.object(self.module, "query"),
                      patch("capture_oracle.query", return_value=[])):
                    _, start, flush = self.module.capture(lab, writer, observer, "B4-T03", "zero",
                                                          Mock(), self.module.NO_WRITE)
                self.assertEqual((start, flush), (end, end))
                lab.records.assert_not_called()
                evidence = lab.evidence.save.call_args.args[1]
                self.assertEqual(evidence["transaction_records"], [])
                self.assertEqual(evidence["insert_bounds"], {
                    "insert_start": insert, "insert_target": insert, "flush_target": end,
                })

    def test_failed_capture_retains_actual_refusal_and_complete_wal_interval(self):
        observer, lab = object(), Mock()
        attempt = SimpleNamespace(case="B4-TOAST", request="fixture-toast",
                                  want=self.module.EXACT, token=self.module.UNSUPPORTED, top=42,
                                  flush="0/30")
        wal = ("0/10", "0/20", "0", "XLOG", "FPI_FOR_HINT", 2328, 2200,
               "blkref #0: rel 1663/5/2610 fork main blk 4 (FPW)")
        bounds = dict(insert_start="0/10", insert_target="0/30", flush_target="0/30")
        with patch.object(self.module, "query", side_effect=[[wal], [("pg_catalog", "pg_index", "2610")]]):
            self.module.retain_failed_capture(lab, observer, attempt, "0/10", bounds, "0/30")
        summary, interval, relations = lab.evidence.save.call_args_list
        self.assertEqual(summary.args[0], "capture-failure")
        self.assertEqual(summary.args[1]["expected"], "EXACT")
        self.assertEqual(summary.args[1]["observed"], "UNAVAILABLE:UNSUPPORTED_EFFECT")
        self.assertEqual(interval.args[0], "capture-failure-wal")
        self.assertEqual(interval.args[1]["records"][0]["record_type"], "FPI_FOR_HINT")
        self.assertEqual(interval.args[1]["records"][0]["end_lsn"], "0/20")
        self.assertEqual(relations.args[0], "capture-failure-relations")
        self.assertEqual(relations.args[1]["relations"][0]["relation"], "pg_index")

    def test_empty_failed_capture_does_not_decode_an_unwritten_page(self):
        observer, lab = object(), Mock()
        attempt = SimpleNamespace(case="B4-T03", request="zero", want=self.module.NO_WRITE,
                                  token=self.module.NO_WRITE, top=None, flush="0/2000")
        bounds = dict(insert_start="0/2018", insert_target="0/2018", flush_target="0/2000")
        with patch.object(self.module, "query", return_value=[]) as query:
            self.module.retain_failed_capture(lab, observer, attempt, "0/2000", bounds, "0/2000")
        self.assertEqual(query.call_count, 1)
        self.assertNotIn("pg_get_wal_records_info", query.call_args.args[1])
        summary, interval, _ = lab.evidence.save.call_args_list
        self.assertEqual(summary.args[1]["insert_bounds"], bounds)
        self.assertEqual(interval.args[1]["records"], [])

    def test_incomplete_flush_preserves_typed_refusal_and_stops_before_wal_validation(self):
        writer, observer = object(), object()
        lab = Mock(page_size=PAGE_SIZE, segment_size=SEGMENT_SIZE)
        attempt = SimpleNamespace(case="B4-TOAST", request="fixture-toast",
                                  want=self.module.EXACT, token=self.module.UNSUPPORTED, flush="0/20")
        lab.attempt.return_value = attempt
        with (patch.object(self.module, "value", side_effect=["0/10", "0/2018", "0/20", "timeout"]) as value,
              patch.object(self.module, "xid", return_value=42),
              patch.object(self.module, "query") as query):
            with self.assertRaisesRegex(RuntimeError, "^BLOCKED:"):
                self.module.capture(lab, writer, observer, "case", "fixture", Mock())
        lab.verify.assert_not_called()
        query.assert_called_once_with(writer, "COMMIT")
        summary, = lab.evidence.save.call_args_list
        self.assertEqual(summary.args[0], "capture-failure")
        self.assertEqual(summary.args[1]["observed"], "UNAVAILABLE:UNSUPPORTED_EFFECT")
        self.assertEqual(value.call_args_list[-1], call(observer, WAIT_SQL, "0/2000"))
        self.assertEqual(summary.args[1]["flush_target"], "0/2000")
        self.assertEqual(summary.args[1]["insert_bounds"]["insert_target"], "0/2018")
        self.assertIsNone(summary.args[1]["scan_end"])

    def test_typed_failure_summary_survives_unavailable_wal_decoder(self):
        observer, lab = object(), Mock()
        attempt = SimpleNamespace(case="B4-TOAST", request="fixture-toast",
                                  want=self.module.EXACT, token=self.module.UNSUPPORTED,
                                  top=42, flush="0/30")
        bounds = dict(insert_start="0/10", insert_target="0/30", flush_target="0/30")
        with patch.object(self.module, "query", side_effect=OSError("decoder unavailable")):
            with self.assertRaises(OSError):
                self.module.retain_failed_capture(lab, observer, attempt, "0/10", bounds, "0/30")
        summary, = lab.evidence.save.call_args_list
        self.assertEqual(summary.args[0], "capture-failure")
        self.assertEqual(summary.args[1]["observed"], "UNAVAILABLE:UNSUPPORTED_EFFECT")

    def test_failed_diagnostic_retention_does_not_replace_original_failure(self):
        writer, observer = object(), object()
        lab = Mock(page_size=PAGE_SIZE, segment_size=SEGMENT_SIZE)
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
