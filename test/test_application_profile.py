import json
import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))
sys.path.insert(0, str(ROOT / "test"))
import scripted_backend as sb  # noqa: E402


class ApplicationAuditTests(unittest.TestCase):
    def test_partial_target_wal_observation_must_agree_with_genuine_record(self):
        from audit_application_profile import audit_target_record
        from lineage import parse_exact_token
        vectors = json.loads((ROOT / "test/data/token_vectors_v2.json").read_text())
        anchor = parse_exact_token(next(v["token"] for v in vectors["tokens"] if v["parsed"] is not None))
        header = dict(start=anchor.start, end=anchor.end, xid=anchor.xid & 0xFFFFFFFF,
                      manager="Transaction", kind="COMMIT")
        self.assertEqual(audit_target_record(dict(outcome="WAL_UNKNOWN", observed=None), anchor, "missing"),
                         "target_wal_unknown")
        self.assertEqual(audit_target_record(dict(outcome="WAL_UNKNOWN", observed=header), anchor, "partial"),
                         "target_wal_unknown")
        with self.assertRaises(RuntimeError):
            audit_target_record(dict(outcome="WAL_UNKNOWN", observed=dict(header, end=anchor.end + 1)),
                                anchor, "different header")

    def test_requires_complete_nonoverlapping_relevant_write_history(self):
        from audit_application_profile import check_known_writes
        from audit_lineage import MissingEvidence
        row = dict(case="read", key=1, request="anchor", write_requests=["anchor", "later"],
                   write_cutoff_ns=30, started_ns=31, finished_ns=40)
        writes = {
            "anchor": dict(key=1, begun_ns=1, observed_ns=10),
            "later": dict(key=1, begun_ns=11, observed_ns=20),
            "unrelated": dict(key=2, begun_ns=35, observed_ns=45),
        }
        check_known_writes(row, writes)
        with self.assertRaises(RuntimeError):
            check_known_writes(dict(row, write_requests=["anchor"]), writes)
        writes["overlap"] = dict(key=1, begun_ns=35, observed_ns=45)
        with self.assertRaises(MissingEvidence):
            check_known_writes(row, writes)


class ApplicationProfileTests(unittest.TestCase):
    def test_fixed_statement_parameters_and_payload_bounds(self):
        p = sb.application
        self.assertEqual(p._write_parameters("insert", 1, 2), (1, 2))
        self.assertEqual(p._write_parameters("update", 1, 2), (2, 1))
        self.assertEqual(p._write_parameters("delete", 1, None), (1,))
        for args in (("select", 1, 2), ("insert", True, 2), ("delete", 1, 2)):
            with self.assertRaises(sb.Refusal):
                p._write_parameters(*args)
        read = p._RowRead(1, "read committed", lambda name, **details: None)
        self.assertEqual(read.parameters, (1, p.ROWS_LIMIT + 1, p.ROWS_LIMIT, p.PAYLOAD_LIMIT))
        self.assertEqual(read.accept(("7:7:", None, 0, "[]")), ())
        self.assertEqual(read.accept(("7:7:", None, 1, "[[1,2]]")), ((1, 2),))
        for payload, count in (("[[1,2],[1,3]]", 2), ("[]", 1), ("[[2,3]]", 1), ("[[1,2,3]]", 1), ("[[1,\"2\"]]", 1),
                               ("[true]", 1), ("x" * (p.PAYLOAD_LIMIT + 1), 1), (None, 1)):
            with self.subTest(payload=payload), self.assertRaises(sb.Refusal):
                read.accept(("7:7:", None, count, payload))

    def facade(self, backend, issuer="issuer"):
        session, direct = sb.opened(self, backend)
        backend.statements()
        return sb.application._ApplicationSession(direct, session, issuer)

    def dependency(self, issuer="issuer"):
        return sb.application._Dependency(sb.exact_token("dependency"), issuer, sb.LINEAGE[2])

    def test_untrusted_or_busy_read_refuses_before_allowed_operation(self):
        backend = sb.Backend()
        facade = self.facade(backend)
        self.assertEqual(facade.read(sb.exact_token("dependency"), sb.KEY).outcome, "INVALID_TOKEN")
        self.assertEqual(facade.read(self.dependency(object()), sb.KEY).outcome, "INVALID_TOKEN")
        with facade._session._backend.lease(sb.Deadline(5)):
            result = facade.read(self.dependency(), sb.KEY)
        self.assertEqual((result.outcome, result.reason), ("UNSUPPORTED", "LEASE_BUSY"))
        self.assertEqual(backend.statements(), [])

    def test_a_refusal_never_returns_the_held_rows(self):
        backend = sb.Backend(validations=[sb.COVERED, ("HISTORY_UNKNOWN", sb.REPLAYED)])
        result = self.facade(backend).read(self.dependency(), sb.KEY)
        self.assertIn(sb.application._RowRead.statement, backend.statements())
        self.assertEqual((result.outcome, result.rows), ("HISTORY_UNKNOWN", None))

    def test_an_absent_row_is_a_result(self):
        result = self.facade(sb.Backend(rows=())).read(self.dependency(), sb.KEY)
        self.assertEqual((result.outcome, result.rows), ("SATISFIED", ()))

    def test_a_held_value_of_another_shape_is_refused_after_the_decision(self):
        for held in (None, ((1, 2), (1, 3))):
            with self.subTest(held=held), mock.patch.object(sb.application._RowRead, "accept", return_value=held):
                result = self.facade(sb.Backend()).read(self.dependency(), sb.KEY)
                self.assertEqual((result.outcome, result.rows, result.envelope.core),
                                 ("HISTORY_UNKNOWN", None, "SATISFIED"))


if __name__ == "__main__":
    unittest.main()
