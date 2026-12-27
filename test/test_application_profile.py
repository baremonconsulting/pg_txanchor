import importlib.util
import json
import sys
import unittest
from pathlib import Path
from threading import Lock
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))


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


@unittest.skipUnless(importlib.util.find_spec("psycopg2"), "psycopg2 is not installed")
class ApplicationProfileTests(unittest.TestCase):
    def setUp(self):
        import application_profile
        from lineage import parse_exact_token
        self.profile = application_profile
        vectors = json.loads((ROOT / "test/data/token_vectors_v2.json").read_text())
        self.token = next(v["token"] for v in vectors["tokens"] if v["parsed"] is not None)
        self.anchor = parse_exact_token(self.token)

    def test_fixed_statement_parameters_and_payload_bounds(self):
        from direct_authority import Refusal
        p = self.profile
        self.assertEqual(p._write_parameters("insert", 1, 2), (1, 2))
        self.assertEqual(p._write_parameters("update", 1, 2), (2, 1))
        self.assertEqual(p._write_parameters("delete", 1, None), (1,))
        for args in (("select", 1, 2), ("insert", True, 2), ("delete", 1, 2)):
            with self.assertRaises(Refusal):
                p._write_parameters(*args)
        self.assertEqual(p._decode_rows("[]", 0, 1), ())
        self.assertEqual(p._decode_rows("[[1,2]]", 1, 1), ((1, 2),))
        for payload, count in (("[[1,2],[1,3]]", 2), ("[]", 1), ("[[2,3]]", 1),
                               ("[true]", 1), ("x" * (p.PAYLOAD_LIMIT + 1), 1)):
            with self.assertRaises(Refusal):
                p._decode_rows(payload, count, 1)

    def test_untrusted_or_busy_read_refuses_before_allowed_operation(self):
        p = self.profile
        session = Mock()
        issuer = object()
        facade = p._ApplicationSession(session, issuer, False)
        self.assertEqual(facade.read(self.token, 1).outcome, "INVALID_TOKEN")
        dependency = p._Dependency(self.token, object(), "ab" * 16)
        self.assertEqual(facade.read(dependency, 1).outcome, "INVALID_TOKEN")
        facade._lease.acquire()
        try:
            self.assertEqual(facade.read(p._Dependency(self.token, issuer, "ab" * 16), 1).outcome, "UNSUPPORTED")
        finally:
            facade._lease.release()
        self.assertEqual(session.mock_calls, [])

    def test_refused_cycle_never_returns_held_payload(self):
        from direct_client import _ReadCycle
        from lineage import COVERED
        p = self.profile
        session = Mock()
        issuer = object()
        facade = p._ApplicationSession(session, issuer, False)
        facade._negotiate = Mock()
        session._read_cycle.return_value = _ReadCycle("TOPOLOGY_CHANGED")
        result = facade.read(p._Dependency(self.token, issuer, "ab" * 16), 1)
        self.assertEqual(result.outcome, "TOPOLOGY_CHANGED")
        self.assertIsNone(result.rows)
        self.assertTrue(session._read_cycle.call_args.kwargs["confirm_divergence"])
        for held in (None, ((1, 2), (1, 3))):
            session._read_cycle.return_value = _ReadCycle(COVERED, held)
            result = facade.read(p._Dependency(self.token, issuer, "ab" * 16), 1)
            self.assertEqual(result.outcome, "HISTORY_UNKNOWN")
            self.assertIsNone(result.rows)
        session._read_cycle.return_value = _ReadCycle(COVERED, ())
        result = facade.read(p._Dependency(self.token, issuer, "ab" * 16), 1)
        self.assertEqual(result.outcome, "SATISFIED")
        self.assertEqual(result.rows, ())

    def test_receipt_path_retains_the_exact_receipt_guard(self):
        from direct_client import DirectSession, _ReadCycle
        from lineage import COVERED
        session = object.__new__(DirectSession)
        session._writer = False
        session._lease = Lock()
        session._read_cycle = Mock(return_value=_ReadCycle(COVERED, (self.anchor.request, "receipt", self.anchor.xid + 1)))
        result = session.protected_read(self.anchor.request, self.token)
        self.assertEqual(result.outcome, "HISTORY_UNKNOWN")
        self.assertIsNone(result.receipt)


if __name__ == "__main__":
    unittest.main()
