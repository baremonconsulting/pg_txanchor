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
        for args in (("select", 1, 2), (["insert"], 1, 2), (None, 1, 2), ("insert", True, 2), ("delete", 1, 2),
                     ("insert", 1, None), ("insert", 1, "2"), ("update", 1, True), ("update", 1, 2 ** 31),
                     ("insert", -2 ** 31 - 1, 2), ("delete", "1", None)):
            with self.subTest(args=args), self.assertRaises(sb.Refusal) as refused:
                p._write_parameters(*args)
            self.assertEqual(("UNSUPPORTED", "PARAMETER"), (refused.exception.outcome, refused.exception.reason))
        self.assertEqual(p._write_parameters("insert", -2 ** 31, 2 ** 31 - 1), (-2 ** 31, 2 ** 31 - 1))
        read = p._RowRead(1, "read committed", lambda name, **details: None)
        self.assertEqual(read.parameters, (1, p.ROWS_LIMIT + 1, p.ROWS_LIMIT, p.PAYLOAD_LIMIT))
        self.assertEqual(read.accept(("7:7:", None, 0, "[]")), ())
        self.assertEqual(read.accept(("7:7:", None, 1, "[[1,2]]")), ((1, 2),))
        self.assertEqual(read.accept(("7:7:", None, 1, "[[1,2]]".ljust(p.PAYLOAD_LIMIT))), ((1, 2),))
        for payload, count in (("[[1,2],[1,3]]", 2), ("[]", 1), ("[[2,3]]", 1), ("[[1,2,3]]", 1), ("[[1,\"2\"]]", 1),
                               ("[[true,2]]", 1), ("[[1.0,2]]", 1), ("[[1,true]]", 1), ("[[1,2147483648]]", 1),
                               ("[true]", 1), ("x" * (p.PAYLOAD_LIMIT + 1), 1), (None, 1)):
            with self.subTest(payload=payload), self.assertRaises(sb.Refusal):
                read.accept(("7:7:", None, count, payload))

    def facade(self, backend, issuer="issuer"):
        session, direct = sb.opened(self, backend)
        backend.statements()
        return sb.application._ApplicationSession(session, issuer)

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

    def test_a_key_outside_the_table_is_refused_before_the_backend_is_asked(self):
        backend = sb.Backend()
        facade = self.facade(backend)
        for key in ("1", None, True, 1.0, 2 ** 31, -2 ** 31 - 1):
            with self.subTest(key=key):
                result = facade.read(self.dependency(), key)
                self.assertEqual((result.outcome, result.reason), ("UNSUPPORTED", "PARAMETER"))
        self.assertEqual(backend.statements(), [])

    def test_read_options_are_refused_with_their_own_reason(self):
        """They are looked at before the dependency, so a wrong one never decides about a token."""
        backend = sb.Backend()
        facade = self.facade(backend)
        for options, reason in ((dict(isolation="serializable"), "ISOLATION"), (dict(isolation=None), "ISOLATION"),
                                (dict(isolation=["read committed"]), "ISOLATION"),
                                (dict(wait_ms=0), "WAIT_LIMIT"), (dict(wait_ms=True), "WAIT_LIMIT")):
            for dependency in (self.dependency(), None):
                with self.subTest(options=options, dependency=dependency is not None):
                    result = facade.read(dependency, sb.KEY, **options)
                    self.assertEqual((result.outcome, result.reason), ("UNSUPPORTED", reason))
        self.assertEqual(backend.statements(), [])

    def test_the_writer_and_the_reader_may_be_two_clients(self):
        """Each operation runs on its own client, and a dependency of the pair is good for both."""
        reader, writer = sb.Backend(), sb.Backend(writer=True)
        for backend in (reader, writer):
            self.addCleanup(backend.dispose)
        clients = sb.Client(writer), sb.Client(reader)
        application = sb.application.ApplicationClient(*clients)
        written = application.capture_once("request", "insert", sb.KEY, 7, deadline=sb.Deadline(5))
        self.assertEqual(("EXACT", 1, 0), (written.outcome, *(len(client.connects) for client in clients)))
        read = application.read_once("reader", written.dependency, sb.KEY, deadline=sb.Deadline(5))
        self.assertEqual((read.outcome, read.rows), ("SATISFIED", ((sb.KEY, 7),)))
        self.assertEqual([1, 1], [len(client.connects) for client in clients])

    def test_a_decided_read_names_the_authority_and_the_validity_observation(self):
        for validations, named in (((sb.COVERED,), True),
                                   ((sb.COVERED, ("HISTORY_UNKNOWN", sb.REPLAYED)), False)):
            with self.subTest(named=named):
                result = self.facade(sb.Backend(validations=list(validations))).read(self.dependency(), sb.KEY)
                self.assertEqual((named, named), (result.revision is not None, result.validity is not None))
                self.assertEqual((result.envelope.authority, named),
                                 (result.revision, result.envelope.validity is not None))
                if named:
                    self.assertEqual(result.envelope.validity.incarnation, result.validity.incarnation)

    def test_the_observation_points_carry_what_the_server_returned(self):
        """The audit of the profile compares them with the server's own records."""
        for writer, name, expected in (
                (True, "application_write", dict(operation="insert", row=(sb.KEY, 7, "(0,1)"))),
                (False, "application_snapshot", dict(isolation="read committed", snapshot="760:760:", stamp=sb.STARTED,
                                                     key=sb.KEY, rows=((sb.KEY, 7),)))):
            with self.subTest(name):
                facade, seen = self.facade(sb.Backend(writer=writer)), {}
                facade._session.handler = lambda session, name, details, seen=seen: seen.setdefault(name, details)
                if writer:
                    facade.capture("request", "insert", sb.KEY, 7)
                else:
                    facade.read(self.dependency(), sb.KEY)
                self.assertEqual(expected, seen[name])

    def test_a_write_answers_with_exactly_the_row_that_it_changes(self):
        """Anything else, or no row at all, is a failed write; the transaction ends without a COMMIT."""
        changed = (sb.KEY, 7, "(0,1)")
        for operation, value, answer, outcome in (
                ("insert", 7, changed, "EXACT"), ("update", 7, changed, "EXACT"), ("delete", None, changed, "EXACT"),
                ("insert", 8, changed, "WRITE_FAILED"), ("update", 8, changed, "WRITE_FAILED"),
                *((name, value, (sb.KEY + 1, 7, "(0,1)"), "WRITE_FAILED")
                  for name, value in (("insert", 7), ("update", 7), ("delete", None))),
                *((name, value, [], "WRITE_FAILED") for name, value in (("update", 7), ("delete", None)))):
            with self.subTest(operation=operation, value=value, answer=answer):
                backend = sb.Backend(writer=True, answers={sb.application.WRITE_SQL[operation]: answer})
                result = self.facade(backend).capture("request", operation, sb.KEY, value)
                self.assertEqual((outcome, None if outcome == "EXACT" else "UNEXPECTED_ANSWER"),
                                 (result.outcome, result.reason))
                self.assertEqual(outcome == "EXACT", "COMMIT" in backend.statements())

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
