"""TXA-61: the audits of the direct suites judge the protected cycle, not only the final outcome.

They run on small synthetic evidence and need no server."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))

import scripted_backend as sb  # noqa: E402  (the loader of the lab modules)
import whole_results as whole  # noqa: E402

direct, matrix, profile, lineage, diagnostics = sb.load(
    "audit_direct_protocol", "audit_candidate_matrix", "audit_application_profile", "audit_lineage",
    "runtime_diagnostics")
TOKEN = sb.exact_token("dependency")


class DirectAuditTests(unittest.TestCase):
    """audit_reads of the direct profile, for one refused case."""

    HOME = whole.home(4242)

    def verdicts(self, case="T36-replace-snapshot", outcome="TOPOLOGY_CHANGED", recorded=None, **changes):
        """The session was replaced once the row had been read.  `recorded` is what the case says about it."""
        row = whole.envelope(outcome, 4242, case=case, request="dependency", token=TOKEN, expected=outcome,
                             expected_receipt=None, isolation="read committed", policy_before=[1], policy_after=[1],
                             receipt=None, reason="CONNECTION")
        row.update(changes)
        row = {name: value for name, value in row.items() if value is not ...}
        with tempfile.TemporaryDirectory() as path:
            events = whole.compared(4242) + whole.released(4242, dict(phase="snapshot", receipts={}))[:3]
            # A read that is bound to no lineage begins with its first look at the node.
            unbound = case in direct.UNBOUND_READS
            traces = dict(case=case, backend=4242, events=events[1:] if unbound else events)
            for name, record in (("reads", row), ("traces", traces)):
                (Path(path) / f"{name}.jsonl").write_text(json.dumps(record) + "\n")
            _, _, verdicts = direct.audit_reads(Path(path), {case: outcome}, {
                case: recorded or dict(outcome=outcome, request="dependency")})
        return {name: count for name, count in verdicts.items() if count}

    def test_a_refusal_of_the_cycle_has_no_finding(self):
        self.assertEqual({}, self.verdicts())

    def test_a_case_that_names_another_answer_than_its_read_got_fails(self):
        with self.assertRaisesRegex(RuntimeError, "T36-replace-snapshot: recorded"):
            self.verdicts(recorded=dict(outcome="SATISFIED", request="dependency"))

    def test_a_refusal_by_the_check_of_the_receipt_alone_is_counted(self):
        # Without this counter the case would pass: its outcome is the required one.
        self.assertEqual({"core_disagreements": 1}, self.verdicts(core="SATISFIED", reason="RECEIPT_MISMATCH"))

    def test_a_token_of_the_client_is_read_with_its_lineage(self):
        self.assertEqual({"core_disagreements": 1}, self.verdicts(binding="none"))

    def test_only_tokens_of_the_other_driver_are_read_without_one(self):
        self.assertEqual({}, self.verdicts("T35-in-flight", binding="none"))
        self.assertEqual({"T18-authority-changed", "T35-inside", "T35-in-flight", "T35-completed-outside",
                          "T35-inherited-on-authority", "T35-lost-on-authority"}, direct.UNBOUND_READS)

    def test_evidence_without_the_decision_of_the_cycle_is_counted(self):
        """Such as evidence of a client that does not tell the two apart, or that lost the decision."""
        self.assertEqual({"core_disagreements": 1}, self.verdicts(core=...))
        self.assertEqual({"core_disagreements": 1}, self.verdicts(core=None, binding=None, incarnation=None))

    def test_a_cycle_that_its_record_does_not_place_on_the_observed_backend_is_counted(self):
        for other in (None, dict(self.HOME, random="cd" * 16), dict(self.HOME, pid=4243)):
            with self.subTest(incarnation=other):
                self.assertEqual({"core_disagreements": 1}, self.verdicts(incarnation=other))


class DirectCaseTests(unittest.TestCase):
    """What the direct profile has besides its protected reads: the cases of its other statements, and the
    tokens of a thousand writes against the WAL of the writer."""

    READS = [dict(case=case, request=f"request-of-{case}", outcome=outcome)
             for case, outcome in (direct.STOCK_READS | direct.PROMOTION_READS | direct.BARRIER_READS).items()]
    TRANSPORT = dict(count=1000, replayed=1000, writer_sessions=4)

    def cases(self):
        """The rows of the cases as a run without a problem writes them."""
        return {row["case"]: dict(row, result="PASS") for row in self.READS if row["case"] != "G1-C5"} | {
            "T28-interleave": dict(different_backend="UNAVAILABLE:NO_TOKEN", nested="interleaved-b"),
            "T28-mismatch": dict(wrong_request="UNAVAILABLE:REQUEST_MISMATCH", after_mismatch="UNAVAILABLE:NO_TOKEN",
                                 outcome="COMMIT_UNKNOWN"),
            "direct-wrong-node-certificate": dict(outcome="AUTHORITY_UNKNOWN"),
            "T25b": dict(sqlstate="42501"), "T19b": dict(barriers=5), "T30-unsafe-timeouts": dict(refused=[0, 0.4]),
            "T30-held-transaction": dict(sqlstate="55000"), "T22a": dict(promoted_after_wait="success"),
            "T20": dict(candidate="UNSUPPORTED", missing_receipt=True, initial_snapshot="9:9:", reused_snapshot="9:9:"),
            "T20b": dict(candidate="UNSUPPORTED", stale_transaction_coverage="COVERED"),
            "T36-numeric-snapshot": dict(baseline="SATISFIED", receipt=False),
        }

    def test_every_case_names_the_answer_that_it_got(self):
        cases = self.cases()
        planned = direct.STOCK_CASES | direct.PROMOTION_CASES | direct.BARRIER_CASES
        # transport() and audit_routes() judge the other three.
        self.assertEqual(planned - {"G1-C5", "T21", "T21a"}, cases.keys())
        direct.check_answers({**cases, "G1-C5": {}, "T21": {}, "T21a": {}}, self.READS)
        for case, row in cases.items():
            for name, value in row.items():
                if name not in ("case", "result"):
                    with self.subTest(case=case, name=name), self.assertRaisesRegex(RuntimeError, case):
                        other = not value if isinstance(value, bool) else "another"
                        direct.check_answers({**cases, case: {**row, name: other}}, self.READS)

    def transported(self, case=TRANSPORT, **changes):
        """A thousand writes, each with its token, its record on the writer and the read that needed it."""
        emitted, wal, read = [], [], []
        for index in range(1000):
            request, xid, at = f"r-{index}", 700 + index, 0xB00000 + 0x100 * index
            token = whole.token(request, xid, (at, at + 0x28))
            emitted.append(dict(request=request, token=token, pid=4242 + index % 4, top=xid,
                                second="UNAVAILABLE:NO_TOKEN"))
            wal.append({**dict(request=request, token=token, top=xid, commit_time_us=whole.COMMIT_TIME_US,
                               system=whole.SYSTEM, database_oid=whole.DATABASE, timeline=1, writer_history=[],
                               ancestry_digest=whole.NO_ANCESTORS, observed_receipt=["op", xid],
                               commit=[whole.lsn(at), whole.lsn(at + 0x28), xid, "Transaction", "COMMIT"]), **changes})
            read.append(dict(case="G1-C5", request=request, token=token, receipt=[request, "op", xid],
                             outcome="SATISFIED", isolation=("read committed", "repeatable read")[index % 2]))
        with tempfile.TemporaryDirectory() as path:
            for name, rows in (("transport", emitted), ("oracle", wal)):
                (Path(path) / f"{name}.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))
            return direct.transport(Path(path), read, case)

    def test_a_token_names_the_history_of_its_writer(self):
        self.assertEqual(1000, self.transported()["cycles"])
        for changes in (dict(writer_history=[[1, 0xA00000]]), dict(ancestry_digest="0" * 32)):
            with self.subTest(**changes), self.assertRaisesRegex(RuntimeError, "independent WAL disagreed"):
                self.transported(**changes)

    def test_the_transport_names_how_many_writes_and_sessions_it_had(self):
        for name in self.TRANSPORT:
            with self.subTest(name=name), self.assertRaisesRegex(RuntimeError, "G1-C5: recorded"):
                self.transported(dict(self.TRANSPORT, **{name: 999}))


class RefusedBeforeTheCycleTests(unittest.TestCase):
    """A result that lost its decision, its steps and its backend looks like the result of a request that
    was refused before its cycle.  So every suite names the cases that are refused so, and their answers."""

    def judged(self, audit, case, answer):
        """Whether the audit of a suite accepts this answer of the case as given before the cycle."""
        outcome, _, reason = answer.partition(":")
        lost = dict(whole.unopened(outcome, reason=reason), actual=outcome, receipt=None, rows=None, trace=[],
                    events=[], backend=4242)
        found = (audit.core_findings(case, lost, {case: lost}) if audit is direct else
                 audit.core_findings(case, lost))
        self.assertLessEqual({code for code, _ in found}, {"no-cycle", "no-decision"})
        return not found

    def test_only_the_named_cases_with_their_answers(self):
        suites = ((direct, {"T24-cross-request": "INVALID_TOKEN:REQUEST_MISMATCH"}, direct.STOCK_READS),
                  (matrix, {**dict.fromkeys(("T17c", "T23", "T23-undesignated", "T34b"),
                                            "AUTHORITY_UNKNOWN:DESIGNATION"),
                            "T17a": "CLUSTER_MISMATCH:BACKEND", "T27": "INVALID_TOKEN:MALFORMED",
                            "T34": "UNSUPPORTED:3F000"}, lineage.CORE_VIEWS | lineage.BRANCH),
                  (profile, {"q03-held-transaction": "UNSUPPORTED:SESSION_BUSY"}, profile.STOCK))
        for audit, named, cases in suites:
            answers = {*named.values(), "TOPOLOGY_CHANGED:CONNECTION", "INVALID_TOKEN:BINDING"}
            self.assertLessEqual(named.keys(), set(cases))
            for case in sorted(cases):
                for answer in sorted(answers):
                    with self.subTest(audit=audit.__name__, case=case, answer=answer):
                        self.assertEqual(self.judged(audit, case, answer), named.get(case) == answer)


class RuntimeStepTests(unittest.TestCase):
    def test_the_diagnostics_know_every_observation_point_of_a_read(self):
        """The runtime suite marks each of them as a step; an unknown one would void its report."""
        phases = set()
        for backend, options in ((sb.Backend(validations=(sb.BEHIND, sb.COVERED, sb.COVERED)), dict(wait_ms=1000)),
                                 (sb.Backend(answers={sb.statements.OBSERVE_SQL: sb.sql_error("57014")}), {}),
                                 (sb.Backend(answers={sb.statements.OBSERVE_SQL: ("no row of validate",)}), {})):
            session, _ = sb.opened(self, backend)
            session.protected_read("dependency", TOKEN, lineage=sb.LINEAGE[2], **options)
            phases |= {event["phase"] for event in session.trace}
        self.assertLessEqual({"issuing_lineage", "wait_started", "before_release", "read_error",
                              "internal_error"}, phases)
        self.assertLessEqual(phases, diagnostics.STEPS)


if __name__ == "__main__":
    unittest.main()
