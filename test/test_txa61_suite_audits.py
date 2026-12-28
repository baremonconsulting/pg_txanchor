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

    def verdicts(self, case="T36-replace-snapshot", outcome="TOPOLOGY_CHANGED", **changes):
        row = whole.envelope(outcome, 4242, case=case, request="dependency", token=TOKEN, expected=outcome,
                             expected_receipt=None, isolation="read committed", policy_before=[1], policy_after=[1],
                             receipt=None)
        row.update(changes)
        row = {name: value for name, value in row.items() if value is not ...}
        with tempfile.TemporaryDirectory() as path:
            traces = dict(case=case, backend=4242, events=[whole.observed("initial", "COVERED", 4242)])
            for name, record in (("reads", row), ("traces", traces)):
                (Path(path) / f"{name}.jsonl").write_text(json.dumps(record) + "\n")
            _, _, verdicts = direct.audit_reads(Path(path), {case: outcome}, {case: {}})
        return {name: count for name, count in verdicts.items() if count}

    def test_a_refusal_of_the_cycle_has_no_finding(self):
        self.assertEqual({}, self.verdicts())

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
