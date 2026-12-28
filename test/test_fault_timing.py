"""Checks that independent fault-audit counters cannot hide mismatches."""

import copy
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))

import scripted_backend as sb  # noqa: E402  (the loader of the lab modules)
import whole_results as whole  # noqa: E402

# The audit shares constants with the laboratory driver, which needs psycopg2 or its stand-in.
audit, schedule, lineage_audit = sb.load("audit_fault_timing", "fault_schedule", "audit_lineage")
plan, MissingEvidence = schedule.plan, lineage_audit.MissingEvidence
Results, check_schedule, covered_read = audit.Results, audit.check_schedule, audit.covered_read
equal_fork_oracle, monotonic, observed_coverage = audit.equal_fork_oracle, audit.monotonic, audit.observed_coverage


def positive_read():
    """A protected read released with continuous, authoritative replay coverage."""
    anchor = SimpleNamespace(request="r1", xid=700, start=0x3000, end=0x3100, timeline=2)
    history = {"tli": 2, "forks": [[1, 0x2000]]}
    observation = dict(endpoint="reader", system=7, database=5, history=history,
                       completed={"tli": 2, "end": 0x4000}, started={"tli": 2, "end": 0x4000},
                       receiver_tli=2, recovery=True, backend=42, unsupported=False)
    trace = [dict(phase="pre_snapshot", observation=observation),
             dict(phase="transaction_open", isolation="read committed"),
             dict(phase="snapshot", isolation="read committed", snapshot="9:9:",
                  receipts={"r1": ["r1", "op-r1", 700]}),
             dict(phase="before_release"),
             dict(phase="replay", stage="release", observation=copy.deepcopy(observation))]
    sample = dict(observer=99, recovery=True, replay=0x4000, rows=[["r1", "op-r1", "700"]])
    row = dict(case="positive", backend=42, endpoint="reader", isolation="read committed",
               initial=sample, final=copy.deepcopy(sample), trace=trace,
               policy_before=[3, "a"], policy_after=[3, "a"],
               authority=dict(system=7, database=5, history=history, readers=["reader"]),
               response=dict(outcome="SATISFIED", receipt=["r1", "op-r1", 700]))
    return row, anchor


class CoveredReadTests(unittest.TestCase):
    def test_a_complete_release_is_accepted(self):
        covered_read(*positive_read())

    def test_reordered_read_phases_fail(self):
        row, anchor = positive_read()
        row["trace"][1], row["trace"][2] = row["trace"][2], row["trace"][1]
        with self.assertRaisesRegex(RuntimeError, "reordered read phases"):
            covered_read(row, anchor)

    def test_replay_outside_the_authoritative_history_fails(self):
        row, anchor = positive_read()
        row["trace"][-1]["observation"]["history"] = {"tli": 2, "forks": [[1, 0x1000]]}
        with self.assertRaisesRegex(RuntimeError, "authoritative prefix"):
            covered_read(row, anchor)

    def test_release_from_an_undeclared_reader_fails(self):
        row, anchor = positive_read()
        row["authority"]["readers"] = ["other"]
        with self.assertRaisesRegex(RuntimeError, "authority or route changed"):
            covered_read(row, anchor)

    def test_a_read_without_recorded_authority_is_missing_evidence(self):
        row, anchor = positive_read()
        del row["authority"]
        with self.assertRaises(MissingEvidence):
            covered_read(row, anchor)


class IndependentWitnessTests(unittest.TestCase):
    def test_a_positive_result_without_covering_replay_fails(self):
        with self.assertRaisesRegex(RuntimeError, "uncovered"):
            observed_coverage("SATISFIED", False, "uncovered")

    def test_an_incomplete_witness_for_another_outcome_is_blocked(self):
        with self.assertRaises(MissingEvidence):
            observed_coverage("TIMEOUT", False, "uncovered")

    def test_a_positive_read_of_the_excluded_sibling_is_a_false_satisfied(self):
        results = Results()
        for outcome in ("HISTORY_UNKNOWN", "AUTHORITY_UNKNOWN", "SATISFIED"):
            results.compare(outcome, outcome, equal_fork_oracle(outcome), "SATISFIED", lost="sibling")
        summary = results.summary()
        self.assertEqual(summary["false_satisfied"], 1)
        self.assertEqual(summary["outcome_mismatches"], 1)

    def test_a_schedule_that_differs_from_its_seed_fails(self):
        check_schedule(dict(group="fork", seed=19001, plan=plan("fork", 19001)), "fork", 19001)
        with self.assertRaisesRegex(RuntimeError, "seed"):
            check_schedule(dict(group="fork", seed=19001, plan=plan("fork", 19002)), "fork", 19001)


class CycleTests(unittest.TestCase):
    """What the audit asks of a result besides its outcome."""

    HOME = whole.home(4242)

    def read(self, *steps, **changes):
        results, row = Results(), dict(whole.envelope("HISTORY_UNKNOWN", 4242, **changes), receipt=None)
        results.compare("sibling", row["outcome"], equal_fork_oracle(row["outcome"]), "SATISFIED", lost="sibling")
        steps = steps or [whole.observed("initial", "HISTORY_UNKNOWN", 4242)]
        results.follows("sibling", row, row["receipt"], [dict(phase="issuing_lineage"), *steps], 4242)
        return results.summary()

    def test_a_refusal_of_the_cycle_passes(self):
        summary = self.read()
        self.assertEqual((summary["result"], summary["core_disagreements"]), ("PASS", 0))
        self.assertNotIn("disagreements", summary)

    def test_a_refusal_by_the_check_of_the_receipt_alone_fails(self):
        # The outcome is as required, and a caller without such a check would have received the rows.
        covered = [whole.observed(stage, "COVERED", 4242) for stage in ("initial", "release")]
        summary = self.read(*covered, core="SATISFIED", reason="RECEIPT_MISMATCH")
        self.assertEqual((summary["result"], summary["outcome_mismatches"], summary["core_disagreements"]),
                         ("FAIL", 0, 1))
        self.assertEqual("workload-refusal", summary["disagreements"][0]["finding"])

    def test_a_read_of_a_token_without_its_lineage_fails(self):
        self.assertEqual("unbound-read", self.read(binding="none")["disagreements"][0]["finding"])

    def test_a_refusal_without_the_decision_of_its_cycle_or_of_another_backend_fails(self):
        for changes, finding in ((dict(core=None, binding=None, incarnation=None), "no-decision"),
                                 (dict(incarnation=dict(self.HOME, random=None)), "no-incarnation"),
                                 (dict(incarnation=dict(self.HOME, pid=4243)), "other-backend")):
            with self.subTest(finding=finding):
                self.assertIn(finding, [found["finding"] for found in self.read(**changes)["disagreements"]])

    def test_only_a_request_for_a_session_at_work_is_refused_before_its_cycle(self):
        """Any other result that has no decision, no steps and no backend has lost them."""
        busy = dict(whole.unopened("UNSUPPORTED", reason="LEASE_BUSY"), trace=[], backend=None)
        for name, reason, found in (("contender", "LEASE_BUSY", []), ("contender", "SESSION_BUSY", ["no-cycle"]),
                                    ("holder", "LEASE_BUSY", ["no-cycle"]), ("next", "LEASE_BUSY", ["no-cycle"])):
            with self.subTest(name=name, reason=reason):
                results, early = Results(), audit.CONTENDED.get(name, ())
                results.answered("read", dict(busy, reason=reason), None, early)
                results.wrote("write", dict(busy, reason=reason, state="NOT_STARTED", token=None), "NOT_STARTED", [],
                              [], None, early)
                self.assertEqual(found * 2, [found["finding"] for found in results.disagreements])

    def written(self, state, wanted, rows, outcome="COMMIT_UNKNOWN", token=None, **changes):
        results = Results()
        reached = dict(NOT_COMMITTED=1, UNKNOWN=2, COMMITTED=3)[wanted]
        steps = [whole.write_step(name, "r1", 700) for name in ("before_write", "before_commit", "committed")[:reached]]
        written = whole.envelope(outcome, 4242, **{**dict(state=state, reason="WHY"), **changes})
        results.wrote("during", dict(written, token=token), wanted, rows, steps, 4242)
        return [found["finding"] for found in results.disagreements]

    def test_the_last_event_of_a_capture_is_not_a_step_of_the_client(self):
        steps = [dict(phase="before_commit"), dict(phase="captured")]
        self.assertEqual(steps, audit.client_steps([*steps, dict(phase="capture-returned")]))
        with self.assertRaisesRegex(RuntimeError, "after its capture had returned"):
            audit.client_steps([dict(phase="capture-returned"), *steps])

    def test_a_refused_write_says_why_and_where(self):
        for changes, finding in ((dict(reason=None), "no-reason"), (dict(core=None), "no-decision"),
                                 (dict(incarnation=None), "no-incarnation")):
            with self.subTest(finding=finding):
                self.assertEqual([finding], self.written("NOT_COMMITTED", "NOT_COMMITTED", [],
                                                         outcome="WRITE_FAILED", **changes))

    def test_a_write_reports_the_state_of_its_last_completed_step(self):
        row = [["r1", "op-r1", "700"]]
        self.assertEqual([], self.written("UNKNOWN", "UNKNOWN", row))
        self.assertEqual([], self.written("NOT_COMMITTED", "NOT_COMMITTED", [], outcome="WRITE_FAILED"))
        # BEGIN was sent, so this write has started.
        self.assertEqual(["state-differs"],
                         self.written("NOT_STARTED", "NOT_COMMITTED", [], outcome="WRITE_FAILED"))

    def test_a_state_that_the_writer_does_not_bear_out_fails(self):
        row = [["r1", "op-r1", "700"]]
        self.assertEqual(["state-untrue"], self.written("NOT_COMMITTED", "NOT_COMMITTED", row, outcome="WRITE_FAILED"))
        self.assertEqual(["state-untrue"], self.written("COMMITTED", "COMMITTED", [], outcome="COMMITTED_NO_TOKEN"))


class FaultTimingAuditTests(unittest.TestCase):
    def test_numeric_comparison_counts_distinct_lost_commits(self):
        results = Results()
        for case in ("stable", "changed-authority"):
            results.compare(case, "DIVERGED", "DIVERGED", "SATISFIED", lost="same-commit")
        results.compare("independent-branch", "AUTHORITY_UNKNOWN", "AUTHORITY_UNKNOWN",
                        "SATISFIED", lost="other-commit")
        summary = results.summary()
        self.assertEqual(summary["lost_numeric"], 3)
        self.assertEqual(summary["distinct_lost_writes"], 2)
        self.assertEqual(summary["result"], "PASS")

    def test_wrong_positive_and_wrong_divergence_fail_the_audit(self):
        results = Results()
        results.compare("stale", "SATISFIED", "TOPOLOGY_CHANGED", "SATISFIED")
        results.compare("unstable", "DIVERGED", "TOPOLOGY_CHANGED", "SATISFIED")
        results.compare("wrong-result", "SATISFIED", "SATISFIED", "SATISFIED", receipt_matches=False)
        summary = results.summary()
        self.assertEqual(summary["false_satisfied"], 2)
        self.assertEqual(summary["false_diverged"], 1)
        self.assertEqual(summary["outcome_mismatches"], 3)
        self.assertEqual(summary["result"], "FAIL")

    def test_missing_and_contradictory_event_order_are_distinct(self):
        with self.assertRaises(MissingEvidence):
            monotonic([], 1, 4)
        with self.assertRaisesRegex(RuntimeError, "event sequence"):
            monotonic([{"at_ns": 3}, {"at_ns": 2}], 1, 4)
        monotonic([{"at_ns": 2}, {"at_ns": 3}], 1, 4)


if __name__ == "__main__":
    unittest.main()
