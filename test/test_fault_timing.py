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
audit, schedule, lineage_audit, lineage = sb.load("audit_fault_timing", "fault_schedule", "audit_lineage", "lineage")
plan, MissingEvidence = schedule.plan, lineage_audit.MissingEvidence
Results, check_schedule, covered_read = audit.Results, audit.check_schedule, audit.covered_read
equal_fork_oracle, monotonic, observed_coverage = audit.equal_fork_oracle, audit.monotonic, audit.observed_coverage


def positive_read():
    """A protected read released with continuous, authoritative replay coverage."""
    history = {"tli": 2, "forks": [[1, 0x2000]]}
    anchor = SimpleNamespace(request="r1", xid=700, start=0x3000, end=0x3100, timeline=2,
                             ancestry=lineage.ancestry_digest(history["forks"]))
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

    def test_a_token_of_another_ancestry_fails(self):
        row, anchor = positive_read()
        anchor.ancestry = lineage.ancestry_digest([[1, 0x2001]])
        with self.assertRaisesRegex(RuntimeError, "does not fit the authoritative branch"):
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
        row["trace"], row["backend"] = list(steps) or whole.compared(4242, "HISTORY_UNKNOWN"), 4242
        results.answered("sibling", row, row["receipt"], SimpleNamespace(token=whole.token("sibling", 700)))
        return results.summary()

    def test_a_refusal_of_the_cycle_passes(self):
        summary = self.read()
        self.assertEqual((summary["result"], summary["core_disagreements"]), ("PASS", 0))
        self.assertNotIn("disagreements", summary)

    def test_a_refusal_by_the_check_of_the_receipt_alone_fails(self):
        # The outcome is as required, and a caller without such a check would have received the rows.
        covered = whole.compared(4242) + whole.released(4242, dict(phase="snapshot", receipts={}))
        summary = self.read(*covered, core="SATISFIED", reason="RECEIPT_MISMATCH")
        self.assertEqual((summary["result"], summary["outcome_mismatches"], summary["core_disagreements"]),
                         ("FAIL", 0, 1))
        self.assertEqual("workload-refusal", summary["disagreements"][0]["finding"])

    def test_a_row_released_for_another_dependency_than_the_node_covers_fails(self):
        """The row that went out is compared elsewhere.  Here each look has to cover the token of the request."""
        covered = whole.compared(4242) + whole.released(4242, dict(phase="snapshot", receipts={}))
        row = dict(whole.envelope("SATISFIED", 4242), trace=covered, backend=4242)
        for record, found in ((whole.RECORD, []), ((whole.RECORD[1], whole.RECORD[1] + 40), ["not-covered"])):
            with self.subTest(record=record):
                results = Results()
                results.answered("first", row, ["r1"], SimpleNamespace(token=whole.token("r1", 700, record)))
                self.assertEqual(found, [finding["finding"] for finding in results.disagreements])

    def test_a_read_of_a_token_without_its_lineage_fails(self):
        self.assertIn("unbound-read", [found["finding"] for found in self.read(binding="none")["disagreements"]])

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
                results.answered("read", dict(busy, reason=reason), None, SimpleNamespace(token=whole.token("r1", 700)),
                                 early)
                results.wrote("write", dict(busy, reason=reason, state="NOT_STARTED", token=None), "r1", "NOT_STARTED",
                              [], [], None, early)
                self.assertEqual(found * 2, [found["finding"] for found in results.disagreements])

    def written(self, state, wanted, rows, outcome="COMMIT_UNKNOWN", token=None, request="r1", **changes):
        results = Results()
        steps = whole.write_steps("r1", 700, dict(NOT_COMMITTED=2, UNKNOWN=3, COMMITTED=6 if token else 5)[wanted])
        written = whole.envelope(outcome, 4242, **{**dict(state=state, reason=None if token else "WHY"), **changes})
        results.wrote("during", dict(written, token=token), request, wanted, audit.held(rows), steps, 4242)
        return [found["finding"] for found in results.disagreements]

    def test_the_drivers_own_events_are_not_steps_of_the_client(self):
        steps = [dict(phase="before_commit"), dict(phase="captured")]
        events = [dict(phase="capture-started"), steps[0], dict(phase="disconnect-requested"),
                  dict(phase="disconnect-completed"), steps[1], dict(phase="capture-returned")]
        self.assertEqual(steps, audit.client_steps(events))
        with self.assertRaisesRegex(RuntimeError, "after its capture had returned"):
            audit.client_steps([dict(phase="capture-returned"), *steps])

    def test_a_token_is_of_the_request_and_of_the_transaction_whose_row_the_writer_holds(self):
        row, token = [["r1", "op-r1", "700"]], whole.token("r1", 700)
        self.assertEqual([], self.written("COMMITTED", "COMMITTED", row, "EXACT", token))
        self.assertEqual({"steps-differ", "token-differs"},
                         {*self.written("COMMITTED", "COMMITTED", row, "EXACT", token, "r2")})
        self.assertEqual(["token-differs"],
                         self.written("COMMITTED", "COMMITTED", [["r1", "op-r1", "701"]], "EXACT", token))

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

    def test_an_interrupted_write_names_what_interrupted_it(self):
        self.assertEqual({*schedule.COMMIT_CASES} - {"during-cancel"}, audit.INTERRUPTED.keys())
        row = dict(whole.envelope("COMMITTED_NO_TOKEN", 4242, state="COMMITTED", reason="CONNECTION"), token=None)
        written = "r1", "COMMITTED", audit.held([["r1", "op-r1", "700"]]), whole.write_steps("r1", 700, 5), 4242
        for reason, found in ((None, []), ("CONNECTION", []), ("CONNECTION_LOST", ["reason-differs"])):
            with self.subTest(reason=reason):
                results = Results()
                results.wrote("after", row, *written, reason=reason)
                self.assertEqual(found, [found["finding"] for found in results.disagreements])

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
