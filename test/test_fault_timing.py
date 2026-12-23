"""Checks that independent fault-audit counters cannot hide mismatches."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))

from audit_fault_timing import Results, monotonic
from audit_lineage import MissingEvidence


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
