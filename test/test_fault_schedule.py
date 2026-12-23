import json
import sys
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))

from fault_schedule import GROUPS, READ_BOUNDARIES, plan


class FaultScheduleTests(unittest.TestCase):
    def test_every_read_phase_is_both_cancelled_and_timed_out(self):
        reads = plan("cancellation", 19001)["reads"]
        modes = Counter((entry["boundary"], entry["mode"]) for entry in reads)
        for boundary in READ_BOUNDARIES:
            if boundary == "waiting":
                wanted = {"cancel"}
            elif boundary == "wait-statement-timeout":
                wanted = {"wait-statement-timeout"}
            else:
                wanted = {"cancel", "statement-timeout"}
            self.assertEqual({mode for (name, mode) in modes if name == boundary}, wanted, boundary)
        self.assertEqual(set(modes.values()), {1})

    def test_equal_fork_controls_include_a_read_of_the_excluded_sibling(self):
        cases = [entry["case"] for entry in plan("fork", 19001)]
        self.assertIn("sibling-branch", cases)
        self.assertEqual(len(cases), len(set(cases)))

    def test_plans_are_reproducible_from_the_seed_alone(self):
        for group in GROUPS:
            first = plan(group, 19001)
            self.assertEqual(first, plan(group, 19001))
            self.assertEqual(json.loads(json.dumps(first)), first, group)
        self.assertNotEqual(plan("cancellation", 19001), plan("cancellation", 19002))

    def test_unknown_group_is_rejected(self):
        with self.assertRaises(KeyError):
            plan("unknown", 1)
