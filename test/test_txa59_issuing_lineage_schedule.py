"""The seeded schedule of the issuing-lineage runs (TXA-59)."""

import json
import sys
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))

from issuing_lineage_schedule import GROUPS, PRELOADED, SEEDS, SENSITIVITY, plan


def reads(group, seed=SEEDS[0]):
    return plan(SENSITIVITY, group, seed)["reads"]


class IssuingLineageScheduleTests(unittest.TestCase):
    def test_plans_are_reproducible_from_the_seed_alone(self):
        for group in GROUPS[SENSITIVITY]:
            first = plan(SENSITIVITY, group, SEEDS[0])
            self.assertEqual(first, plan(SENSITIVITY, group, SEEDS[0]))
            self.assertEqual(json.loads(json.dumps(first)), first, group)
            self.assertNotEqual(first, plan(SENSITIVITY, group, SEEDS[1]), group)

    def test_two_distinct_default_seeds(self):
        self.assertEqual(len(set(SEEDS)), len(SEEDS))
        self.assertGreaterEqual(len(SEEDS), 2)

    def test_unknown_step_or_group_is_rejected(self):
        with self.assertRaises(KeyError):
            plan("unknown", "siblings", 1)
        with self.assertRaises(KeyError):
            plan(SENSITIVITY, "unknown", 1)

    def test_each_equal_history_input_is_read_in_both_isolation_levels_with_and_without_a_wait(self):
        expected = {1: ("siblings", "negative", "other-branch", "designated", "reader"),
                    2: ("siblings", "witness", "designated", "designated", "sibling-reader"),
                    3: ("restore", "witness", "designated", "restored", "restored-reader")}
        seen = {}
        for group in GROUPS[SENSITIVITY]:
            for entry in reads(group):
                if entry["equal_history"] is not None:
                    seen.setdefault(entry["equal_history"], []).append((group, entry))
        self.assertEqual(set(seen), set(expected))
        for number, entries in seen.items():
            self.assertEqual({(group, e["kind"], e["issuer"], e["writer"], e["reader"]) for group, e in entries},
                             {expected[number]})
            self.assertEqual(Counter((e["isolation"], e["wait"]) for _, e in entries),
                             Counter({(isolation, wait): 1
                                      for isolation in ("read committed", "repeatable read")
                                      for wait in (False, True)}))

    def test_every_input_has_a_control_of_the_same_shape_on_the_same_read_node(self):
        for group in GROUPS[SENSITIVITY]:
            entries = reads(group)
            for entry in entries:
                if entry["kind"] == "control":
                    continue
                with self.subTest(case=entry["case"]):
                    controls = {(e["isolation"], e["wait"]) for e in entries
                                if e["kind"] == "control" and (e["reader"], e["writer"]) ==
                                (entry["reader"], entry["writer"])}
                    self.assertIn((entry["isolation"], False), controls)
                    if entry["reader"] != "sibling-reader":
                        # The sibling's reader holds only the inherited commits of the
                        # designated history, and its replay passed them before the run.
                        self.assertIn((entry["isolation"], entry["wait"]), controls)

    def test_each_group_names_the_two_writers_with_equal_histories(self):
        self.assertEqual({group: plan(SENSITIVITY, group, SEEDS[0])["equal"] for group in GROUPS[SENSITIVITY]},
                         dict(siblings=["designated", "other-branch"], restore=["designated", "restored"]))
        for group in GROUPS[SENSITIVITY]:
            schedule = plan(SENSITIVITY, group, SEEDS[0])
            for entry in schedule["reads"]:
                if entry["equal_history"] is not None:
                    # The dependency and the read meet both of the equal histories.
                    self.assertEqual({entry["issuer"], entry["replays"], entry["writer"]}, set(schedule["equal"]),
                                     entry["case"])

    def test_a_control_reads_a_commit_of_the_designated_history(self):
        for group in GROUPS[SENSITIVITY]:
            for entry in reads(group):
                with self.subTest(case=entry["case"]):
                    self.assertEqual(entry["kind"] == "control", entry["equal_history"] is None)
                    self.assertIn(entry["kind"], ("control", "negative", "witness"))

    def test_cases_and_keys_are_unique_and_each_own_dependency_has_one_write(self):
        for group in GROUPS[SENSITIVITY]:
            schedule = plan(SENSITIVITY, group, SEEDS[0])
            entries = schedule["reads"]
            shared = schedule["shared"]
            self.assertEqual(len({e["case"] for e in entries}), len(entries))
            own = [e for e in entries if e["request"] != shared["request"]]
            self.assertTrue(all(e["request"] == e["case"] for e in own))
            writes = [(e["key"], e["value"]) for e in own] + [(shared["key"], shared["value"])]
            self.assertEqual(len({key for key, _ in writes}), len(writes))
            self.assertEqual(len({value for _, value in writes}), len(writes))
            self.assertNotIn(PRELOADED, {value for _, value in writes})
            for entry in entries:
                if entry["request"] == shared["request"]:
                    self.assertEqual({k: entry[k] for k in shared}, shared)
                    self.assertFalse(entry["wait"])

    def test_every_family_of_own_dependencies_inserts_and_updates(self):
        for group in GROUPS[SENSITIVITY]:
            schedule = plan(SENSITIVITY, group, SEEDS[0])
            operations = {}
            for entry in schedule["reads"]:
                if entry["request"] != schedule["shared"]["request"]:
                    operations.setdefault(entry["family"], []).append(entry["operation"])
            for family, used in operations.items():
                self.assertEqual(Counter(used), Counter(insert=2, update=2), family)
            self.assertEqual(schedule["shared"]["operation"], "insert")

    def test_request_identifiers_fit_the_capture_interface(self):
        for group in GROUPS[SENSITIVITY]:
            for entry in reads(group):
                self.assertRegex(entry["request"], r"\A[A-Za-z0-9_.-]{1,64}\Z")


if __name__ == "__main__":
    unittest.main()
