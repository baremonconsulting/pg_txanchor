"""The seeded schedule of the issuing-lineage runs (TXA-59)."""

import hashlib
import json
import sys
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))

from issuing_lineage_schedule import (
    GROUPS, PRELOADED, QUALIFICATION, SEEDS, SENSITIVITY, derived_incarnation, kept_behind, plan,
)

# The plans that the sensitivity step ran with, on the client before the issuing lineage was bound.
# Its evidence is audited against them, so they must not change.
RECORDED = {(59001, "siblings"): "6b10add7de8cf0f45fe78c593deff28b12fa2ac427e864145c3f99acdd9e42e0",
            (59001, "restore"): "480e58e55361569037dbc186453d50932f709f48639a30e7fe84895b495bfe74",
            (59002, "siblings"): "4bc02a6cdaa3c11ab64307901a61399a6b515c1ff04034d669274b407249dd15",
            (59002, "restore"): "5fb5effc068ee6604f4f556f9b08a1d87eeabd00c06ef151ecb212fec04821b6"}
SHAPES = [(isolation, wait) for isolation in ("read committed", "repeatable read") for wait in (False, True)]
# case of the qualification plan: group, family, kind
CASES = {"N1": ("siblings", "sibling-branch", "negative"), "N2": ("siblings", "mirror", "negative"),
         "N3": ("siblings", "excluded-target", "negative"), "N4": ("siblings", "stable-fork", "negative"),
         "N5": ("siblings", "authority-replaced", "negative"),
         "N6 missing": ("siblings", "binding-missing", "negative"),
         "N6 changed": ("siblings", "binding-changed", "negative"),
         "N7": ("siblings", "declaration-replaced", "negative"), "P1": ("siblings", "inherited", "control"),
         "P2": ("siblings", "new-branch", "control"), "P3": ("switchover", "switchover", "control"),
         "P4": ("siblings", "reader-added", "control"),
         "L1 repeated": ("siblings-repeated", "sibling-branch", "witness"),
         "L1 derived": ("siblings-derived", "sibling-branch", "witness"),
         "L2": ("siblings", "sibling-reader", "witness"), "L3": ("restore", "snapshot-restore", "witness"),
         "L3 earlier": ("restore", "retained", "witness"),
         "L3 unchanged": ("restore-unchanged", "snapshot-restore", "witness")}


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

    def test_the_plans_of_the_sensitivity_step_are_those_of_its_recorded_run(self):
        self.assertEqual(GROUPS[SENSITIVITY], ("siblings", "restore"))
        for (seed, group), recorded in RECORDED.items():
            text = json.dumps(plan(SENSITIVITY, group, seed), sort_keys=True)
            self.assertEqual(hashlib.sha256(text.encode()).hexdigest(), recorded, (seed, group))


class QualificationScheduleTests(unittest.TestCase):
    def plans(self, seed=SEEDS[0]):
        return {group: plan(QUALIFICATION, group, seed) for group in GROUPS[QUALIFICATION]}

    def test_the_groups_of_the_qualification(self):
        self.assertEqual(GROUPS[QUALIFICATION], ("siblings", "switchover", "restore", "restore-unchanged",
                                                 "siblings-repeated", "siblings-derived"))
        plans = self.plans()
        self.assertEqual({group: (schedule["equal"], schedule["provider"]) for group, schedule in plans.items()}, {
            "siblings": (["designated", "other-branch"], "generated"), "switchover": ([], "generated"),
            "restore": (["designated", "restored"], "generated"),
            "restore-unchanged": (["designated", "restored"], "repeated"),
            "siblings-repeated": (["designated", "other-branch"], "repeated"),
            "siblings-derived": (["designated", "other-branch"], "derived")})
        for group in plans:
            self.assertEqual(plans[group], plan(QUALIFICATION, group, SEEDS[0]))
            self.assertEqual(json.loads(json.dumps(plans[group])), plans[group])
            self.assertNotEqual(plans[group], plan(QUALIFICATION, group, SEEDS[1]))

    def test_every_case_is_read_in_both_isolation_levels_with_and_without_a_wait(self):
        plans = self.plans()
        for case, (group, family, kind) in CASES.items():
            entries = [entry for entry in plans[group]["reads"] if entry["family"] == family]
            with self.subTest(case=case):
                self.assertEqual({entry["kind"] for entry in entries}, {kind})
                self.assertEqual(sorted((entry["isolation"], entry["wait"]) for entry in entries), SHAPES)
        # Every family of every group has the four shapes, the supporting controls included.
        for group, schedule in plans.items():
            shapes = Counter((entry["family"], entry["isolation"], entry["wait"]) for entry in schedule["reads"])
            self.assertEqual(set(shapes.values()), {1}, group)
            self.assertEqual(len(shapes) % 4, 0, group)

    def test_the_writers_and_read_nodes_of_the_cases(self):
        plans = self.plans()

        def roles(group, family):
            return {(entry["equal_history"], entry["issuer"], entry["writer"], entry["reader"], entry["replays"])
                    for entry in plans[group]["reads"] if entry["family"] == family}

        self.assertEqual(roles("siblings", "sibling-branch"),
                         {(1, "other-branch", "designated", "reader", "designated")})
        self.assertEqual(roles("siblings", "mirror"),
                         {(1, "designated", "other-branch", "sibling-reader", "other-branch")})
        self.assertEqual(roles("siblings", "excluded-target"),
                         {(None, "designated", "designated", "sibling-reader", "other-branch")})
        self.assertEqual(roles("siblings", "sibling-reader"),
                         {(2, "designated", "designated", "sibling-reader", "other-branch")})
        self.assertEqual(roles("switchover", "switchover"), {(None, "original", "successor", "reader", "successor")})
        for group in ("restore", "restore-unchanged"):
            self.assertEqual(roles(group, "snapshot-restore"),
                             {(3, "designated", "restored", "restored-reader", "restored")})
            self.assertEqual(roles(group, "retained"),
                             {(None, "designated", "restored", "restored-reader", "restored")})
        for family in ("inherited", "stable-fork", "authority-replaced"):
            self.assertEqual(roles("siblings", family), {(None, "original", "designated", "reader", "designated")})
        for family in ("new-branch", "reader-added", "binding-missing", "binding-changed", "declaration-replaced"):
            self.assertEqual(roles("siblings", family), {(None, "designated", "designated", "reader", "designated")})
        # The unchanged incarnation after a restore releases what the restored writer holds.
        kinds = {entry["family"]: entry["kind"] for entry in plans["restore-unchanged"]["reads"]}
        self.assertEqual(kinds, {"retained": "control", "restored-branch": "control", "snapshot-restore": "witness"})
        for group in ("siblings-repeated", "siblings-derived"):
            kinds = {entry["family"]: entry["kind"] for entry in plans[group]["reads"]}
            self.assertEqual(kinds, {"inherited": "control", "new-branch": "control", "sibling-branch": "witness"})

    def test_dependencies_issued_before_the_histories_separate_and_after_the_fork(self):
        plans = self.plans()
        self.assertEqual({group: sorted(set(schedule) - {"equal", "provider", "reads"})
                          for group, schedule in plans.items()},
                         {"siblings": ["lost", "shared"], "switchover": [], "restore": ["shared"],
                          "restore-unchanged": ["shared"], "siblings-repeated": ["shared"],
                          "siblings-derived": ["shared"]})
        siblings = plans["siblings"]
        self.assertEqual((siblings["shared"]["request"], siblings["shared"]["issuer"]), ("common", "original"))
        self.assertEqual((siblings["lost"]["request"], siblings["lost"]["issuer"]), ("lost", "original"))
        self.assertEqual(plans["restore"]["shared"]["request"], "retained")
        for group, schedule in plans.items():
            issued = {name: schedule[name] for name in ("shared", "lost") if name in schedule}
            requests = {entry["request"]: entry for entry in issued.values()}
            own = [entry for entry in schedule["reads"] if entry["request"] not in requests]
            self.assertTrue(all(entry["request"] == entry["case"] for entry in own), group)
            for entry in schedule["reads"]:
                self.assertRegex(entry["request"], r"\A[A-Za-z0-9_.-]{1,64}\Z")
                if entry["request"] in requests:
                    first = requests[entry["request"]]
                    self.assertEqual({key: entry[key] for key in first}, first)
            writes = [(entry["key"], entry["value"]) for entry in (*own, *issued.values())]
            self.assertEqual(len({key for key, _ in writes}), len(writes), group)
            self.assertEqual(len({value for _, value in writes}), len(writes), group)
            self.assertNotIn(PRELOADED, {value for _, value in writes})
            self.assertEqual(len({entry["case"] for entry in schedule["reads"]}), len(schedule["reads"]))
        self.assertEqual({entry["request"] for entry in siblings["reads"]
                          if entry["family"] in ("stable-fork", "authority-replaced")}, {"lost"})

    def test_a_waiting_read_is_held_behind_its_dependency_where_the_case_allows_it(self):
        held = {(group, entry["family"]) for group, schedule in self.plans().items() for entry in schedule["reads"]
                if kept_behind(entry)}
        waiting = {(group, entry["family"]) for group, schedule in self.plans().items()
                   for entry in schedule["reads"] if entry["wait"]}
        # The read node has passed these dependencies before any read, or it is never opened.
        self.assertEqual({family for _, family in waiting - held},
                         {"inherited", "retained", "stable-fork", "authority-replaced", "switchover",
                          "excluded-target"})
        self.assertFalse(any(kept_behind(entry) for schedule in self.plans().values()
                             for entry in schedule["reads"] if not entry["wait"]))
        for group in GROUPS[SENSITIVITY]:
            for entry in reads(group):
                self.assertEqual(kept_behind(entry), entry["wait"])

    def test_a_derived_incarnation_follows_from_what_two_equal_histories_share(self):
        value = derived_incarnation(7400000000000000059, 2, 0x3000070)
        self.assertRegex(value, r"\A[0-9a-f]{32}\Z")
        self.assertEqual(value, derived_incarnation(7400000000000000059, 2, 0x3000070))
        self.assertEqual(len({value, derived_incarnation(7400000000000000060, 2, 0x3000070),
                              derived_incarnation(7400000000000000059, 3, 0x3000070),
                              derived_incarnation(7400000000000000059, 2, 0x3000078)}), 4)

    def test_unknown_group_is_rejected(self):
        with self.assertRaises(KeyError):
            plan(QUALIFICATION, "unknown", 1)


if __name__ == "__main__":
    unittest.main()
