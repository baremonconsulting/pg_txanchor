"""TXA-61: the issuing-lineage qualification through both callers of the protected cycle.

The tests of the qualification run here on the receipt client's evidence.  Further tests show what
the audit asks of a run through the shared cycle: the outcome of the cycle decides, and a refusal by
the receipt client's own check never stands for one of the cycle.  No server is needed."""

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
sys.path.insert(0, str(ROOT / "lab"))

import test_txa59_issuing_lineage_audit as recorded  # noqa: E402

from issuing_lineage_schedule import (  # noqa: E402
    APPLICATION, CALLERS, GROUPS, QUALIFICATION, RECEIPT, SEEDS, plan,
)

EACH = 4 * len(SEEDS)


class ReceiptQualificationTests(recorded.QualificationTests):
    callers = (RECEIPT,)

    def test_the_receipt_client_alone_refuses_every_witness_that_the_cycle_released(self):
        witnesses = self.report["limitation_witnesses"]
        self.assertEqual(witnesses["refused_by_the_receipt_alone"], witnesses["satisfied_without_commit"])
        self.assertGreater(witnesses["satisfied_without_commit"], 0)
        released = [row for row in recorded.reads(self.report, kind="witness") if row["outcome"] == "SATISFIED"]
        self.assertEqual({(row["answered"], row["rows"]) for row in released}, {("HISTORY_UNKNOWN", None)})


class ReceiptQualificationFindingTests(recorded.QualificationFindingTests):
    callers = (RECEIPT,)


class ReceiptQualificationEvidenceTests(recorded.QualificationEvidenceTests):
    callers = (RECEIPT,)


class BothCallersTests(recorded.Qualified):
    callers = CALLERS

    def test_the_callers_are_reported_apart_and_have_to_answer_alike(self):
        status, report = self.qualified()
        self.assertEqual((status, report["result"]), (0, "PASS"), report["inconsistencies"][:3])
        self.assertEqual([APPLICATION, RECEIPT], list(report["callers"]))
        self.assertEqual(report["callers"][APPLICATION], report["callers"][RECEIPT])
        self.assertEqual(dict(reads=19 * EACH, satisfied=11 * EACH, refused=8 * EACH), report["callers"][RECEIPT])
        answers = {caller: {(row["group"], row["family"]): (row["answers"], row["verdicts"])
                            for row in report["families"] if row["caller"] == caller} for caller in CALLERS}
        self.assertEqual(answers[APPLICATION], answers[RECEIPT])
        self.assertEqual(report["limitation_witnesses"]["refused_by_the_receipt_alone"],
                         report["limitation_witnesses"]["satisfied_without_commit"] // 2)

    def test_a_run_that_lacks_a_caller_blocks(self):
        with recorded.tempfile.TemporaryDirectory() as directory:
            evidence = recorded.Evidence(directory, step=QUALIFICATION, callers=(APPLICATION,))
            evidence.result["callers"] = list(CALLERS)
            evidence.save_result()
            status, report = evidence.audit()
        self.assertEqual((status, report["result"]), (2, "BLOCKED"))
        self.assertIn("did not complete its step", report["reason"])

    def test_a_qualification_that_names_no_caller_blocks(self):
        """Nothing in its evidence would be judged by what the cycle decided."""
        for callers in (None, (APPLICATION,)):
            with recorded.tempfile.TemporaryDirectory() as directory, self.subTest(callers=callers):
                evidence = recorded.Evidence(directory, step=QUALIFICATION, callers=callers)
                evidence.result.pop("callers", None)
                evidence.save_result()
                status, report = evidence.audit()
                self.assertEqual((status, report["result"]), (2, "BLOCKED"))
                self.assertIn("names no caller", report["reason"])


class CycleTests(recorded.Qualified):
    """What the evidence of the shared cycle has to say about each read and each write."""
    callers = CALLERS

    def inconsistent(self, change, expected, group="siblings", caller=None):
        def changed(evidence):
            if evidence.group == group and caller in (None, RECEIPT if evidence.receipt else APPLICATION):
                change(evidence)

        status, report = self.qualified(change=changed, seeds=SEEDS[:1])
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertTrue(any(expected in item for item in report["inconsistencies"]), report["inconsistencies"])
        return report

    def test_a_negative_read_that_only_the_receipt_refused_is_a_false_satisfied_of_the_cycle(self):
        # The final outcome is a refusal.  The application profile would have released the read.
        status, report = self.qualified(answers={"sibling-branch": recorded.RELEASED}, seeds=SEEDS[:1])
        self.assertEqual((status, report["result"]), (1, "FAIL"))
        self.assertEqual(report["false_satisfied"], 2 * 4)
        receipts = [row for group in report["groups"] if group["caller"] == RECEIPT for row in group["reads"]
                    if (row["family"], row["kind"]) == ("sibling-branch", "negative")]
        self.assertEqual({(row["outcome"], row["answered"], row["verdict"]) for row in receipts},
                         {("SATISFIED", "HISTORY_UNKNOWN", "false SATISFIED")})
        self.assertTrue(any("['workload-refusal']" in item for item in report["inconsistencies"]))

    def test_a_result_that_the_cycle_did_not_decide_fails(self):
        def released(group):
            group.read(group.cases("new-branch")[0])["core"] = "BEHIND"

        def unbound(group):
            group.read(group.cases("sibling-branch")[0])["binding"] = "none"

        def unstated(group):
            group.read(group.cases("sibling-branch")[0])["in_time"] = None

        def partly(group):
            del group.read(group.cases("sibling-branch")[0])["warnings"]

        def undecided(group):
            group.read(group.cases("sibling-branch")[0]).update(core=None, binding=None, incarnation=None)

        def partial(group):
            del group.read(group.cases("sibling-branch")[0])["incarnation"]["random"]

        def moved(group):
            group.read(group.cases("new-branch")[0])["incarnation"]["random"] = "cd" * 16

        for caller in CALLERS:
            for change, expected in ((released, "BEHIND"), (unbound, "unbound-read"), (unstated, "no-deadline"),
                                     (partly, "no-envelope"),
                                     (undecided, "no-decision"), (partial, "no-incarnation"),
                                     (moved, "foreign-observation")):
                with self.subTest(caller=caller, change=change.__name__):
                    self.inconsistent(change, expected, caller=caller)

    def test_only_two_families_are_refused_before_their_cycle(self):
        """Any other result without a decision, a step and a backend has lost them."""
        def lost(family, reason=None):
            def change(group):
                read = group.read(group.cases(family)[0])
                read.update(core=None, binding=None, incarnation=None, events=[], reason=reason or read["reason"])
            return change

        # The cycle of the receipt client sees itself that the token names no lineage.
        self.inconsistent(lost("binding-missing"), "no-cycle", caller=RECEIPT)
        for caller in CALLERS:
            with self.subTest(caller=caller):
                self.inconsistent(lost("sibling-branch"), "no-cycle", caller=caller)
                self.inconsistent(lost("excluded-target", "LINEAGE"), "no-cycle", caller=caller)
        self.inconsistent(lost("binding-missing", "MALFORMED"), "no-cycle", caller=APPLICATION)

    def test_a_row_and_a_divergence_name_the_generation_and_the_observation_that_they_rest_on(self):
        def changed(family, **fields):
            def change(group):
                read = group.read(group.cases(family)[0])
                for name, value in fields.items():
                    read[name] = value(read[name]) if callable(value) else value
            return change

        def later(revision):
            return [*revision[:-1], "another digest"]

        def moved(validity):
            return dict(validity, completed=dict(validity["completed"], end=validity["completed"]["end"] + 8))

        def other_target(validity):
            return dict(validity, **{next(name for name in ("target", "endpoint") if name in validity): "another"})

        for caller in CALLERS:
            for family in ("new-branch", "stable-fork"):
                for fields in (dict(revision=later), dict(revision=None), dict(validity=moved), dict(validity=None),
                               dict(validity=other_target)):
                    with self.subTest(caller=caller, family=family, fields=sorted(fields)):
                        self.inconsistent(changed(family, **fields), "rests on", caller=caller)
            # A refusal rests on neither.
            for fields in (dict(revision=["a generation"]), dict(validity=dict(target="reader"))):
                with self.subTest(caller=caller, refused=sorted(fields)):
                    self.inconsistent(changed("sibling-branch", **fields), "rests on", caller=caller)

    def test_a_read_that_does_not_say_what_the_cycle_decided_is_missing_evidence(self):
        def unstated(evidence):
            if evidence.group == "siblings":
                del evidence.read(evidence.cases("sibling-branch")[0])["core"]

        status, report = self.qualified(change=unstated, seeds=SEEDS[:1])
        self.assertEqual((status, report["result"]), (2, "BLOCKED"))
        self.assertEqual(2, sum("missing 'core'" in gap for gap in report["gaps"]))

    def test_a_write_state_that_its_commit_contradicts_fails(self):
        def denied(group):
            group.files["app-writes"][0]["state"] = "NOT_COMMITTED"

        self.inconsistent(denied, "state-untrue")

    def test_a_write_names_the_whole_backend_that_ran_it(self):
        def moved(group):
            group.files["app-writes"][0]["incarnation"]["pid"] += 1

        def partial(group):
            group.files["app-writes"][0]["incarnation"] = None

        self.inconsistent(moved, "other-backend")
        self.inconsistent(partial, "no-incarnation")

    def test_a_receipt_of_another_transaction_is_not_the_write(self):
        def other(group):
            group.files["app-writes"][0]["after"][0][2] += 1

        self.inconsistent(other, "incorrect independent insert observation", caller=RECEIPT)


class ScheduleTests(unittest.TestCase):
    def test_the_receipt_client_follows_the_plan_of_the_application_profile(self):
        written = {"operation", "key", "value"}
        for seed in SEEDS:
            for group in GROUPS[QUALIFICATION]:
                application, receipt = (plan(QUALIFICATION, group, seed, caller) for caller in CALLERS)
                self.assertEqual(application, plan(QUALIFICATION, group, seed))
                self.assertEqual(application.keys(), receipt.keys())
                for first, second in zip(application["reads"], receipt["reads"], strict=True):
                    self.assertEqual({name: first[name] for name in first.keys() - written},
                                     {name: second[name] for name in second.keys() - written})
                    self.assertEqual(("insert", second["request"], f"op-{second['request']}"),
                                     tuple(second[name] for name in ("operation", "key", "value")))
                for name in ("shared", "lost"):
                    if name in application:
                        self.assertIn(receipt[name], [
                            {field: entry[field] for field in receipt[name]} for entry in receipt["reads"]])


if __name__ == "__main__":
    unittest.main()
