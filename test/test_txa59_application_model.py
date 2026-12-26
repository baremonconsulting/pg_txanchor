"""The cases that the runner of the application model checks, and what the model defines for them (TXA-59)."""

import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))

import verify_application_model as runner  # noqa: E402

MODEL = (ROOT / "model" / "TXAnchorApplication.tla").read_text(encoding="utf-8")
CASES = {name: (mode, invariants, witness) for name, mode, invariants, witness in runner.CASES}


def definition(name):
    """The text of one definition of the model, up to the next one."""
    return re.search(rf"^{name}(?:\([^)]*\))? ==(.*?)(?=^\w+(?:\([^)]*\))? ==|^=+$)", MODEL, re.M | re.S).group(1)


class ApplicationModelCasesTests(unittest.TestCase):
    def test_the_runner_checks_only_what_the_model_defines(self):
        defined = set(re.findall(r"^(\w+)(?:\([^)]*\))? ==", MODEL, re.M))
        modes = set(re.findall(r'"(\w+)"', re.search(r"^ASSUME Mode \\in \{([^}]*)\}", MODEL, re.M).group(1)))
        self.assertEqual(len(CASES), len(runner.CASES))
        for name, (mode, invariants, witness) in CASES.items():
            with self.subTest(case=name):
                self.assertIn(mode, modes)
                self.assertLessEqual(set(invariants), defined)
                self.assertTrue(witness is None or witness in invariants)

    def test_the_proof_keeps_its_invariants(self):
        self.assertEqual(CASES["application-proof"], ("proof", (
            "Bounds", "TrustedOrigin", "SnapshotSafety", "ReleaseEligibility", "PublicationSafety",
            "DivergenceSafety"), None))

    def test_a_token_of_each_branch_of_the_second_timeline_is_an_input_of_the_proof(self):
        scenarios = set(re.findall(r'"(\w+)"', definition("Scenarios")))
        self.assertLessEqual({"newBranch", "sibling"}, scenarios)
        # The designated branch's token is released; the excluded sibling's token is refused.
        self.assertEqual(CASES["new-branch"], ("proof", ("NoNewBranch",), "NoNewBranch"))
        self.assertEqual(CASES["sibling-refusal"], ("proof", ("NoSiblingRefusal",), "NoSiblingRefusal"))
        self.assertRegex(definition("NoNewBranch"), r'scenario = "newBranch" .*attempt\.outcome = "SATISFIED"')
        self.assertRegex(definition("NoSiblingRefusal"),
                         r'scenario = "sibling" .*attempt\.outcome = "AUTHORITY_UNKNOWN"')

    def test_the_two_branches_have_one_timeline_fork_point_and_interval(self):
        spans = dict(re.findall(r"^\s*(\w+)\s*\|-> (\[first \|-> \d+, last \|-> \d+, tli \|-> \d+\])",
                                definition("Span"), re.M))
        self.assertEqual(spans["sibling"], spans["child"])
        self.assertIn("tli |-> 2", spans["sibling"])

    def test_the_lineage_is_compared_before_a_position_of_the_token_is_used(self):
        coverage = definition("Coverage")
        compared = coverage.index('t.lineage # Supplied(o, t.tli) THEN "AUTHORITY_UNKNOWN"')
        self.assertLess(compared, min(coverage.index(used) for used in ("t.last", "t.first", "o.completed")))

    def test_without_the_comparison_the_sibling_input_violates_the_safety_invariant(self):
        self.assertIn('Mode # "unbound" /\\ t.lineage # Supplied(o, t.tli)', definition("Coverage"))
        self.assertEqual(CASES["unbound-snapshot-safety"], ("unbound", ("SnapshotSafety",), "SnapshotSafety"))
        self.assertEqual(CASES["unbound-lineage-comparison"],
                         ("unbound", ("NoSiblingCounterexample",), "NoSiblingCounterexample"))
        self.assertRegex(definition("NoSiblingCounterexample"),
                         r'(?s)scenario = "sibling" .*attempt\.outcome = "SATISFIED".*'
                         r"AnchorRecord\(scenario\) \\notin Elements\(attempt\.snapshot\)")


if __name__ == "__main__":
    unittest.main()
