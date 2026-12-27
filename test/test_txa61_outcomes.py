"""TXA-61: the closed outcome set, the write states and the result envelope.  No server, no driver."""

import dataclasses
import pathlib
import sys
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))
import direct_authority  # noqa: E402
import outcomes  # noqa: E402


class OutcomeTests(unittest.TestCase):
    def test_the_read_outcomes_are_thirteen_codes(self):
        self.assertEqual({"SATISFIED", "BEHIND", "DIVERGED", "NOT_COVERED", "HISTORY_UNKNOWN", "AUTHORITY_UNKNOWN",
                          "TOPOLOGY_CHANGED", "INVALID_TOKEN", "CLUSTER_MISMATCH", "UNSUPPORTED", "TIMEOUT",
                          "CANCELLED", "REJECTED"}, outcomes.READ_OUTCOMES)

    def test_a_reason_follows_the_code_after_a_colon(self):
        self.assertEqual(("UNSUPPORTED", "RESULT_LIMIT"), outcomes.split("UNSUPPORTED:RESULT_LIMIT"))
        self.assertEqual(("TIMEOUT", None), outcomes.split("TIMEOUT"))
        self.assertEqual(("UNSUPPORTED", "A:B"), outcomes.split("UNSUPPORTED:A:B"))

    def test_a_refusal_keeps_its_reason_apart_from_its_code(self):
        refusal = outcomes.Refusal("TOPOLOGY_CHANGED", "INCARNATION")
        self.assertEqual(("TOPOLOGY_CHANGED", "INCARNATION"), (refusal.outcome, refusal.reason))
        self.assertEqual("READER_ROLE", outcomes.Refusal("UNSUPPORTED:READER_ROLE").reason)
        self.assertIsNone(outcomes.Refusal("BEHIND").reason)

    def test_the_topology_provider_refuses_with_the_same_class(self):
        self.assertIs(outcomes.Refusal, direct_authority.Refusal)

    def test_a_value_that_is_not_a_read_outcome_becomes_a_refusal(self):
        for value in ("COVERED", "OBSERVED", "SATISFIED_MAYBE", "", None, 5, "satisfied", b"BEHIND"):
            with self.subTest(value=value):
                self.assertEqual("HISTORY_UNKNOWN", outcomes.known_refusal(value))
        self.assertEqual("HISTORY_UNKNOWN", outcomes.known_refusal("SATISFIED"), "no server value is SATISFIED")
        for value in ("BEHIND", "DIVERGED", "UNSUPPORTED", "UNSUPPORTED:42883", "CLUSTER_MISMATCH"):
            self.assertEqual(value, outcomes.known_refusal(value))


class WriteStateTests(unittest.TestCase):
    def test_the_state_follows_from_what_was_sent_and_acknowledged(self):
        progress = outcomes.WriteProgress()
        self.assertEqual("NOT_STARTED", progress.state)
        progress.begun = True
        self.assertEqual("NOT_COMMITTED", progress.state)
        progress.commit_sent = True
        self.assertEqual("UNKNOWN", progress.state)
        progress.rolled_back = True
        self.assertEqual("NOT_COMMITTED", progress.state)
        progress.rolled_back = False
        progress.committed = True
        self.assertEqual("COMMITTED", progress.state)

    def test_a_write_that_ran_outside_its_transaction_stays_unknown(self):
        progress = outcomes.WriteProgress(begun=True, escaped=True)
        self.assertEqual("UNKNOWN", progress.state)
        for name in ("rolled_back", "commit_sent"):
            self.assertEqual("UNKNOWN", dataclasses.replace(progress, **{name: True}).state)

    def test_the_code_of_a_failed_write_agrees_with_its_state(self):
        failed = outcomes.failed_write
        self.assertEqual("COMMITTED_NO_TOKEN", failed("COMMITTED", "TOPOLOGY_CHANGED", expired=True))
        self.assertEqual("COMMIT_UNKNOWN", failed("UNKNOWN", "TIMEOUT", expired=True))
        self.assertEqual("TIMEOUT", failed("NOT_COMMITTED", "WRITE_FAILED", expired=True))
        self.assertEqual("WRITE_FAILED", failed("NOT_COMMITTED", None, expired=False))
        self.assertEqual("UNSUPPORTED:LATE_LOAD", failed("NOT_COMMITTED", "UNSUPPORTED:LATE_LOAD", expired=False))
        self.assertEqual("TOPOLOGY_CHANGED", failed("NOT_STARTED", "TOPOLOGY_CHANGED", expired=False))


class ProfileTests(unittest.TestCase):
    def test_one_combination_of_profile_adapter_and_provider_is_qualified(self):
        profile = outcomes.active_profile("txa-physical/1", "direct", "operator-declaration")
        self.assertEqual(("txa-physical/1", "direct", "operator-declaration"), dataclasses.astuple(profile))
        for combination in (("txa-physical/2", "direct", "operator-declaration"),
                            ("txa-physical/1", "session-pool", "operator-declaration"),
                            ("txa-physical/1", "direct", "discovered")):
            with self.subTest(combination=combination), self.assertRaises(outcomes.Refusal) as caught:
                outcomes.active_profile(*combination)
            self.assertEqual("UNSUPPORTED:PROFILE", caught.exception.outcome)


class EnvelopeTests(unittest.TestCase):
    def envelope(self, outcome, **fields):
        return outcomes.Envelope.of("r1", outcome, in_time=True, core=outcome, **fields)

    def test_every_result_names_its_request_code_reason_profile_and_provenance(self):
        envelope = self.envelope("UNSUPPORTED:RESULT_LIMIT")
        self.assertEqual(("r1", "UNSUPPORTED", "RESULT_LIMIT", outcomes.PROFILE, "trusted-origin", True),
                         (envelope.request, envelope.code, envelope.reason, envelope.profile, envelope.provenance,
                          envelope.in_time))

    def test_satisfied_and_diverged_name_their_generation_and_observation(self):
        for outcome in ("SATISFIED", "DIVERGED"):
            with self.subTest(outcome=outcome), self.assertRaises(ValueError):
                self.envelope(outcome)
            kept = self.envelope(outcome, authority=(1, "ab"), validity="observation")
            self.assertEqual(((1, "ab"), "observation"), (kept.authority, kept.validity))

    def test_another_outcome_carries_neither(self):
        with self.assertRaises(ValueError):
            self.envelope("BEHIND", authority=(1, "ab"), validity="observation")

    def test_a_result_with_an_unknown_code_or_state_is_never_built(self):
        with self.assertRaises(ValueError):
            self.envelope("COVERED")
        with self.assertRaises(ValueError):
            self.envelope("EXACT", state="COMMITTED?")
        with self.assertRaises(ValueError):
            self.envelope("COMMITTED_NO_TOKEN", state="COMMITTED")
        self.assertEqual("NO_TOKEN", self.envelope("COMMITTED_NO_TOKEN", state="COMMITTED", reason="NO_TOKEN").reason)


if __name__ == "__main__":
    unittest.main()
