"""TXA-61: the closed outcome set, the write states and the result envelope.  No server, no driver."""

import dataclasses
import pathlib
import sys
import unittest
from unittest import mock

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
        # What a traceback shows of it.
        self.assertEqual("TOPOLOGY_CHANGED (INCARNATION)", str(refusal))
        self.assertEqual("UNSUPPORTED:READER_ROLE", str(outcomes.Refusal("UNSUPPORTED:READER_ROLE")))

    def test_the_topology_provider_refuses_with_the_same_class(self):
        self.assertIs(outcomes.Refusal, direct_authority.Refusal)

    def test_a_value_that_is_not_a_read_outcome_becomes_a_refusal(self):
        for value in ("COVERED", "OBSERVED", "SATISFIED_MAYBE", "", None, 5, "satisfied", b"BEHIND"):
            with self.subTest(value=value):
                self.assertEqual("HISTORY_UNKNOWN", outcomes.known_refusal(value))
        self.assertEqual("HISTORY_UNKNOWN", outcomes.known_refusal("SATISFIED"), "no server value is SATISFIED")
        # Nor is a known code with something after it that is no reason.
        for reason in ("", ":", "two words", "A:", "\u017e", "A" * 65, "A\n"):
            with self.subTest(reason=reason):
                self.assertEqual("HISTORY_UNKNOWN", outcomes.known_refusal("BEHIND:" + reason))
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

    def test_an_acknowledgement_of_another_backend_is_unknown(self):
        progress = outcomes.WriteProgress(begun=True, commit_sent=True, committed=True)
        self.assertEqual("COMMITTED", progress.state)
        progress.disowned = True
        self.assertEqual("UNKNOWN", progress.state)

    def test_the_code_of_a_failed_write_agrees_with_its_state(self):
        failed = outcomes.failed_write
        self.assertEqual("COMMITTED_NO_TOKEN", failed("COMMITTED", "TOPOLOGY_CHANGED"))
        self.assertEqual("COMMIT_UNKNOWN", failed("UNKNOWN", "TIMEOUT"))
        self.assertEqual("WRITE_FAILED", failed("NOT_COMMITTED", None))
        self.assertEqual("UNSUPPORTED:LATE_LOAD", failed("NOT_COMMITTED", "UNSUPPORTED:LATE_LOAD"))
        self.assertEqual("TOPOLOGY_CHANGED", failed("NOT_STARTED", "TOPOLOGY_CHANGED"))


class ProfileTests(unittest.TestCase):
    def test_one_combination_of_profile_adapter_and_provider_is_qualified(self):
        for operation in ("read", "write"):
            profile = outcomes.active_profile(operation, "txa-physical/1", "direct", "operator-declaration")
            self.assertEqual(("txa-physical/1", "direct", "operator-declaration"), dataclasses.astuple(profile))
            self.assertEqual(outcomes.PROFILE, profile)
        for combination in (("read", "txa-physical/2", "direct", "operator-declaration"),
                            ("read", "txa-physical/1", "session-pool", "operator-declaration"),
                            ("read", "txa-physical/1", "direct", "discovered"),
                            ("cancel", "txa-physical/1", "direct", "operator-declaration")):
            with self.subTest(combination=combination), self.assertRaises(outcomes.Refusal) as caught:
                outcomes.active_profile(*combination)
            self.assertEqual("UNSUPPORTED:PROFILE", caught.exception.outcome)

    def test_a_combination_can_be_qualified_for_reads_alone(self):
        pooled = outcomes.ActiveProfile("txa-physical/1", "session-pool", "operator-declaration")
        with mock.patch.dict(outcomes.QUALIFIED, {pooled: frozenset({"read"})}):
            self.assertEqual(pooled, outcomes.active_profile("read", *dataclasses.astuple(pooled)))
            with self.assertRaises(outcomes.Refusal):
                outcomes.active_profile("write", *dataclasses.astuple(pooled))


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
            for fields in ({}, dict(authority=(1, "ab")), dict(validity="observation")):
                with self.subTest(outcome=outcome, fields=fields), self.assertRaises(ValueError):
                    self.envelope(outcome, **fields)
            kept = self.envelope(outcome, authority=(1, "ab"), validity="observation")
            self.assertEqual(((1, "ab"), "observation"), (kept.authority, kept.validity))

    def test_another_outcome_carries_neither(self):
        for fields in (dict(authority=(1, "ab"), validity="observation"), dict(authority=(1, "ab")),
                       dict(validity="observation")):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                self.envelope("BEHIND", **fields)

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
