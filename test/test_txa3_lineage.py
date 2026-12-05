"""Regression cases for the TXA-03 pure oracle interface."""

import unittest
from dataclasses import replace

from lab.lineage import (
    HISTORY_LIMIT, TOKEN_LIMIT, Authority, History, HistoryError, Observation, Point, TokenError,
    ancestry_digest, baselines, coverage, coverage_token, parse_exact_token, parse_history,
    release, token_fields_only, wal_commit_time_us,
)


class LineageProbeTests(unittest.TestCase):
    def setUp(self):
        self.authority = Authority(123, 5, parse_history(3, b"1\t0/100\n2\t0/200\n"),
                                   frozenset({5432}))
        self.target = Observation(5432, 123, 5, self.authority.history,
                                  Point(0x250, 3), Point(0x250, 3), 3, True, 72)
        self.token = "TXA1:v2:exact:123:5:1:42:0/D0:0/100:15:e3b0c44298fc1c149afbf4c8996fb924:req"
        self.anchor = parse_exact_token(self.token)

    def test_exact_record_must_fit_the_entire_inherited_interval(self):
        self.assertEqual("COVERED", coverage(self.authority, self.target, self.anchor))
        self.assertEqual("DIVERGED", coverage(self.authority, self.target,
                                              replace(self.anchor, end=0x108)))
        self.assertEqual("INVALID_TOKEN", coverage(self.authority, self.target,
                                                   replace(self.anchor, start=0x100)))

    def test_conservative_watermark_outside_prefix(self):
        mark = replace(self.anchor, end=0x108, watermark=True)
        self.assertEqual("NOT_COVERED", coverage(self.authority, self.target, mark))

    def test_release_refuses_when_pre_snapshot_coverage_was_skipped(self):
        self.assertEqual("UNSUPPORTED", release(self.authority, self.target, self.target, self.anchor))

    def test_later_replay_cannot_replace_pre_snapshot_coverage(self):
        early = replace(self.target, completed=Point(0xE0, 1),
                        started=Point(0xE0, 1), history=History(1))
        verdict = coverage(self.authority, early, self.anchor)
        self.assertEqual("BEHIND", verdict)
        self.assertEqual("BEHIND", release(self.authority, early, self.target, self.anchor,
                                          pre_snapshot=verdict))
        self.assertEqual("UNSUPPORTED", release(self.authority, early, self.target, self.anchor,
                                               pre_snapshot="COVERED"))
        self.assertEqual("SATISFIED", release(self.authority, self.target, self.target, self.anchor,
                                             pre_snapshot="COVERED"))

    def test_old_standby_started_past_fork_before_completed(self):
        early = replace(self.target, completed=Point(0x100, 1),
                        started=Point(0x100, 1), history=History(1))
        late = replace(early, started=Point(0x110, 1))
        self.assertEqual("COVERED", coverage(self.authority, early, self.anchor))
        self.assertEqual("TOPOLOGY_CHANGED", release(self.authority, early, late, self.anchor,
                                                    pre_snapshot="COVERED"))

    def test_unknown_route_and_conflicting_ancestry(self):
        route = replace(self.target, endpoint=5433)
        conflict = replace(self.target, history=parse_history(3, b"1\t0/108\n2\t0/200\n"))
        self.assertEqual("AUTHORITY_UNKNOWN", coverage(self.authority, route, self.anchor))
        self.assertEqual("HISTORY_UNKNOWN", coverage(self.authority, conflict, self.anchor))

    def test_exact_anchor_from_another_branch_with_the_same_timeline(self):
        authority = replace(self.authority, history=History(2, ((1, 0x100),)))
        eligible = replace(self.target, history=authority.history, receiver_tli=2,
                           completed=Point(0x190, 2), started=Point(0x190, 2))
        digest = ancestry_digest(((1, 0x108),))
        forked = parse_exact_token(f"TXA1:v2:exact:123:5:2:42:0/160:0/180:15:{digest}:req")
        behind = replace(eligible, completed=Point(0x170, 2), started=Point(0x170, 2))

        self.assertEqual("HISTORY_UNKNOWN", coverage_token(authority, eligible, forked.token))
        self.assertTrue(baselines(eligible, forked)["numeric"])
        self.assertTrue(baselines(eligible, forked)["strict_tli"])
        self.assertEqual("BEHIND", token_fields_only(authority, behind, behind, forked))
        self.assertEqual("SATISFIED", token_fields_only(authority, eligible, eligible, forked))

    def test_exact_token_is_bounded_and_legacy_tokens_have_a_typed_refusal(self):
        self.assertEqual("COVERED", coverage_token(self.authority, self.target, self.token))
        legacy = "TXA1:v1:exact:123:5:1:42:0/100:req"
        self.assertEqual("INVALID_TOKEN", coverage_token(self.authority, self.target, legacy))
        for token in (self.token + "x" * TOKEN_LIMIT, self.token.replace(":0/D0:", ":0/100:"),
                      self.token.replace(":5:1:", ":4294967296:1:"), self.token.replace(":42:", ":2:")):
            with self.subTest(token=token), self.assertRaisesRegex(TokenError, "^INVALID_TOKEN$"):
                parse_exact_token(token)

    def test_wal_commit_time_keeps_epoch_offset_and_microsecond_precision(self):
        self.assertEqual(15, wal_commit_time_us("2000-01-01 01:00:00.000015+01; subxacts: 42"))
        self.assertEqual(123400, wal_commit_time_us("2000-01-01 00:00:00.1234+00"))
        self.assertEqual(-1, wal_commit_time_us("1999-12-31 23:59:59.999999+00"))

    def test_history_rejects_missing_root_unordered_and_oversize(self):
        for raw in (b"2\t0/100\n", b"2\t0/100\n1\t0/200\n",
                    b"1\t0/200\n2\t0/100\n", b"1\tbogus\n", b"#" * (HISTORY_LIMIT + 1)):
            with self.subTest(length=len(raw)), self.assertRaises(HistoryError):
                parse_history(3, raw)


if __name__ == "__main__":
    unittest.main()
