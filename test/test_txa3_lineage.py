"""Regression cases for the TXA-03 pure oracle interface."""

import unittest
from dataclasses import replace

from lab.lineage import (
    HISTORY_LIMIT, Anchor, Authority, History, HistoryError, Observation, Point,
    baselines, coverage, parse_history, release, token_fields_only,
)


class LineageProbeTests(unittest.TestCase):
    def setUp(self):
        self.authority = Authority(123, 5, parse_history(3, b"1\t0/100\n2\t0/200\n"),
                                   frozenset({5432}))
        self.target = Observation(5432, 123, 5, self.authority.history,
                                  Point(0x250, 3), Point(0x250, 3), 3, True, 72)
        self.anchor = Anchor(123, 5, History(1), 0xD0, 0x100, "req", 42, "fixture")

    def test_exact_record_must_fit_the_entire_inherited_interval(self):
        self.assertEqual("COVERED", coverage(self.authority, self.target, self.anchor))
        self.assertEqual("DIVERGED", coverage(self.authority, self.target,
                                              replace(self.anchor, end=0x108)))
        self.assertEqual("INVALID_TOKEN", coverage(self.authority, self.target,
                                                   replace(self.anchor, start=0x100)))

    def test_conservative_watermark_outside_prefix(self):
        mark = replace(self.anchor, end=0x108, watermark=True)
        self.assertEqual("NOT_COVERED", coverage(self.authority, self.target, mark))

    def test_old_standby_started_past_fork_before_completed(self):
        early = replace(self.target, completed=Point(0x100, 1),
                        started=Point(0x100, 1), history=History(1))
        late = replace(early, started=Point(0x110, 1))
        self.assertEqual("COVERED", coverage(self.authority, early, self.anchor))
        self.assertEqual("TOPOLOGY_CHANGED", release(self.authority, early, late, self.anchor))

    def test_unknown_route_and_conflicting_ancestry(self):
        route = replace(self.target, endpoint=5433)
        conflict = replace(self.target, history=parse_history(3, b"1\t0/108\n2\t0/200\n"))
        self.assertEqual("AUTHORITY_UNKNOWN", coverage(self.authority, route, self.anchor))
        self.assertEqual("HISTORY_UNKNOWN", coverage(self.authority, conflict, self.anchor))

    def test_exact_anchor_from_another_branch_with_the_same_timeline(self):
        authority = replace(self.authority, history=History(2, ((1, 0x100),)))
        eligible = replace(self.target, history=authority.history, receiver_tli=2,
                           completed=Point(0x190, 2), started=Point(0x190, 2))
        forked = replace(self.anchor, origin=History(2, ((1, 0x108),)), start=0x160, end=0x180)
        behind = replace(eligible, completed=Point(0x170, 2), started=Point(0x170, 2))

        self.assertEqual("HISTORY_UNKNOWN", coverage(authority, eligible, forked))
        self.assertTrue(baselines(eligible, forked)["numeric"])
        self.assertTrue(baselines(eligible, forked)["strict_tli"])
        self.assertEqual("BEHIND", token_fields_only(authority, behind, behind, forked))
        self.assertEqual("SATISFIED", token_fields_only(authority, eligible, eligible, forked))

    def test_history_rejects_missing_root_unordered_and_oversize(self):
        for raw in (b"2\t0/100\n", b"2\t0/100\n1\t0/200\n",
                    b"1\t0/200\n2\t0/100\n", b"1\tbogus\n", b"#" * (HISTORY_LIMIT + 1)):
            with self.subTest(length=len(raw)), self.assertRaises(HistoryError):
                parse_history(3, raw)


if __name__ == "__main__":
    unittest.main()
