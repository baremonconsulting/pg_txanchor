"""A protected application read that is recorded without an expected outcome (TXA-59).

read_case() of the application profile requires the outcome that its caller expects and
then writes a verdict for the case.  A run that measures what the client answers has no
expectation: the read is recorded, and the audit of that run decides what it shows.
These tests need no server.
"""

import contextlib
import sys
import unittest
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
sys.path.insert(0, str(ROOT / "lab"))

from test_txa27_overload import load_driver  # noqa: E402  (the psycopg2 stand-in loader)

from lineage import Authority, History, ancestry_digest  # noqa: E402

profile = load_driver("verify_application_profile")

TOKEN = "TXA1:v2:exact:7400000000000000059:5:1:761:0/3001048:0/3001070:820000000001000000:{}:{}"


def token(request):
    return TOKEN.format(ancestry_digest(()), request)


# The backend that the cycle had leased, as the client names it and as the evidence keeps it.
HOME = SimpleNamespace(pid=4242)


@dataclass(frozen=True)
class Answer:
    outcome: str
    rows: tuple | None = None
    revision: tuple | None = None
    validity: object = None

    @property
    def envelope(self):
        return SimpleNamespace(reason=None, core=self.outcome, in_time=True, binding="issuing-lineage", state=None,
                               warnings=(), incarnation=HOME)


class Evidence:
    def __init__(self):
        self.saved, self.cases = {}, []

    def save(self, name, row):
        self.saved.setdefault(name, []).append(row)

    def status(self, case, **fields):
        self.cases.append(dict(case=case, **fields))


class Node:
    """A node whose connection is the node itself."""

    def __init__(self, name, port=27001):
        self.name, self.port, self.data = name, port, Path("/nonexistent") / name

    def connection(self):
        return contextlib.nullcontext(self)

    def __repr__(self):
        return self.name


class ReadCaseTests(unittest.TestCase):
    """read_case() records a read that has no expected outcome and leaves its verdict to an audit."""

    def read(self, answer, *expected):
        evidence = self.evidence = Evidence()
        session = SimpleNamespace(
            _session=SimpleNamespace(handler=None, trace=[dict(phase="before_history", stage="initial")],
                                     _identity=(1, 5, 4242, None, True),
                                     _connection=SimpleNamespace(info=SimpleNamespace(transaction_status=0))),
            read=lambda dependency, key, **options: answer)
        policy = SimpleNamespace(authority_file=SimpleNamespace(load=lambda: SimpleNamespace(revision=(1, 2, "ab"))))
        fixture = SimpleNamespace(
            evidence=evidence,
            authority=lambda writer, readers: Authority(7, 5, History(1), frozenset()),
            prior_writes=lambda key, value: (10, [dict(token=value, request="dependency")]),
            app_client=SimpleNamespace(open=lambda label: contextlib.nullcontext(session), _reader=policy))
        dependency = SimpleNamespace(token=token("dependency"))
        with mock.patch.object(profile, "sample", lambda node: dict(endpoint=node.port)):
            row = profile.read_case(fixture, Node("writer"), Node("reader"), "case", dependency, 7, *expected)
        return row, evidence

    def test_without_an_expectation_a_released_read_is_recorded(self):
        row, evidence = self.read(Answer("SATISFIED", ((7, 1),)), None)
        self.assertEqual((row["outcome"], row["expected"], row["rows"]), ("SATISFIED", None, ((7, 1),)))
        # The audit compares the outcome with the one that the cycle had before the workload's own check,
        # and the backend of the cycle with the one that the case saw.
        self.assertEqual((row["core"], row["in_time"], row["binding"]), ("SATISFIED", True, "issuing-lineage"))
        self.assertEqual((row["incarnation"], row["backend"]), (HOME, 4242))
        self.assertEqual(evidence.saved["app-reads"], [row])

    def test_without_an_expectation_a_refusal_is_recorded(self):
        row, evidence = self.read(Answer("AUTHORITY_UNKNOWN"), None)
        self.assertEqual((row["outcome"], row["expected"], row["rows"]), ("AUTHORITY_UNKNOWN", None, None))
        self.assertEqual(evidence.saved["app-reads"], [row])

    def test_without_an_expectation_the_run_gives_the_case_no_verdict(self):
        # A PASS row would claim a verdict that only the audit of the recorded outcome can give.
        for answer in (Answer("SATISFIED", ((7, 1),)), Answer("DIVERGED")):
            self.assertEqual(self.read(answer, None)[1].cases, [])

    def test_a_refusal_that_released_rows_fails_without_an_expectation_too(self):
        with self.assertRaisesRegex(RuntimeError, "case: refusal released data"):
            self.read(Answer("AUTHORITY_UNKNOWN", ((7, 1),)), None)
        # The read is kept as evidence of the failure.
        self.assertEqual([row["outcome"] for row in self.evidence.saved["app-reads"]], ["AUTHORITY_UNKNOWN"])

    def test_an_expected_outcome_is_still_required(self):
        with self.assertRaisesRegex(RuntimeError, "case: expected SATISFIED, got DIVERGED"):
            self.read(Answer("DIVERGED"))
        with self.assertRaisesRegex(RuntimeError, "case: expected DIVERGED, got SATISFIED"):
            self.read(Answer("SATISFIED", ((7, 1),)), "DIVERGED")

    def test_an_expected_outcome_still_gives_the_case_its_verdict(self):
        row, evidence = self.read(Answer("SATISFIED", ((7, 1),)))
        self.assertEqual((row["expected"], evidence.cases), ("SATISFIED", [dict(case="case", outcome="SATISFIED")]))
        row, evidence = self.read(Answer("DIVERGED"), "DIVERGED")
        self.assertEqual((row["expected"], evidence.cases), ("DIVERGED", [dict(case="case", outcome="DIVERGED")]))


if __name__ == "__main__":
    unittest.main()
