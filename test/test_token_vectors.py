"""The reference client consumes the same fixed vectors as the C checks."""

import importlib.util
import sys
import unittest
from dataclasses import asdict
from pathlib import Path
from threading import Lock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))

from lineage import (Authority, History, Observation, Point, TokenError,
                     coverage, parse_exact_token)
from token_report import report_supported
from verify_token_vectors import load_vectors


class TokenVectorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixture = load_vectors()

    def test_parser(self):
        vectors = self.fixture["tokens"]
        self.assertTrue(vectors)
        self.assertEqual(len(vectors), len({vector["name"] for vector in vectors}))
        # A separate synthetic cluster, used only to check foreign-token refusal.
        authority = Authority(9001, 9002, History(1), frozenset({1}))
        point = Point(1, 1)
        observation = Observation(1, 9001, 9002, authority.history, point, point, 1, True, 1)
        for vector in vectors:
            with self.subTest(vector=vector["name"]):
                token = vector["token"]
                if "bytes" in vector:
                    self.assertEqual(vector["bytes"], len(token.encode("ascii")))
                expected = vector["parsed"]
                if expected is None:
                    with self.assertRaisesRegex(TokenError, "^INVALID_TOKEN$"):
                        parse_exact_token(token)
                    continue
                anchor = parse_exact_token(token)
                self.assertEqual({**expected, "token": token, "watermark": False}, asdict(anchor))
                self.assertEqual(vector["validator"], coverage(authority, observation, anchor))

    @unittest.skipUnless(importlib.util.find_spec("psycopg2"), "psycopg2 is not installed")
    def test_client_rejects_bad_tokens_before_observing_a_server(self):
        from direct_client import DirectSession

        # No connection: all these outcomes must be determined by preflight.
        session = object.__new__(DirectSession)
        session._writer = False
        session._lease = Lock()
        for vector in self.fixture["tokens"]:
            if vector["parsed"] is not None:
                continue
            with self.subTest(vector=vector["name"]):
                result = session.protected_read("vector", vector["token"])
                self.assertEqual(vector["validator"], result.outcome)

    def test_report_capability(self):
        for vector in self.fixture["capabilities"]:
            with self.subTest(vector=vector["name"]):
                self.assertIs(vector["report"], report_supported(vector["advertised"], vector["allowed"]))


if __name__ == "__main__":
    unittest.main()
