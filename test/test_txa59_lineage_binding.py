"""The binding of a dependency to its issuing lineage (TXA-59).

The operator's declaration supplies one lineage incarnation for every timeline of the
designated history.  The capturing client records the incarnation of the writer's timeline
with the dependency and does not start a write without one.  These tests cover the
declaration, the write cycle, the application session and the fixture that plays the
operator.  They need no server.
"""

import json
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
sys.path.insert(0, str(ROOT / "lab"))

import scripted_backend as sb  # noqa: E402

AuthorityFile, Refusal = sb.declared.AuthorityFile, sb.Refusal
Authority, History = sb.lineage.Authority, sb.lineage.History
fixtures, protocol = sb.application_fixture, sb.traced

ISSUER = object()
SYSTEM, FORK = 7400000000000000059, 0x3000070
FIRST, SECOND, THIRD = "a1" * 16, "b2" * 16, "c3" * 16


class DeclarationTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        os.chmod(directory.name, 0o700)
        self.path = Path(directory.name) / "authority.json"

    def load(self, **changes):
        endpoints = {label: dict(route="direct", host=f"{label}.invalid", address="127.0.0.1", port=27001, ca="/ca")
                     for label in ("designated", "reader")}
        document = dict(format=1, database="postgres", system=SYSTEM, database_oid=5, timeline=2,
                        history="1\t0/3000070\tno recovery target specified\n", writer="designated",
                        readers=["reader"], endpoints=endpoints)
        document.update(changes)
        self.path.write_text(json.dumps(document))
        self.path.chmod(0o600)
        return AuthorityFile(self.path, operator_uid=os.getuid()).load()

    def test_a_declaration_without_incarnations_supplies_none(self):
        self.assertEqual(dict(self.load().lineage), {})

    def test_incarnations_are_supplied_by_timeline_of_the_declared_history(self):
        self.assertEqual(dict(self.load(lineage={"1": FIRST, "2": SECOND}).lineage), {1: FIRST, 2: SECOND})
        self.assertEqual(dict(self.load(lineage={"2": "0123456789abcdef01234567"}).lineage),
                         {2: "0123456789abcdef01234567"})
        with self.assertRaises(TypeError):
            self.load(lineage={"2": SECOND}).lineage[1] = FIRST

    def test_a_malformed_incarnation_refuses_the_declaration(self):
        malformed = dict(
            not_an_object=[SECOND], foreign_timeline={"3": SECOND}, padded_timeline={"02": SECOND},
            no_timeline={"second": SECOND}, fewer_than_96_bits={"2": "0123456789abcdef0123456"},
            upper_case={"2": SECOND.upper()}, not_hexadecimal={"2": "g" * 32}, a_number={"2": 2 ** 100},
            nothing={"2": None}, too_long={"2": "ab" * 33}, repeated={"1": FIRST, "2": FIRST})
        for name, lineage in malformed.items():
            with self.subTest(name), self.assertRaises(Refusal) as refused:
                self.load(lineage=lineage)
            self.assertEqual(refused.exception.outcome, "AUTHORITY_UNKNOWN")


class CaptureCycleTests(unittest.TestCase):
    """The write cycle of the client, against the scripted answers of a writer."""

    def writer(self, issued):
        backend, declarations = sb.Backend(writer=True), sb.Declarations(issued=issued)
        session, direct = sb.opened(self, backend, declarations=declarations)
        backend.statements()
        return sb.application._ApplicationSession(direct, session, ISSUER), backend, declarations

    def capture(self, facade):
        return facade.capture("request", "insert", sb.KEY, 7)

    def test_the_incarnation_of_the_writers_timeline_is_recorded_with_the_token(self):
        facade, backend, _ = self.writer({2: SECOND, 1: THIRD})
        result = self.capture(facade)
        self.assertEqual((result.outcome, result.dependency),
                         ("EXACT", sb.application._Dependency(sb.exact_token("request"), ISSUER, SECOND)))
        self.assertIn("COMMIT", backend.statements())

    def test_the_incarnation_is_the_one_of_the_load_that_the_cycle_holds(self):
        # From its second load on the provider supplies another incarnation, under the same revision.
        facade, _, declarations = self.writer({2: SECOND})
        supplied, load = [], declarations.load

        def later():
            declaration = load()
            supplied.append(declaration.lineage[2])
            declarations.issued = {2: THIRD}
            return declaration

        declarations.load = later
        result = self.capture(facade)
        self.assertEqual((result.outcome, result.dependency.lineage), ("EXACT", SECOND))
        self.assertEqual((supplied[0], set(supplied[1:])), (SECOND, {THIRD}))

    def test_without_an_incarnation_for_its_timeline_the_write_does_not_start(self):
        for issued in ({}, {1: THIRD}):
            with self.subTest(issued=issued):
                facade, backend, _ = self.writer(issued)
                result = self.capture(facade)
                self.assertEqual((result.outcome, result.state, result.dependency),
                                 ("AUTHORITY_UNKNOWN", "NOT_STARTED", None))
                self.assertEqual((backend.statements(), backend.closed), ([], 0))

    def test_a_capture_that_binds_nothing_needs_no_incarnation(self):
        # The receipt workload: its declaration need not supply incarnations.
        facade, _, _ = self.writer({})
        result = facade._session.capture("request", "op")
        self.assertEqual((result.outcome, result.token, result.lineage), ("EXACT", sb.exact_token("request"), None))

    def test_a_receipt_read_compares_the_lineage_only_when_the_token_comes_with_one(self):
        for lineage, compared in ((None, []), (sb.LINEAGE[2], [True]), (sb.SIBLING, [False])):
            with self.subTest(lineage=lineage):
                session, _ = sb.opened(self, sb.Backend())
                result = session.protected_read("dependency", sb.exact_token("dependency"), lineage=lineage)
                self.assertEqual(result.outcome, "AUTHORITY_UNKNOWN" if compared == [False] else "SATISFIED")
                self.assertEqual(result.envelope.binding, "issuing-lineage" if compared else "none")
                self.assertEqual([event["matched"] for event in session.trace if event["phase"] == "issuing_lineage"],
                                 compared)


class ApplicationSessionTests(unittest.TestCase):
    def test_a_dependency_without_its_binding_is_refused_before_the_session_is_used(self):
        backend = sb.Backend()
        session, direct = sb.opened(self, backend)
        backend.statements()
        facade = sb.application._ApplicationSession(direct, session, ISSUER)
        for lineage in (None, 7, b"a1" * 16):
            with self.subTest(lineage=lineage):
                result = facade.read(sb.application._Dependency(sb.exact_token("dependency"), ISSUER, lineage), 1)
                self.assertEqual((result.outcome, result.rows), ("INVALID_TOKEN", None))
        self.assertEqual((backend.statements(), session.trace), ([], []))


class Operator(fixtures.ApplicationFixture):
    """The declarations of the application fixture, without its servers."""

    def __init__(self, directory):
        self.path = Path(directory)
        self.tls, self.operator = self.path / "tls", self.path / "operator"
        self.operator.mkdir(mode=0o700)
        self.document = self.operator / "authority.json"
        self.incarnations = {}


class ProviderTests(unittest.TestCase):
    """The fixture as topology provider: which incarnation each declaration carries."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.fixture = Operator(directory.name)

    def declare(self, writer, history, readers=()):
        """Declare a writer as the fixture does; return the incarnations that the client is given."""
        def node(name, port):
            data = self.fixture.path / name
            (data / "pg_wal").mkdir(parents=True, exist_ok=True)
            if history.tli > 1:
                entries = "".join(f"{parent}\t0/{stop:X}\tno recovery target specified\n"
                                  for parent, stop in history.forks)
                (data / "pg_wal" / f"{history.tli:08X}.history").write_text(entries)
            return types.SimpleNamespace(name=name, port=port, data=data, db="postgres")

        nodes = [node(name, 27001 + index) for index, name in enumerate((writer, *readers))]
        authority = Authority(SYSTEM, 5, history, frozenset(readers))
        document = self.fixture.declare(authority, nodes[0], nodes[1:])
        loaded = AuthorityFile(self.fixture.document, operator_uid=os.getuid()).load()
        self.assertEqual({str(timeline): value for timeline, value in loaded.lineage.items()}, document["lineage"])
        self.assertEqual((loaded.writer, loaded.authority), (writer, authority))
        return dict(loaded.lineage)

    def test_a_branch_receives_a_generated_incarnation_when_it_is_first_designated(self):
        with mock.patch.object(fixtures.secrets, "token_hex", side_effect=[FIRST]) as generated:
            self.assertEqual(self.declare("original", History(1)), {1: FIRST})
        generated.assert_called_once_with(16)

    def test_later_declarations_of_a_branch_repeat_its_incarnation(self):
        first = self.declare("original", History(1))
        self.assertEqual(self.declare("original", History(1), readers=("reader",)), first)
        self.assertEqual(len(first[1]), 32)

    def test_a_promoted_writer_keeps_the_inherited_timeline_and_receives_its_own(self):
        parent = self.declare("original", History(1))
        promoted = self.declare("designated", History(2, ((1, FORK),)))
        self.assertEqual(promoted[1], parent[1])
        self.assertNotEqual(promoted[2], parent[1])
        self.assertEqual(self.declare("designated", History(2, ((1, FORK),)), readers=("reader",)), promoted)

    def test_two_promotions_to_one_timeline_are_two_branches(self):
        parent = self.declare("original", History(1))
        designated = self.declare("designated", History(2, ((1, FORK),)))
        other = self.declare("other-branch", History(2, ((1, FORK),)))
        self.assertEqual((designated[1], other[1]), (parent[1], parent[1]))
        self.assertNotEqual(designated[2], other[2])
        # Each keeps its own when the designation moves back and forth.
        self.assertEqual(self.declare("designated", History(2, ((1, FORK),))), designated)
        self.assertEqual(self.declare("other-branch", History(2, ((1, FORK),))), other)

    def test_a_writer_restored_on_its_timeline_is_a_new_branch(self):
        before = self.declare("designated", History(1))
        self.assertNotEqual(self.declare("restored", History(1)), before)

    def test_the_first_declaration_of_a_promoted_writer_generates_every_timeline(self):
        lineage = self.declare("designated", History(2, ((1, FORK),)))
        self.assertEqual(sorted(lineage), [1, 2])
        self.assertNotEqual(lineage[1], lineage[2])

    def test_a_scenario_may_break_the_rule_for_a_branch_before_it_is_designated(self):
        designated = self.declare("designated", History(1))
        self.fixture.incarnations["restored", 1] = designated[1]
        self.assertEqual(self.declare("restored", History(1)), designated)

    def test_the_protocol_fixture_declares_no_incarnations_of_its_own(self):
        writer = types.SimpleNamespace(name="writer", port=27001, data=self.fixture.path / "writer", db="postgres")
        document = protocol.ProtocolFixture.declare(self.fixture, Authority(SYSTEM, 5, History(1), frozenset()),
                                                    writer, [])
        self.assertNotIn("lineage", document)
        self.assertEqual(dict(AuthorityFile(self.fixture.document, operator_uid=os.getuid()).load().lineage), {})


if __name__ == "__main__":
    unittest.main()
