"""The binding of a dependency to its issuing lineage (TXA-59).

The operator's declaration supplies one lineage incarnation for every timeline of the
designated history.  The capturing client records the incarnation of the writer's timeline
with the dependency and does not start a write without one.  These tests cover the
declaration, the capture cycle, the application session and the fixture that plays the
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

from direct_authority import AuthorityFile, Refusal  # noqa: E402
from lineage import Authority, History  # noqa: E402
from test_txa28_timeout_diagnostics import load  # noqa: E402  (the psycopg2 stand-in loader)
from test_txa57_deadline import (  # noqa: E402
    ANCHOR, POLICY, TOKEN, ScriptConnection, build_session, capture_answers, client,
)

profile, fixtures, protocol = load("application_profile", "application_fixture", "direct_fixture")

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
    """The capture cycle of the client, against scripted answers of a writer."""

    def writer(self, lineage):
        connection = ScriptConnection(capture_answers())
        session = build_session(self, connection, writer=True)
        policy = types.SimpleNamespace(authority=POLICY.authority, revision=POLICY.revision, lineage=lineage)
        session._policy = lambda: policy
        anchor = types.SimpleNamespace(request=ANCHOR.request, xid=ANCHOR.xid, system=ANCHOR.system,
                                       database=ANCHOR.database, timeline=ANCHOR.timeline, ancestry="anc",
                                       token=TOKEN)
        for name, value in (("parse_exact_token", lambda token: anchor), ("ancestry_digest", lambda forks: "anc")):
            patcher = mock.patch.object(client, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        return session, connection

    def test_the_incarnation_of_the_writers_timeline_is_recorded_with_the_token(self):
        session, connection = self.writer({ANCHOR.timeline: SECOND, ANCHOR.timeline + 1: THIRD})
        result = session._capture_cycle(ANCHOR.request, lambda: None, bind_lineage=True)
        self.assertEqual(result, client.CaptureResult("EXACT", TOKEN, lineage=SECOND))
        self.assertIn("COMMIT", connection.statements())

    def test_the_incarnation_is_the_one_of_the_load_that_the_cycle_holds(self):
        # From its second load on the provider supplies another incarnation, under the same revision.
        session, _ = self.writer({})
        supplied = []

        def load():
            supplied.append(THIRD if supplied else SECOND)
            return types.SimpleNamespace(authority=POLICY.authority, revision=POLICY.revision,
                                         lineage={ANCHOR.timeline: supplied[-1]})

        session._policy, session._authority_file = load, types.SimpleNamespace(load=load)
        # The session's own check of the revision, which loads the declaration again.
        del session._same_policy
        result = session._capture_cycle(ANCHOR.request, lambda: None, bind_lineage=True)
        self.assertEqual(result, client.CaptureResult("EXACT", TOKEN, lineage=SECOND))
        self.assertEqual((supplied[0], set(supplied[1:])), (SECOND, {THIRD}))

    def test_without_an_incarnation_for_its_timeline_the_write_does_not_start(self):
        for lineage in ({}, {ANCHOR.timeline + 1: THIRD}):
            with self.subTest(lineage=lineage):
                session, connection = self.writer(lineage)
                result = session._capture_cycle(ANCHOR.request, lambda: None, bind_lineage=True)
                self.assertEqual(result, client.CaptureResult("AUTHORITY_UNKNOWN"))
                self.assertEqual(connection.statements(), [])
                self.assertFalse(connection.closed)

    def test_a_capture_that_binds_nothing_asks_for_no_incarnation(self):
        # The receipt workload: its declaration need not supply incarnations.
        session, _ = self.writer({})
        del session._policy().lineage
        self.assertEqual(session._capture_cycle(ANCHOR.request, lambda: None),
                         client.CaptureResult("EXACT", TOKEN, lineage=None))

    def test_the_receipt_read_presents_no_binding(self):
        session = client.DirectSession.__new__(client.DirectSession)
        session._writer, session._lease = False, mock.MagicMock()
        session._guard = mock.MagicMock()
        session._read_cycle = mock.Mock(return_value=client._ReadCycle("BEHIND"))
        self.assertEqual(session.protected_read(ANCHOR.request, TOKEN).outcome, "BEHIND")
        self.assertNotIn("issuing_lineage", session._read_cycle.call_args.kwargs)


class ApplicationSessionTests(unittest.TestCase):
    def session(self, writer):
        inner, issuer = mock.Mock(), object()
        application = profile._ApplicationSession(inner, issuer, writer)
        application._negotiate = mock.Mock()
        return application, inner, issuer

    def test_a_capture_binds_the_dependency_to_the_incarnation_of_its_cycle(self):
        application, inner, issuer = self.session(True)
        inner._capture_cycle.return_value = types.SimpleNamespace(outcome="EXACT", token=TOKEN, lineage=SECOND)
        result = application.capture("request", "insert", 1, 2)
        self.assertEqual(result.dependency, profile._Dependency(TOKEN, issuer, SECOND))
        self.assertIs(inner._capture_cycle.call_args.kwargs["bind_lineage"], True)

    def test_a_read_presents_the_recorded_incarnation_to_the_cycle(self):
        application, inner, issuer = self.session(False)
        inner._read_cycle.return_value = types.SimpleNamespace(outcome="BEHIND", revision=None, observation=None)
        self.assertEqual(application.read(profile._Dependency(TOKEN, issuer, SECOND), 1).outcome, "BEHIND")
        self.assertEqual(inner._read_cycle.call_args.kwargs["issuing_lineage"], SECOND)

    def test_a_dependency_without_its_binding_is_refused_before_the_session_is_used(self):
        application, inner, issuer = self.session(False)
        for lineage in (None, 7, b"a1" * 16):
            with self.subTest(lineage=lineage):
                self.assertEqual(application.read(profile._Dependency(TOKEN, issuer, lineage), 1),
                                 profile.ApplicationRead("INVALID_TOKEN"))
        self.assertEqual(inner.mock_calls, [])
        application._negotiate.assert_not_called()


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
