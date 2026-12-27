"""The trace of the client's read cycle as the issuing-lineage audit reads it (TXA-59).

The audit names the check that decided a read from the phases that the client traced.
These tests run the client's own read cycle of the application profile against scripted
server answers, keep its trace as the fixture does and give it to the audit, so that the
cycle and the audit's reading of it cannot drift apart unnoticed.  They need no server.
"""

import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import MappingProxyType, SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
sys.path.insert(0, str(ROOT / "lab"))

import audit_issuing_lineage as audit  # noqa: E402
from lineage import Authority, History, ancestry_digest  # noqa: E402
from test_txa28_timeout_diagnostics import load, negotiation_answer  # noqa: E402  (the stand-in loader)

traced, profile, direct, declared, negotiation = load("direct_fixture", "application_profile", "direct_client",
                                                      "direct_authority", "negotiation")
# The statements with which a session opens: the contract negotiation, then the identity of the backend.
OPENING = [negotiation.NEGOTIATE_SQL, direct.IDENTITY_SQL]

SYSTEM, DATABASE, BACKEND, KEY = 7400000000000000059, 5, 4242, 4711
FORK = 0x3000070
START, END = FORK + 0x1048, FORK + 0x1070
STARTED = datetime(2026, 12, 26, 18, 0, 0, tzinfo=timezone.utc)
REPLAYED = END + 0x100


def sql_error(code):
    # psycopg2.Error.pgcode is read-only; a subclass supplies the code.
    return type("ScriptedError", (direct.psycopg2.Error,), {"pgcode": code})("scripted")


def lsn_text(value):
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"


def history_text(fork):
    return f"1\t{lsn_text(fork)}\tno recovery target specified\n"


def exact_token(request, *, system=SYSTEM, database=DATABASE, timeline=2, forks=((1, FORK),)):
    return (f"TXA1:v2:exact:{system}:{database}:{timeline}:761:{lsn_text(START)}:{lsn_text(END)}:"
            f"820000000001000000:{ancestry_digest(forks)}:{request}")


TOKEN = exact_token("dependency")
# A commit of the parent timeline beyond the point at which the declared history left it.
LOST = exact_token("lost", timeline=1, forks=())
AUTHORITY = Authority(SYSTEM, DATABASE, History(2, ((1, FORK),)), frozenset({"reader"}))
# The lineage incarnations of the declared history, and the one of another branch on timeline 2.
INCARNATIONS = {1: "a1" * 16, 2: "b2" * 16}
SIBLING = "c3" * 16


class Declarations:
    """The operator's file: the declaration in force, which a test replaces or withdraws."""

    def __init__(self, authority=AUTHORITY, lineage=INCARNATIONS):
        self.generation, self.authority, self.unreadable = 1, authority, False
        self.lineage = dict(lineage)

    def revision(self):
        return 64768, 131, 640, self.generation, self.generation, "ab" * 32

    def load(self):
        if self.unreadable:
            raise declared.Refusal("AUTHORITY_UNKNOWN")
        endpoints = {label: declared.Endpoint(label, "direct", f"{label}.invalid", "127.0.0.1", 27001, Path("/ca"),
                                              None) for label in ("designated", "reader")}
        return declared.Declaration("designated", "postgres", self.authority, MappingProxyType(endpoints),
                                    self.revision(), MappingProxyType(dict(self.lineage)))

    def replace(self, lineage=None):
        self.generation += 1
        if lineage is not None:
            self.lineage = dict(lineage)

    def withdraw(self):
        self.unreadable = True


class Unsteady(Declarations):
    """A provider whose answer changes under one revision.

    The load that a read cycle holds is answered with the declaration in force,
    every later load with other incarnations.
    """

    def __init__(self, later):
        super().__init__()
        self.later, self.loads = dict(later), None

    def negotiated(self):
        """The next load is the one of the read cycle."""
        self.loads = 0

    def load(self):
        if self.loads is not None:
            self.loads += 1
            if self.loads > 1:
                self.lineage = dict(self.later)
        return super().load()


class Server:
    """One reader backend.  Its answers follow a script; a statement may fail with an SQLSTATE."""

    def __init__(self, validations, *, wait="success", fork=FORK, rows=((KEY, 7),), profile_name=None,
                 failing=None, payload=None, negotiated=None):
        self.validations, self.wait, self.fork, self.rows = list(validations), wait, fork, rows
        self.profile, self.failing, self.payload = profile_name or profile.PROFILE, failing or {}, payload
        # Called when the read has negotiated its profile: its cycle begins with the next statement.
        self.negotiated = negotiated
        self.backend = BACKEND
        self.file = tempfile.TemporaryFile()
        self.info = SimpleNamespace(ssl_in_use=True, transaction_status=0)
        self.autocommit, self.closed = False, False
        self.statements, self.trace = [], None

    def fileno(self):
        return self.file.fileno()

    def get_backend_pid(self):
        return BACKEND

    def close(self):
        self.closed = True

    def cursor(self):
        return Cursor(self)

    def identity(self):
        return str(SYSTEM), DATABASE, self.backend, STARTED, True

    def answer(self, sql):
        self.statements.append(sql)
        code = self.failing.get(sql)
        if code is not None:
            raise sql_error(code)
        if sql == negotiation.NEGOTIATE_SQL:
            return negotiation_answer(SYSTEM, DATABASE, self.backend, STARTED)
        if sql == direct.IDENTITY_SQL:
            return self.identity()
        if sql == profile.PROFILE_SQL:
            if self.negotiated is not None:
                self.negotiated()
            return self.profile, True, False, False, False, False, True, False, False, False
        if sql == direct.VALIDATION_SQL:
            outcome, replayed = self.validations.pop(0)
            return (*self.identity(), outcome, lsn_text(replayed), 2, lsn_text(replayed), 2, 2,
                    history_text(self.fork))
        if sql == direct.WAIT_SQL:
            return (self.wait,)
        if sql == profile.APPLICATION_SQL:
            payload = json.dumps([list(row) for row in self.rows]) if self.payload is None else self.payload
            return "760:760:", STARTED, len(self.rows), payload
        return None


class Cursor:
    def __init__(self, server):
        self.server, self.row = server, None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    @property
    def description(self):
        return None if self.row is None else [("column",)]

    def execute(self, sql, params=None):
        self.row = self.server.answer(sql)

    def fetchone(self):
        return self.row


def read(server, *, wait_ms=None, declarations=None, opened=None, at=None, then=None, issuer=None,
         token=TOKEN, lineage=INCARNATIONS[2]):
    """Read one dependency through the application profile; return the result and what the audit names.

    A test changes the server or the declaration when the session has been opened, or when
    the cycle traces one phase.  The trace is left with the server.
    """
    declarations = declarations or Declarations()
    first = declarations.load()
    try:
        session = traced.TracedSession(declarations, server, first.endpoint("reader"), first, False)
        if opened is not None:
            opened(server, declarations)
        if at is not None:
            def handler(session, phase, details):
                if at in (phase, (phase, details.get("stage"))):
                    then(server, declarations)
            session.handler = handler
        owner = object()
        application = profile._ApplicationSession(session, owner, False)
        result = application.read(profile._Dependency(token, issuer or owner, lineage), KEY, wait_ms=wait_ms)
    finally:
        server.file.close()
    # The fixture keeps the trace as JSON.
    events = server.trace = json.loads(json.dumps(session.trace, default=str))
    recorded = dict(case="read", outcome=result.outcome, events=events, token=token, wait_ms=wait_ms,
                    policy_before=list(first.revision), policy_after=list(declarations.revision()))
    return result, audit.deciding_check(recorded, declarations.authority)


def replace(server, declarations):
    declarations.replace()


def withdraw(server, declarations):
    declarations.withdraw()


COVERED, BEHIND = ("COVERED", REPLAYED), ("BEHIND", END - 8)


class ReleasedReadTests(unittest.TestCase):
    def test_a_read_that_finds_replay_past_the_dependency(self):
        result, decided = read(Server([COVERED, COVERED]))
        self.assertEqual((result.outcome, result.rows), ("SATISFIED", ((KEY, 7),)))
        self.assertEqual(decided, dict(check="none", stage=None, client="COVERED",
                                       server=dict(initial="COVERED", release="COVERED")))

    def test_a_read_that_waits_for_replay(self):
        result, decided = read(Server([BEHIND, COVERED, COVERED]), wait_ms=1000)
        self.assertEqual(result.outcome, "SATISFIED")
        self.assertEqual(decided, dict(check="none", stage=None, client="BEHIND",
                                       server=dict(initial="BEHIND", after_wait="COVERED", release="COVERED")))


class Refusals:
    def refused(self, outcome, check, stage, server, **options):
        result, decided = read(server, **options)
        self.assertEqual((result.outcome, result.rows), (outcome, None))
        self.assertEqual((decided["check"], decided["stage"]), (check, stage), decided)
        return decided


class RefusedReadTests(Refusals, unittest.TestCase):
    """Each refusal of the cycle, produced by the client itself, is named by the audit."""

    def test_refusals_before_the_first_phase(self):
        self.refused("INVALID_TOKEN", "dependency", "admission", Server([]), issuer=object())
        self.refused("UNSUPPORTED", "admission", "admission", Server([], profile_name="another profile"))
        self.refused("HISTORY_UNKNOWN", "session-error", "admission",
                     Server([], failing={profile.PROFILE_SQL: "XX000"}))
        self.refused("AUTHORITY_UNKNOWN", "declaration", "admission", Server([]), opened=withdraw)

    def test_an_observation_that_is_refused(self):
        def other_backend(server, declarations):
            server.backend = BACKEND + 1

        self.refused("TOPOLOGY_CHANGED", "observation", "initial", Server([COVERED]),
                     at=("before_history", "initial"), then=other_backend)
        self.refused("TOPOLOGY_CHANGED", "observation", "release", Server([COVERED, COVERED]),
                     at=("before_history", "release"), then=other_backend)

    def test_a_statement_that_fails(self):
        decided = self.refused("HISTORY_UNKNOWN", "session-error", "before_history",
                               Server([], failing={direct.VALIDATION_SQL: "XX000"}))
        self.assertEqual(decided["sqlstate"], "XX000")
        self.refused("CANCELLED", "session-error", "transaction_open",
                     Server([COVERED], failing={profile.APPLICATION_SQL: "57014"}))
        self.refused("TOPOLOGY_CHANGED", "session-error", "preliminary",
                     Server([BEHIND], failing={direct.WAIT_SQL: "57P01"}), wait_ms=1000)

    def test_the_clients_comparison_of_the_dependency_with_the_declared_history(self):
        # The node replays the declared history; the dependency names another fork point.
        elsewhere = Authority(SYSTEM, DATABASE, History(2, ((1, FORK - 0x1000),)), frozenset({"reader"}))
        decided = self.refused("HISTORY_UNKNOWN", "client-coverage", "initial",
                               Server([COVERED], fork=FORK - 0x1000), declarations=Declarations(elsewhere))
        self.assertTrue(audit.about_lineage(decided, "HISTORY_UNKNOWN"))
        decided = self.refused("BEHIND", "client-coverage", "initial", Server([BEHIND]))
        self.assertFalse(audit.about_lineage(decided, "BEHIND"))

    def test_a_node_whose_own_history_is_not_the_declared_one(self):
        decided = self.refused("HISTORY_UNKNOWN", "node-eligibility", "initial",
                               Server([COVERED], fork=FORK - 0x1000))
        self.assertFalse(audit.about_lineage(decided, "HISTORY_UNKNOWN"))

    def test_the_servers_validation(self):
        for server, stage, script in (("HISTORY_UNKNOWN", "initial", [("HISTORY_UNKNOWN", REPLAYED)]),
                                      ("DIVERGED", "initial", [("DIVERGED", REPLAYED)]),
                                      ("DIVERGED", "release", [COVERED, ("DIVERGED", REPLAYED)])):
            with self.subTest(server=server, stage=stage):
                decided = self.refused("HISTORY_UNKNOWN", "server-validation", stage, Server(script))
                self.assertEqual(decided["server"], server)
                self.assertTrue(audit.about_lineage(decided, "HISTORY_UNKNOWN"))
        decided = self.refused("HISTORY_UNKNOWN", "server-validation", "after_wait",
                               Server([BEHIND, ("HISTORY_UNKNOWN", REPLAYED)]), wait_ms=1000)
        self.assertEqual(decided["server"], "HISTORY_UNKNOWN")
        # A wait is admitted only when the server finds the node behind the dependency as well.
        decided = self.refused("HISTORY_UNKNOWN", "server-validation", "initial",
                               Server([("COVERED", END - 8)]), wait_ms=1000)
        self.assertFalse(audit.about_lineage(decided, "HISTORY_UNKNOWN"))

    def test_the_wait(self):
        self.refused("TIMEOUT", "wait", "wait", Server([BEHIND], wait="timeout"), wait_ms=1000)
        self.refused("TOPOLOGY_CHANGED", "wait", "wait", Server([BEHIND], wait="not in recovery"), wait_ms=1000)
        self.refused("BEHIND", "client-coverage", "after_wait", Server([BEHIND, BEHIND]), wait_ms=1000)

    def test_a_declaration_that_is_replaced_during_the_cycle(self):
        for at, stage, script, wait_ms in (("preliminary", "initial", [BEHIND], 1000),
                                           ("wait_finished", "wait", [BEHIND], 1000),
                                           ("pre_snapshot", "pre_snapshot", [COVERED], None),
                                           ("before_release", "release", [COVERED, COVERED], None)):
            with self.subTest(at=at):
                self.refused("TOPOLOGY_CHANGED", "declaration-revision", stage, Server(script), wait_ms=wait_ms,
                             at=at, then=replace)

    def test_the_snapshot(self):
        self.refused("UNSUPPORTED", "snapshot", "transaction_open", Server([COVERED], rows=((KEY, 7), (KEY, 8))))
        self.refused("HISTORY_UNKNOWN", "snapshot", "transaction_open", Server([COVERED], payload="{"))

    def test_the_clients_check_at_the_release(self):
        decided = self.refused("BEHIND", "client-release", "release", Server([COVERED, ("COVERED", END - 8)]))
        self.assertFalse(audit.about_lineage(decided, "BEHIND"))


class IssuingLineageTests(Refusals, unittest.TestCase):
    """The comparison of the issuing lineage: made by the client, named by the audit."""

    COMPARED = dict(phase="issuing_lineage", timeline=2)

    def test_the_declared_incarnation_passes_before_the_first_observation(self):
        server = Server([COVERED, COVERED])
        result, decided = read(server)
        self.assertEqual((result.outcome, decided["check"]), ("SATISFIED", "none"))
        self.assertEqual(server.trace[:2], [dict(self.COMPARED, matched=True),
                                            dict(phase="before_history", stage="initial")])

    def test_another_incarnation_is_refused_before_a_position_of_the_token_is_used(self):
        for wait_ms in (None, 1000):
            with self.subTest(wait_ms=wait_ms):
                server = Server([COVERED, COVERED])
                decided = self.refused("AUTHORITY_UNKNOWN", "issuing-lineage", "authority", server, lineage=SIBLING,
                                       wait_ms=wait_ms)
                self.assertTrue(audit.about_lineage(decided, "AUTHORITY_UNKNOWN"))
                self.assertEqual(server.trace, [dict(self.COMPARED, matched=False)])
                # The token has not been sent to the server.
                self.assertEqual(server.statements, [*OPENING, profile.PROFILE_SQL])

    def test_a_timeline_for_which_the_declaration_supplies_no_incarnation_is_refused(self):
        server = Server([COVERED, COVERED])
        self.refused("AUTHORITY_UNKNOWN", "issuing-lineage", "authority", server,
                     declarations=Declarations(lineage={1: INCARNATIONS[1]}))
        self.assertEqual(server.trace, [dict(self.COMPARED, matched=False)])

    def test_the_incarnation_of_another_timeline_of_the_history_does_not_pass(self):
        self.refused("AUTHORITY_UNKNOWN", "issuing-lineage", "authority", Server([COVERED, COVERED]),
                     lineage=INCARNATIONS[1])

    def test_a_dependency_without_its_binding_is_refused_as_no_dependency(self):
        server = Server([COVERED, COVERED])
        self.refused("INVALID_TOKEN", "dependency", "admission", server, lineage=None)
        # The read sent nothing: the statements are the opening of the session.
        self.assertEqual((server.trace, server.statements), ([], OPENING))

    def test_divergence_is_reported_only_for_a_dependency_of_the_declared_lineage(self):
        answer = [("DIVERGED", REPLAYED)]
        result, decided = read(Server(answer), token=LOST, lineage=INCARNATIONS[1])
        self.assertEqual((result.outcome, result.rows, decided["check"]), ("DIVERGED", None, "client-coverage"))
        server = Server(answer)
        self.refused("AUTHORITY_UNKNOWN", "issuing-lineage", "authority", server, token=LOST, lineage=SIBLING)
        self.assertEqual(server.trace, [dict(phase="issuing_lineage", timeline=1, matched=False)])

    def test_a_dependency_of_another_deployment_or_database_is_refused_as_such_before_the_comparison(self):
        elsewhere = dict(system=exact_token("elsewhere", system=SYSTEM + 1),
                         database=exact_token("elsewhere", database=DATABASE + 1))
        for field, token in elsewhere.items():
            # With an incarnation that the declaration does not supply, and with the declared one.
            for lineage in (SIBLING, INCARNATIONS[2]):
                with self.subTest(field=field, lineage=lineage):
                    server = Server([COVERED, COVERED])
                    decided = self.refused("CLUSTER_MISMATCH", "dependency-identity", "admission", server,
                                           token=token, lineage=lineage)
                    self.assertFalse(audit.about_lineage(decided, "CLUSTER_MISMATCH"))
                    # Nothing was compared, and the token has not been sent to the server.
                    self.assertEqual((server.trace, server.statements),
                                     ([], [*OPENING, profile.PROFILE_SQL]))

    def test_a_timeline_outside_the_declared_history_is_refused_by_the_comparison(self):
        # The declaration supplies an incarnation only for a timeline of its history.
        outside = exact_token("outside", timeline=3, forks=((1, FORK), (2, END + 0x1000)))
        for lineage in (SIBLING, INCARNATIONS[2]):
            with self.subTest(lineage=lineage):
                server = Server([COVERED, COVERED])
                self.refused("AUTHORITY_UNKNOWN", "issuing-lineage", "authority", server, token=outside,
                             lineage=lineage)
                self.assertEqual(server.trace, [dict(phase="issuing_lineage", timeline=3, matched=False)])
                self.assertEqual(server.statements, [*OPENING, profile.PROFILE_SQL])

    def test_the_comparison_is_made_under_the_declaration_that_the_cycle_holds(self):
        def designate_sibling(server, declarations):
            declarations.replace({1: INCARNATIONS[1], 2: SIBLING})

        # Replaced before the cycle begins: the comparison is made under the new declaration.
        self.refused("AUTHORITY_UNKNOWN", "issuing-lineage", "authority", Server([COVERED, COVERED]),
                     opened=designate_sibling)
        # Replaced after the comparison: the cycle does not go on under another declaration.
        self.refused("TOPOLOGY_CHANGED", "declaration-revision", "pre_snapshot", Server([COVERED, COVERED]),
                     at="issuing_lineage", then=designate_sibling)
        self.refused("TOPOLOGY_CHANGED", "declaration-revision", "initial", Server([BEHIND, COVERED, COVERED]),
                     at="issuing_lineage", then=designate_sibling, wait_ms=1000)

    def test_the_comparison_uses_the_load_that_the_cycle_holds_and_no_later_one(self):
        # From its second load on the provider supplies the sibling's incarnation, under the same revision.
        later = {1: INCARNATIONS[1], 2: SIBLING}
        declarations = Unsteady(later)
        server = Server([COVERED, COVERED], negotiated=declarations.negotiated)
        self.refused("AUTHORITY_UNKNOWN", "issuing-lineage", "authority", server, declarations=declarations,
                     lineage=SIBLING)
        self.assertEqual((server.trace, declarations.loads), ([dict(self.COMPARED, matched=False)], 1))
        self.assertEqual(server.statements, [*OPENING, profile.PROFILE_SQL])
        # The designated dependency is compared with the same load, although the later ones differ.
        declarations = Unsteady(later)
        server = Server([COVERED, COVERED], negotiated=declarations.negotiated)
        read(server, declarations=declarations)
        self.assertEqual(server.trace[0], dict(self.COMPARED, matched=True))
        self.assertGreater(declarations.loads, 1)
        self.assertEqual(declarations.lineage, later)

    def test_a_refusal_after_other_phases_is_not_named_as_the_comparison(self):
        trace = [dict(phase="before_history", stage="initial"), dict(phase="issuing_lineage", timeline=2,
                                                                    matched=False)]
        recorded = dict(outcome="AUTHORITY_UNKNOWN", events=trace, token=TOKEN, wait_ms=None,
                        policy_before=[1], policy_after=[1])
        self.assertEqual(audit.deciding_check(recorded, AUTHORITY)["check"], "unnamed")
        recorded["events"] = [dict(phase="issuing_lineage", timeline=2, matched=True)]
        self.assertEqual(audit.deciding_check(recorded, AUTHORITY)["check"], "unnamed")
        recorded.update(outcome="HISTORY_UNKNOWN", events=trace[1:])
        self.assertEqual(audit.deciding_check(recorded, AUTHORITY)["check"], "unnamed")


if __name__ == "__main__":
    unittest.main()
