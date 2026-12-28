"""The trace of the client's read cycle as the issuing-lineage audit reads it (TXA-59).

The audit names the check that decided a read from the phases that the client traced.
These tests run the client's own read cycle through both of its callers against scripted
server answers, keep its trace as the fixture does and give it to the audit, so that the
cycle and the audit's reading of it cannot drift apart unnoticed.  They need no server.
"""

import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
sys.path.insert(0, str(ROOT / "lab"))

import audit_issuing_lineage as audit  # noqa: E402
import scripted_backend as sb  # noqa: E402
from lineage import Authority, History  # noqa: E402
from scripted_backend import (  # noqa: E402
    BACKEND, BEHIND, COVERED, DATABASE, END, FORK, KEY, LINEAGE, REPLAYED, SIBLING, SYSTEM, Backend, Declarations,
    application, exact_token, receipts, sql_error, statements,
)

TOKEN = exact_token("dependency")
# A commit of the parent timeline beyond the point at which the declared history left it.
LOST = exact_token("lost", timeline=1, forks=())


class Unsteady(Declarations):
    """A provider whose answer changes under one revision.

    The first load after `from_now` is answered with the declaration in force, every later one with
    other incarnations."""

    def __init__(self, later):
        super().__init__()
        self.later, self.counted = dict(later), None

    def from_now(self, backend, declarations):
        """The next load is the one that the read cycle holds."""
        self.counted = 0

    def load(self):
        if self.counted is not None:
            self.counted += 1
            if self.counted > 1:
                self.issued = dict(self.later)
        return super().load()


class Application:
    """The rows of an application table."""
    role_sql, read_sql = application.READER_ROLE_SQL, application._RowRead.statement
    value = ((KEY, 7),)

    @staticmethod
    def run(session, direct, token, lineage, wait_ms):
        owner = object()
        result = application._ApplicationSession(session, owner).read(
            application._Dependency(token, owner, lineage), KEY, wait_ms=wait_ms)
        return result, result.rows


class Receipt:
    """The receipt that the write left."""
    role_sql, read_sql = receipts.READER_ROLE_SQL, receipts.ReceiptRead.statement
    value = ("dependency", "op", sb.XID)

    @staticmethod
    def run(session, direct, token, lineage, wait_ms):
        result = session.protected_read(token.rpartition(":")[2], token, lineage=lineage, wait_ms=wait_ms)
        return result, result.receipt


CALLERS = (Application, Receipt)


def replace(backend, declarations):
    declarations.replace()


def withdraw(backend, declarations):
    declarations.withdraw()


def other_backend(backend, declarations):
    backend.pid = BACKEND + 1


class Reads(unittest.TestCase):
    """Each case runs once for each caller; `trace`, `sent` and `decided` keep what the last read left."""

    def read(self, caller, backend, *, wait_ms=None, declarations=None, opened=None, at=None, then=None, token=TOKEN,
             lineage=LINEAGE[2]):
        """Read one dependency; return the outcome and the value that the caller got.

        A test changes the backend or the declaration when the session has been opened, or when
        the cycle traces one phase."""
        declarations = declarations or Declarations()
        before = declarations.revision()
        session, direct = sb.opened(self, backend, declarations=declarations)
        backend.statements()
        if opened is not None:
            opened(backend, declarations)
        if at is not None:
            def handler(session, phase, details):
                if at in (phase, (phase, details.get("stage"))):
                    then(backend, declarations)
            session.handler = handler
        result, value = caller.run(session, direct, token, lineage, wait_ms)
        # The fixture keeps the trace as JSON.
        self.trace, self.sent = json.loads(json.dumps(session.trace, default=str)), backend.statements()
        self.decided = audit.deciding_check(
            dict(case="read", outcome=result.outcome, events=self.trace, token=token, wait_ms=wait_ms,
                 policy_before=list(before), policy_after=list(declarations.revision())), declarations.authority)
        return result.outcome, value

    def released(self, make, server, client, **options):
        for caller in CALLERS:
            with self.subTest(caller=caller.__name__):
                self.assertEqual(("SATISFIED", caller.value), self.read(caller, make(), **options))
                self.assertEqual(dict(check="none", stage=None, client=client, server=server), self.decided)

    def refused(self, outcome, check, stage, make, *, facts=None, about=None, trace=None, sent=None, **options):
        """The read is refused, without a value, and the audit names the check that refused it."""
        for caller in CALLERS:
            with self.subTest(caller=caller.__name__, outcome=outcome, check=check):
                self.assertEqual((outcome, None), self.read(caller, make(caller), **options))
                self.assertEqual((check, stage), (self.decided["check"], self.decided["stage"]), self.decided)
                self.assertEqual(facts or {}, {name: self.decided[name] for name in facts or {}})
                if about is not None:
                    self.assertIs(about, audit.about_lineage(self.decided, outcome))
                if trace is not None:
                    self.assertEqual(trace, self.trace)
                if sent is not None:
                    self.assertEqual(sent, self.sent)


def script(*validations, **options):
    return lambda caller: Backend(validations=validations or (COVERED,), **options)


def failing(statement, error, *validations):
    """A backend on which one statement of the caller fails."""
    return lambda caller: Backend(validations=validations or (COVERED,),
                                  answers={getattr(caller, statement, statement): sql_error(error)})


class ReleasedReadTests(Reads):
    def test_a_read_that_finds_replay_past_the_dependency(self):
        self.released(lambda: Backend(validations=(COVERED, COVERED)), dict(initial="COVERED", release="COVERED"),
                      "COVERED")

    def test_a_read_that_waits_for_replay(self):
        self.released(lambda: Backend(validations=(BEHIND, COVERED, COVERED)),
                      dict(initial="BEHIND", after_wait="COVERED", release="COVERED"), "BEHIND", wait_ms=1000)


class RefusedReadTests(Reads):
    """Each refusal of the cycle, produced by the client itself, is named by the audit."""

    def test_refusals_before_the_first_phase(self):
        self.refused("INVALID_TOKEN", "dependency", "admission", script(), lineage="", trace=[], sent=[])
        self.refused("AUTHORITY_UNKNOWN", "declaration", "admission", script(), opened=withdraw, trace=[], sent=[])

    def test_the_role_of_the_reader(self):
        """The first statement of the cycle comes after the comparison of the lineage."""
        def role(forbidden, needed, users=sb.USERS):
            return lambda caller: Backend(answers={
                caller.role_sql: lambda params: (sb.negotiation_answer()[0], *users, forbidden, needed)})

        self.refused("UNSUPPORTED:READER_ROLE", "role", "authority", role(True, True), about=False)
        self.refused("UNSUPPORTED:PRIVILEGE_MISSING", "role", "authority", role(False, False), about=False)
        self.refused("TOPOLOGY_CHANGED", "session-binding", "authority", role(False, True, ("other", "other")),
                     about=False)
        self.refused("HISTORY_UNKNOWN", "session-error", "issuing_lineage", failing("role_sql", "XX000"),
                     facts=dict(sqlstate="XX000"), about=False)

    def test_an_observation_that_is_refused(self):
        self.refused("TOPOLOGY_CHANGED", "observation", "initial", script(COVERED),
                     at=("before_history", "initial"), then=other_backend)
        self.refused("TOPOLOGY_CHANGED", "observation", "release", script(COVERED, COVERED),
                     at=("before_history", "release"), then=other_backend)

    def test_a_statement_that_fails(self):
        self.refused("HISTORY_UNKNOWN", "session-error", "before_history", failing(statements.OBSERVE_SQL, "XX000"),
                     facts=dict(sqlstate="XX000"))
        self.refused("CANCELLED", "session-error", "transaction_open", failing("read_sql", "57014"))
        self.refused("TOPOLOGY_CHANGED", "session-error", "wait_started", failing(statements.WAIT_SQL, "57P01", BEHIND),
                     wait_ms=1000)

    def test_the_clients_comparison_of_the_dependency_with_the_declared_history(self):
        # The node replays the declared history; the dependency names another fork point.
        elsewhere = Authority(SYSTEM, DATABASE, History(2, ((1, FORK - 0x1000),)), frozenset({"reader"}))
        self.refused("HISTORY_UNKNOWN", "client-coverage", "initial", script(COVERED, fork=FORK - 0x1000), about=True,
                     declarations=Declarations(elsewhere))
        self.refused("BEHIND", "client-coverage", "initial", script(BEHIND), about=False)

    def test_a_node_whose_own_history_is_not_the_declared_one(self):
        self.refused("HISTORY_UNKNOWN", "node-eligibility", "initial", script(COVERED, fork=FORK - 0x1000),
                     about=False)

    def test_the_servers_validation(self):
        for server, stage, answers in (("HISTORY_UNKNOWN", "initial", [("HISTORY_UNKNOWN", REPLAYED)]),
                                       ("DIVERGED", "initial", [("DIVERGED", REPLAYED)]),
                                       ("DIVERGED", "release", [COVERED, ("DIVERGED", REPLAYED)])):
            with self.subTest(server=server, stage=stage):
                self.refused("HISTORY_UNKNOWN", "server-validation", stage, script(*answers), about=True,
                             facts=dict(server=server))
        self.refused("HISTORY_UNKNOWN", "server-validation", "after_wait",
                     script(BEHIND, ("HISTORY_UNKNOWN", REPLAYED)), wait_ms=1000,
                     facts=dict(server="HISTORY_UNKNOWN"))
        # A wait is admitted only when the server finds the node behind the dependency as well.
        self.refused("HISTORY_UNKNOWN", "server-validation", "initial", script(("COVERED", END - 8)), wait_ms=1000,
                     about=False)

    def test_the_wait(self):
        def wait(status, *validations):
            return lambda caller: Backend(validations=validations, answers={statements.WAIT_SQL: (status,)})

        self.refused("TIMEOUT", "wait", "wait", wait("timeout", BEHIND), wait_ms=1000)
        self.refused("TOPOLOGY_CHANGED", "wait", "wait", wait("not in recovery", BEHIND), wait_ms=1000)
        self.refused("BEHIND", "client-coverage", "after_wait", script(BEHIND, BEHIND), wait_ms=1000)

    def test_a_session_that_is_not_the_leased_one_at_the_wait(self):
        def lost(backend, declarations):
            backend.close()

        self.refused("TOPOLOGY_CHANGED", "session-binding", "wait", script(BEHIND), wait_ms=1000,
                     at="wait_started", then=lost)

    def test_a_declaration_that_is_replaced_during_the_cycle(self):
        for at, stage, answers, wait_ms in (("preliminary", "initial", [BEHIND], 1000),
                                            ("wait_started", "wait", [BEHIND], 1000),
                                            ("wait_finished", "wait", [BEHIND], 1000),
                                            ("pre_snapshot", "pre_snapshot", [COVERED], None),
                                            ("before_release", "release", [COVERED, COVERED], None)):
            with self.subTest(at=at):
                self.refused("TOPOLOGY_CHANGED", "declaration-revision", stage, script(*answers), wait_ms=wait_ms,
                             at=at, then=replace, about=False)

    def test_the_snapshot(self):
        def answer(count, payload):
            return lambda caller: Backend(answers={
                caller.read_sql: lambda params: (sb.negotiation_answer()[0], "760:760:", sb.STARTED, count, payload)})

        self.refused("UNSUPPORTED:RESULT_LIMIT", "snapshot", "transaction_open", answer(2, None))
        self.refused("HISTORY_UNKNOWN", "snapshot", "transaction_open", answer(1, "{"))

    def test_a_read_that_another_backend_answered(self):
        self.refused("TOPOLOGY_CHANGED", "session-binding", "transaction_open", script(COVERED), about=False,
                     at="transaction_open", then=other_backend)

    def test_the_clients_check_at_the_release(self):
        self.refused("BEHIND", "client-release", "release", script(COVERED, ("COVERED", END - 8)), about=False)


class IssuingLineageTests(Reads):
    """The comparison of the issuing lineage: made by the client, named by the audit."""

    COMPARED = dict(phase="issuing_lineage", timeline=2)

    def compared(self, **options):
        """Refused by the comparison, before anything was sent to the server."""
        self.refused("AUTHORITY_UNKNOWN", "issuing-lineage", "authority", options.pop("make", script(COVERED, COVERED)),
                     about=True, trace=[dict(self.COMPARED, timeline=options.pop("timeline", 2), matched=False)],
                     sent=[], **options)

    def test_the_declared_incarnation_passes_before_the_first_observation(self):
        for caller in CALLERS:
            with self.subTest(caller=caller.__name__):
                self.assertEqual("SATISFIED", self.read(caller, Backend())[0])
                self.assertEqual("none", self.decided["check"])
                self.assertEqual([dict(self.COMPARED, matched=True), dict(phase="before_history", stage="initial")],
                                 self.trace[:2])

    def test_another_incarnation_is_refused_before_a_position_of_the_token_is_used(self):
        for wait_ms in (None, 1000):
            with self.subTest(wait_ms=wait_ms):
                self.compared(lineage=SIBLING, wait_ms=wait_ms)

    def test_a_timeline_for_which_the_declaration_supplies_no_incarnation_is_refused(self):
        self.compared(declarations=Declarations(issued={1: LINEAGE[1]}))

    def test_the_incarnation_of_another_timeline_of_the_history_does_not_pass(self):
        self.compared(lineage=LINEAGE[1])

    def test_a_dependency_without_its_binding_is_refused_as_no_dependency(self):
        backend = Backend()
        self.assertEqual(("INVALID_TOKEN", None), self.read(Application, backend, lineage=None))
        self.assertEqual((("dependency", "admission"), [], []),
                         ((self.decided["check"], self.decided["stage"]), self.trace, self.sent))

    def test_divergence_is_reported_only_for_a_dependency_of_the_declared_lineage(self):
        answers = script(("DIVERGED", REPLAYED))
        self.refused("DIVERGED", "client-coverage", "initial", answers, token=LOST, lineage=LINEAGE[1], about=True)
        self.compared(make=answers, token=LOST, lineage=SIBLING, timeline=1)

    def test_a_dependency_of_another_deployment_or_database_is_refused_as_such_before_the_comparison(self):
        for elsewhere in (exact_token("elsewhere", system=SYSTEM + 1), exact_token("elsewhere", database=DATABASE + 1)):
            # With an incarnation that the declaration does not supply, and with the declared one.
            for lineage in (SIBLING, LINEAGE[2]):
                with self.subTest(token=elsewhere[:40], lineage=lineage):
                    self.refused("CLUSTER_MISMATCH", "dependency-identity", "admission", script(), token=elsewhere,
                                 lineage=lineage, about=False, trace=[], sent=[])

    def test_a_timeline_outside_the_declared_history_is_refused_by_the_comparison(self):
        # The declaration supplies an incarnation only for a timeline of its history.
        outside = exact_token("outside", timeline=3, forks=((1, FORK), (2, END + 0x1000)))
        for lineage in (SIBLING, LINEAGE[2]):
            with self.subTest(lineage=lineage):
                self.compared(token=outside, lineage=lineage, timeline=3)

    def test_the_comparison_is_made_under_the_declaration_that_the_cycle_holds(self):
        def designate_sibling(backend, declarations):
            declarations.replace({1: LINEAGE[1], 2: SIBLING})

        # Replaced before the cycle begins: the comparison is made under the new declaration.
        for caller in CALLERS:
            with self.subTest(caller=caller.__name__):
                self.compared(opened=designate_sibling)
        # Replaced after the comparison: the cycle does not go on under another declaration.
        self.refused("TOPOLOGY_CHANGED", "declaration-revision", "pre_snapshot", script(COVERED, COVERED),
                     at="issuing_lineage", then=designate_sibling)
        self.refused("TOPOLOGY_CHANGED", "declaration-revision", "initial", script(BEHIND, COVERED, COVERED),
                     at="issuing_lineage", then=designate_sibling, wait_ms=1000)

    def test_the_comparison_uses_the_load_that_the_cycle_holds_and_no_later_one(self):
        # From its second load on the provider supplies the sibling's incarnation, under the same revision.
        later = {1: LINEAGE[1], 2: SIBLING}
        for caller in CALLERS:
            with self.subTest(caller=caller.__name__):
                declarations = Unsteady(later)
                self.assertEqual("AUTHORITY_UNKNOWN", self.read(caller, Backend(), declarations=declarations,
                                                                lineage=SIBLING, opened=declarations.from_now)[0])
                self.assertEqual(([dict(self.COMPARED, matched=False)], [], 1),
                                 (self.trace, self.sent, declarations.counted))
                # The designated dependency is compared with the same load, although the later ones differ.
                declarations = Unsteady(later)
                self.assertEqual("SATISFIED", self.read(caller, Backend(), declarations=declarations,
                                                        opened=declarations.from_now)[0])
                self.assertEqual(dict(self.COMPARED, matched=True), self.trace[0])
                self.assertGreater(declarations.counted, 1)
                self.assertEqual(later, declarations.issued)

    def test_a_refusal_after_other_phases_is_not_named_as_the_comparison(self):
        trace = [dict(phase="before_history", stage="initial"), dict(phase="issuing_lineage", timeline=2,
                                                                    matched=False)]
        recorded = dict(outcome="AUTHORITY_UNKNOWN", events=trace, token=TOKEN, wait_ms=None,
                        policy_before=[1], policy_after=[1])
        self.assertEqual(audit.deciding_check(recorded, sb.AUTHORITY)["check"], "unnamed")
        recorded["events"] = [dict(phase="issuing_lineage", timeline=2, matched=True)]
        self.assertEqual(audit.deciding_check(recorded, sb.AUTHORITY)["check"], "unnamed")
        recorded.update(outcome="HISTORY_UNKNOWN", events=trace[1:])
        self.assertEqual(audit.deciding_check(recorded, sb.AUTHORITY)["check"], "unnamed")
        # The role is asked for once, after a comparison that passed.
        recorded.update(outcome="UNSUPPORTED:READER_ROLE")
        self.assertEqual(audit.deciding_check(recorded, sb.AUTHORITY)["check"], "unnamed")
        recorded["events"] = trace
        self.assertEqual(audit.deciding_check(recorded, sb.AUTHORITY)["check"], "unnamed")


if __name__ == "__main__":
    unittest.main()
