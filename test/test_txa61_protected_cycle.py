"""TXA-61: the protected cycle on its own.  A scripted lease answers the cycle, so these tests
need no server, no driver and no SQL.  They cover the order of the steps, what each step refuses,
and the write state at every boundary."""

import ast
import dataclasses
import json
import pathlib
import sys
import types
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))
import cycle_counters  # noqa: E402
import lineage  # noqa: E402
import negotiation  # noqa: E402
import outcomes  # noqa: E402
import protected_cycle as cycle  # noqa: E402

VECTORS = json.loads((ROOT / "test/data/token_vectors_v2.json").read_text())
TOKEN = next(vector["token"] for vector in VECTORS["tokens"] if vector["parsed"] is not None)
ANCHOR = lineage.parse_exact_token(TOKEN)
LINEAGE = "ab" * 16


def incarnation(pid=4242, random="0" * 32):
    return negotiation.Incarnation(ANCHOR.system, ANCHOR.database, pid, 1000, random)


# The first valid vector is a token of timeline 1, which has no ancestors.
HISTORY = lineage.History(ANCHOR.timeline)


def designation(*, revision=1, issued=LINEAGE, node="the node"):
    authority = types.SimpleNamespace(system=ANCHOR.system, database=ANCHOR.database, history=HISTORY,
                                      endpoints=frozenset({"reader"}))
    return cycle.Designation("writer", authority, {ANCHOR.timeline: issued} if issued else {}, revision, node)


# Codes that neither a lease nor a workload can give: the cycle itself finds them, or nobody knows them.
FOREIGN = ("SATISFIED", "DIVERGED", "DIVERGED:FORK", "EXACT", "COMMITTED_NO_TOKEN", "COMMIT_UNKNOWN", "LEASE_LOST",
           "LEASE_LOST:NOW", "timeout", "", None, 7, ["TIMEOUT"])


class Lease:
    """A backend that answers from a script and records what the cycle asked it."""

    adapter, provider = "direct", "operator-declaration"
    node, node_evidence = "the node", "authenticated-target"
    write_evidence, carries_report = "authenticated-session", True

    def __init__(self, test, *, writer=False):
        self.test, self.incarnation = test, incarnation()
        self.target = "writer" if writer else "reader"
        self.log, self.ended, self.kept = [], [], True
        self.declared = designation()
        self.role_answer = cycle.RoleAnswer(self.incarnation, False, True)
        self.observations = {}
        self.wait_status, self.position = "success", ANCHOR.end
        self.armed, self.row, self.xid = "ARMED", ("CAPTURED",), str(ANCHOR.xid)
        self.acknowledgement = cycle.Acknowledgement("COMMIT")
        self.token = TOKEN
        self.open_after = {}
        self.fail = {}
        self.negotiation = negotiation.Negotiation(
            negotiation.CONTRACT, negotiation.READY, frozenset({"token-report"}), frozenset({"explicit"}),
            self.incarnation, "user", "user", frozenset({"validate", "arm", "take", "report"}))

    def _step(self, name, answer=None):
        self.log.append(name)
        failure = self.fail.get(name)
        if failure is not None:
            raise failure
        return answer

    def designated(self):
        self._step("designated")
        return self.declared

    def check(self):
        self._step("check")

    def revision(self):
        """The revision in force, a later one from the question on that a test names."""
        self._step("revision")
        asked = self.log.count("revision")
        return self.declared.revision + (self.fail.get("generation", asked + 1) <= asked)

    def negotiated(self):
        return self._step("negotiated", self.negotiation)

    def negotiates(self, **changes):
        self.negotiation = dataclasses.replace(self.negotiation, **changes)

    def forget_negotiation(self):
        self.kept = False

    def role(self, operation, *, kept=False):
        self._step("role")
        return self.role_answer

    def observe(self, token):
        stage = f"observe{len([name for name in self.log if name.startswith('observe')])}"
        self._step(stage)
        self.test.assertEqual(TOKEN, token)
        return self.observations[stage]

    def wait(self, position, wait_ms):
        self._step("wait")
        self.test.assertEqual(self.position, position)
        return self.wait_status

    def read(self, operation, accept):
        self._step("read")
        return accept(*operation.answer)

    def ready(self):
        self._step("ready")

    def begin(self):
        self._step("begin")

    def arm(self, request, report):
        self._step("arm")
        self.report = report
        return self.armed

    def write(self, operation):
        return self._step("write", self.row)

    def transaction_id(self):
        return self._step("transaction_id", self.xid)

    def transaction_open(self):
        return self.open_after.get(self.log[-1], True)

    def commit(self):
        return self._step("commit", self.acknowledgement)

    def take(self, request):
        return self._step("take", self.token)

    def reported(self):
        return self._step("reported", self.token)

    def invalidate(self, cause):
        self.ended.append(cause)


class Read:
    role = "role statement"

    def __init__(self, lease, held=("row",)):
        self.answer = (lease.incarnation, held)
        self.accepted = []

    def accept(self, columns):
        self.accepted.append(columns)
        return columns


class Write:
    role = None

    def __init__(self):
        self.accepted = []

    def accept(self, row):
        self.accepted.append(row)
        if row != ("CAPTURED",):
            raise outcomes.Refusal("WRITE_FAILED", "UNEXPECTED_ANSWER")


class CycleTests(unittest.TestCase):
    def setUp(self):
        self.events = []

    def phase(self, name, **details):
        self.events.append(name)

    def observation(self, lease, *, completed=ANCHOR.end + 8, started=ANCHOR.end + 16, timeline=None, backend=None):
        timeline = timeline or ANCHOR.timeline
        identity = backend or lease.incarnation
        return lineage.Observation("reader", ANCHOR.system, ANCHOR.database, HISTORY,
                                   lineage.Point(completed, timeline), lineage.Point(started, timeline),
                                   None, True, identity.pid, incarnation=identity)


class ReadCycleTests(CycleTests):
    def setUp(self):
        super().setUp()
        self.lease = Lease(self)
        good = (self.observation(self.lease), "COVERED")
        self.lease.observations = {"observe0": good, "observe1": good, "observe2": good}
        self.operation = Read(self.lease)

    def run_cycle(self, anchor=ANCHOR, **options):
        options.setdefault("lineage", LINEAGE)
        return cycle.read_cycle(self.lease, self.operation, anchor, phase=self.phase, **options)

    def test_a_covered_read_takes_the_steps_in_order(self):
        decision = self.run_cycle()
        self.assertEqual(("SATISFIED", ("row",), 1), (decision.outcome, decision.held, decision.revision))
        self.assertEqual(["designated", "negotiated", "role", "observe0", "revision", "check", "read", "observe1",
                          "revision", "check"], self.lease.log)
        self.assertEqual(["issuing_lineage", "before_history", "replay", "preliminary", "pre_snapshot",
                          "before_release", "before_history", "replay"], self.events)
        self.assertEqual([], self.lease.ended)

    def test_every_decision_names_the_backend_that_it_was_made_on(self):
        self.assertEqual(incarnation(), self.run_cycle().incarnation)
        for failing in ("designated", "observe0", "read"):
            with self.subTest(failing=failing):
                self.setUp()
                self.lease.fail[failing] = cycle.StatementFailed(None)
                decision = self.run_cycle()
                self.assertNotEqual("SATISFIED", decision.outcome)
                self.assertEqual(incarnation(), decision.incarnation)

    def test_another_lineage_is_refused_first_and_no_statement_is_sent(self):
        for issued in ("cd" * 16, None):
            with self.subTest(issued=issued):
                self.lease.log.clear()
                self.lease.declared = designation(issued=issued)
                decision = self.run_cycle()
                self.assertEqual(("AUTHORITY_UNKNOWN", "LINEAGE", None),
                                 (decision.outcome, decision.reason, decision.held))
                self.assertEqual(["designated"], self.lease.log)

    def test_a_token_without_its_lineage_is_no_dependency(self):
        for value in (None, "", 7, b"ab"):
            with self.subTest(lineage=value):
                decision = self.run_cycle(lineage=value)
                self.assertEqual(("INVALID_TOKEN", "BINDING", None),
                                 (decision.outcome, decision.reason, decision.held))
                self.assertEqual([], self.lease.log)

    def test_only_an_explicit_mark_reads_a_token_that_nobody_bound(self):
        """For conformance suites that check the content of what they read."""
        self.lease.declared = designation(issued=None)
        self.assertEqual("SATISFIED", self.run_cycle(lineage=cycle.UNBOUND).outcome)
        self.assertNotIn("issuing_lineage", self.events)

    def test_a_token_of_another_database_is_refused_before_its_lineage(self):
        self.lease.declared.authority.database += 1
        decision = self.run_cycle()
        self.assertEqual(("CLUSTER_MISMATCH", "TOKEN"), (decision.outcome, decision.reason))
        self.assertEqual([], self.events)

    def test_every_deciding_answer_must_come_from_the_leased_backend(self):
        other = incarnation(random="1" * 32)
        for step in ("negotiated", "role", "observe0", "read", "observe1"):
            with self.subTest(step=step):
                self.setUp()
                if step == "negotiated":
                    self.lease.negotiates(incarnation=other)
                elif step == "role":
                    self.lease.role_answer = cycle.RoleAnswer(other, False, True)
                elif step == "read":
                    self.operation.answer = (other, ("row",))
                else:
                    self.lease.observations[step] = (self.observation(self.lease, backend=other), "COVERED")
                decision = self.run_cycle()
                self.assertEqual(("TOPOLOGY_CHANGED", "INCARNATION", None),
                                 (decision.outcome, decision.reason, decision.held))
                self.assertEqual(["INCARNATION"], self.lease.ended)
                if step != "observe1":
                    self.assertEqual([], self.operation.accepted, "rows of another backend are never read")

    def test_an_unreadable_incarnation_is_another_backend(self):
        self.operation.answer = (None, ("row",))
        self.assertEqual("TOPOLOGY_CHANGED", self.run_cycle().outcome)

    def test_an_adapter_that_names_no_incarnation_is_refused(self):
        """Not even when every answer is as empty as the lease: two unknown values do not agree."""
        self.lease.role_answer = cycle.RoleAnswer(None, False, True)
        self.lease.observations = {stage: (dataclasses.replace(seen, incarnation=None), verdict)
                                   for stage, (seen, verdict) in self.lease.observations.items()}
        self.operation.answer = (None, ("row",))
        self.lease.incarnation = None
        for negotiated in (incarnation(), None):
            with self.subTest(negotiated=negotiated):
                self.lease.log.clear()
                self.lease.negotiates(incarnation=negotiated)
                decision = self.run_cycle()
                self.assertEqual(("TOPOLOGY_CHANGED", "INCARNATION", None),
                                 (decision.outcome, decision.reason, decision.held))
                self.assertEqual(["designated", "negotiated"], self.lease.log)

    def test_a_reader_with_a_right_of_the_writer_is_refused(self):
        for answer, reason in (((True, True), "READER_ROLE"), ((None, True), "READER_ROLE"),
                               ((False, False), "PRIVILEGE_MISSING"), ((False, None), "PRIVILEGE_MISSING")):
            with self.subTest(answer=answer):
                self.setUp()
                self.lease.role_answer = cycle.RoleAnswer(self.lease.incarnation, *answer)
                decision = self.run_cycle()
                self.assertEqual(("UNSUPPORTED:" + reason, reason), (decision.outcome, decision.reason))
                self.assertEqual("role", self.lease.log[-1])

    def test_an_unknown_answer_of_validate_is_a_refusal(self):
        """validate has a closed set of answers.  A code of this client is none of them, and neither is a
        known answer with something after it."""
        for stage in ("observe0", "observe1"):
            for value in ("COVERED_MAYBE", "SATISFIED", "OBSERVED", "TIMEOUT", "CANCELLED", "REJECTED", "NOT_COVERED",
                          "AUTHORITY_UNKNOWN:WHATEVER", "DIVERGED", "DIVERGED:FORK", "BEHIND:", "UNSUPPORTED:NEW", "",
                          None, 7, ["BEHIND"]):
                with self.subTest(stage=stage, value=value):
                    self.setUp()
                    self.lease.observations[stage] = (self.observation(self.lease), value)
                    decision = self.run_cycle()
                    self.assertEqual(("HISTORY_UNKNOWN", "UNKNOWN_ANSWER", None),
                                     (decision.outcome, decision.reason, decision.held))

    def test_a_known_refusal_of_validate_is_the_outcome(self):
        for value in ("BEHIND", "HISTORY_UNKNOWN", "INVALID_TOKEN", "CLUSTER_MISMATCH", "TOPOLOGY_CHANGED",
                      "UNSUPPORTED"):
            with self.subTest(value=value):
                self.setUp()
                self.lease.observations["observe0"] = (self.observation(self.lease), value)
                decision = self.run_cycle()
                self.assertEqual((value, "VALIDATE", None), (decision.outcome, decision.reason, decision.held))

    def test_a_backend_without_proof_of_its_node_reads_nothing(self):
        for evidence in (None, "", "assumed", True):
            with self.subTest(evidence=evidence):
                self.setUp()
                self.lease.node_evidence = evidence
                decision = self.run_cycle()
                self.assertEqual(("AUTHORITY_UNKNOWN", "NODE_EVIDENCE", None),
                                 (decision.outcome, decision.reason, decision.held))
                self.assertEqual(["designated"], self.lease.log)

    def test_the_proof_has_to_be_about_the_node_that_the_target_has_now(self):
        """A target can be declared again, on another node.  The backend was proved on the earlier one, and
        its answers can fit the new declaration as well as those of the new node."""
        for node in ("another node", None):
            with self.subTest(node=node):
                self.setUp()
                self.lease.declared = designation(node=node)
                decision = self.run_cycle()
                self.assertEqual(("TOPOLOGY_CHANGED", "DESIGNATION", None),
                                 (decision.outcome, decision.reason, decision.held))
                self.assertEqual((["designated"], ["DESIGNATION"]), (self.lease.log, self.lease.ended))
        self.setUp()
        self.lease.declared, self.lease.node = designation(node=None), None
        decision = self.run_cycle()
        self.assertEqual(("AUTHORITY_UNKNOWN", "NODE_EVIDENCE"), (decision.outcome, decision.reason))

    def test_a_code_that_is_not_for_the_adapter_to_give_is_a_defect(self):
        """Its code would otherwise be the answer: a divergence that nobody found, or no known answer."""
        def script(code):
            self.setUp()
            self.lease.observations["observe0"] = (self.behind(), "BEHIND")
            return outcomes.Refusal(code, "WHY")

        steps = ("designated", "negotiated", "role", "observe0", "revision", "check", "wait", "observe1", "read",
                 "observe2")
        for step in steps:
            for code in (*FOREIGN, "WRITE_FAILED"):
                with self.subTest(step=step, code=code):
                    failure = script(code)
                    self.lease.fail[step] = failure
                    decision = self.run_cycle(wait_ms=100)
                    self.assertEqual(("HISTORY_UNKNOWN", "INTERNAL_ERROR", None),
                                     (decision.outcome, decision.reason, decision.held))
                    self.assertEqual((["ERROR"], "internal_error"), (self.lease.ended, self.events[-1]))
            with self.subTest(step=step, code="known"):
                failure = script("REJECTED")
                self.lease.fail[step] = failure
                decision = self.run_cycle(wait_ms=100)
                self.assertEqual(("REJECTED", "WHY", []), (decision.outcome, decision.reason, self.lease.ended))
        for code in FOREIGN:
            with self.subTest(step="accept", code=code):
                failure = script(code)
                self.operation.accept = lambda columns: (_ for _ in ()).throw(failure)
                decision = self.run_cycle(wait_ms=100)
                self.assertEqual(("HISTORY_UNKNOWN", "INTERNAL_ERROR", None),
                                 (decision.outcome, decision.reason, decision.held))

    def test_a_reason_of_the_adapter_is_a_word(self):
        """It becomes the label of a counter, and no text of a server may travel in it."""
        for outcome, reason in (("TOPOLOGY_CHANGED", "connection to server was lost"), ("TOPOLOGY_CHANGED", 7),
                                ("TOPOLOGY_CHANGED", "X" * 65), ("UNSUPPORTED:no such thing", None),
                                ("UNSUPPORTED:no such thing", "WHY")):
            with self.subTest(outcome=outcome, reason=reason):
                self.setUp()
                self.lease.fail["observe0"] = outcomes.Refusal(outcome, reason)
                decision = self.run_cycle()
                self.assertEqual(("HISTORY_UNKNOWN", "INTERNAL_ERROR"), (decision.outcome, decision.reason))
        for reason in ("57P01", "CONNECTION_LOST", "X" * 64, None):
            with self.subTest(reason=reason):
                self.setUp()
                self.lease.fail["observe0"] = outcomes.Refusal("TOPOLOGY_CHANGED", reason)
                decision = self.run_cycle()
                self.assertEqual(("TOPOLOGY_CHANGED", reason), (decision.outcome, decision.reason))
                cycle_counters.CycleCounters().add("outcome", "read", decision.outcome, decision.reason)

    def test_the_cycle_itself_judges_the_negotiation(self):
        """An adapter hands the result over; whether a read may rest on it is decided here."""
        for changes, reason in ((dict(state="SERVER_VERSION_UNQUALIFIED", incarnation=None),
                                 "SERVER_VERSION_UNQUALIFIED"),
                                (dict(state="BRAND_NEW"), "STATE_UNKNOWN"),
                                (dict(privileges=frozenset({"arm", "take"})), "PRIVILEGE_MISSING")):
            with self.subTest(changes=changes):
                self.setUp()
                self.lease.negotiates(**changes)
                decision = self.run_cycle()
                self.assertEqual(("UNSUPPORTED:" + reason, reason, None),
                                 (decision.outcome, decision.reason, decision.held))
                self.assertEqual(["designated", "negotiated"], self.lease.log)
        # These concern only a cycle that arms.
        self.setUp()
        self.lease.negotiates(state="PROTOCOL_UNPROVED", modes=frozenset())
        self.assertEqual("SATISFIED", self.run_cycle().outcome)

    def test_nothing_happens_between_the_check_of_the_backend_and_the_next_statement(self):
        """The generation is read from a file, which takes time.  The backend is checked after it."""
        self.lease.observations["observe0"] = (self.behind(), "BEHIND")
        self.run_cycle(wait_ms=100)
        log = self.lease.log
        for statement in ("wait", "observe1", "read"):
            with self.subTest(statement=statement):
                self.assertEqual(["revision", "check"], log[log.index(statement) - 2:log.index(statement)])

    def test_a_refusal_of_validate_keeps_its_reason_and_ends_a_kept_result(self):
        self.lease.observations["observe0"] = (self.observation(self.lease), "UNSUPPORTED")
        self.assertEqual("UNSUPPORTED", self.run_cycle().outcome)
        self.assertFalse(self.lease.kept)

    def test_a_local_divergence_that_the_authority_does_not_confirm_is_unknown(self):
        self.lease.observations["observe0"] = (self.observation(self.lease), "DIVERGED")
        self.assertEqual("HISTORY_UNKNOWN", self.run_cycle().outcome)

    def behind(self):
        return self.observation(self.lease, completed=ANCHOR.end - 8, started=ANCHOR.end - 8)

    def test_without_a_wait_a_target_that_is_behind_says_so(self):
        self.lease.observations["observe0"] = (self.behind(), "BEHIND")
        self.assertEqual("BEHIND", self.run_cycle().outcome)
        self.assertNotIn("wait", self.lease.log)

    def test_a_wait_only_leads_to_the_next_validation(self):
        self.lease.observations["observe0"] = (self.behind(), "BEHIND")
        self.assertEqual("SATISFIED", self.run_cycle(wait_ms=100).outcome)
        self.assertEqual(["observe0", "revision", "check", "wait", "revision", "check", "observe1"],
                         self.lease.log[3:10])
        self.setUp()
        self.lease.observations = {name: (self.behind(), "BEHIND") for name in ("observe0", "observe1")}
        self.assertEqual("BEHIND", self.run_cycle(wait_ms=100).outcome, "a successful wait is no coverage")

    def test_a_waited_read_shows_every_observation_point(self):
        self.lease.observations["observe0"] = (self.behind(), "BEHIND")
        self.run_cycle(wait_ms=100)
        self.assertEqual(["issuing_lineage", "before_history", "replay", "preliminary", "wait_finished",
                          "before_history", "replay", "pre_snapshot", "before_release", "before_history", "replay"],
                         self.events)

    def future(self):
        """A token of timeline 2, and a designation that lets timeline 1 end just before its record."""
        fork, end = 4096, 4160
        token = dataclasses.replace(ANCHOR, timeline=2, ancestry=lineage.ancestry_digest(((1, fork),)),
                                    start=fork + 8, end=end)
        self.lease.position = end
        self.lease.declared = dataclasses.replace(designation(), lineage={2: LINEAGE})
        self.lease.declared.authority.history = lineage.History(2, ((1, fork),))
        behind = self.observation(self.lease, completed=fork - 16, started=fork - 8)
        followed = dataclasses.replace(self.observation(self.lease, completed=end, started=end + 8, timeline=2),
                                       history=self.lease.declared.authority.history)
        self.lease.observations = {"observe0": (behind, "HISTORY_UNKNOWN"), "observe1": (followed, "COVERED"),
                                   "observe2": (followed, "COVERED")}
        return token

    def test_a_target_that_has_not_reached_the_promotion_yet_can_wait_for_it(self):
        """Its own server cannot know the timeline of the token, and only that is worth a wait."""
        self.assertEqual("SATISFIED", self.run_cycle(self.future(), wait_ms=100).outcome)
        self.assertIn("wait", self.lease.log)
        for local in ("COVERED", "DIVERGED", "NOT_COVERED", None):
            with self.subTest(local=local):
                self.setUp()
                token = self.future()
                self.lease.observations["observe0"] = (self.lease.observations["observe0"][0], local)
                self.assertEqual("HISTORY_UNKNOWN", self.run_cycle(token, wait_ms=100).outcome)
                self.assertNotIn("wait", self.lease.log)

    def test_a_conflict_that_is_known_is_not_waited_for(self):
        """The target knows the timeline of the token, and its server does not find it behind."""
        for local in ("HISTORY_UNKNOWN", "DIVERGED", "COVERED", None):
            with self.subTest(local=local):
                self.setUp()
                self.lease.observations["observe0"] = (self.behind(), local)
                self.assertEqual("HISTORY_UNKNOWN", self.run_cycle(wait_ms=100).outcome)
                self.assertNotIn("wait", self.lease.log)

    def test_a_target_whose_started_replay_left_the_designated_branch_is_not_waited_for(self):
        self.lease.declared = dataclasses.replace(designation(), lineage={1: LINEAGE})
        self.lease.declared.authority.history = lineage.History(2, ((1, ANCHOR.end + 8),))
        self.lease.observations["observe0"] = (self.observation(self.lease, completed=ANCHOR.end - 8,
                                                                started=ANCHOR.end + 16), "BEHIND")
        self.assertEqual("TOPOLOGY_CHANGED", self.run_cycle(wait_ms=100).outcome)
        self.assertNotIn("wait", self.lease.log)

    def test_the_status_of_a_wait_that_did_not_succeed(self):
        for status, outcome in (("timeout", "TIMEOUT"), ("not in recovery", "TOPOLOGY_CHANGED"),
                                ("other", "HISTORY_UNKNOWN"), (None, "HISTORY_UNKNOWN")):
            with self.subTest(status=status):
                self.setUp()
                self.lease.observations["observe0"] = (self.behind(), "BEHIND")
                self.lease.wait_status = status
                decision = self.run_cycle(wait_ms=100)
                self.assertEqual(outcome, decision.outcome)
                self.assertEqual((1, self.lease.observations["observe0"][0]),
                                 (decision.revision, decision.observation), "the last observation stays known")

    def test_a_changed_generation_ends_the_cycle_at_each_check(self):
        for check in (1, 2):
            with self.subTest(check=check):
                self.setUp()
                self.lease.fail["generation"] = check
                decision = self.run_cycle()
                self.assertEqual(("TOPOLOGY_CHANGED", "GENERATION", None),
                                 (decision.outcome, decision.reason, decision.held))

    def test_the_cycle_itself_compares_the_generation(self):
        """A lease only says which generation is in force; what a difference means is decided here."""
        for revision in (2, None, "1", (1,)):
            with self.subTest(revision=revision):
                self.setUp()
                self.lease.revision = lambda: revision
                decision = self.run_cycle()
                self.assertEqual(("TOPOLOGY_CHANGED", "GENERATION", None),
                                 (decision.outcome, decision.reason, decision.held))
                self.assertEqual(["GENERATION"], self.lease.ended)
                self.assertNotIn("read", self.lease.log)
                self.assertNotIn("check", self.lease.log, "a generation that is over ends the cycle at once")

    def test_a_divergence_is_confirmed_by_the_generation_in_force(self):
        other = lineage.History(ANCHOR.timeline + 1, ((ANCHOR.timeline, ANCHOR.start - 8),))
        self.lease.declared.authority.history = other
        completed, started = (lineage.Point(ANCHOR.end + ahead, other.tli) for ahead in (8, 16))
        observed = lineage.Observation("reader", ANCHOR.system, ANCHOR.database, other, completed, started, None, True,
                                       self.lease.incarnation.pid, incarnation=self.lease.incarnation)
        self.lease.observations["observe0"] = (observed, "DIVERGED")
        self.assertEqual("DIVERGED", self.run_cycle().outcome)
        self.lease.log.clear()
        self.lease.fail["generation"] = 1
        decision = self.run_cycle()
        self.assertEqual(("TOPOLOGY_CHANGED", "GENERATION"), (decision.outcome, decision.reason))

    def test_an_adapter_or_a_provider_that_is_not_qualified_reads_nothing(self):
        for name, value in (("adapter", "session-pool"), ("provider", "discovered"), ("adapter", None)):
            with self.subTest(name=name):
                self.setUp()
                setattr(self.lease, name, value)
                decision = self.run_cycle()
                self.assertEqual(("UNSUPPORTED:PROFILE", None), (decision.outcome, decision.held))
                self.assertEqual(["designated", "negotiated"], self.lease.log)

    def test_a_defect_of_the_adapter_or_the_workload_is_a_refusal(self):
        for step in ("designated", "negotiated", "role", "observe0", "read", "observe1"):
            with self.subTest(step=step):
                self.setUp()
                self.lease.fail[step] = ZeroDivisionError("a defect")
                decision = self.run_cycle()
                self.assertEqual(("HISTORY_UNKNOWN", "INTERNAL_ERROR", None),
                                 (decision.outcome, decision.reason, decision.held))
                self.assertEqual(["ERROR"], self.lease.ended)
                self.assertEqual("internal_error", self.events[-1])
        self.setUp()
        self.lease.fail["read"] = KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):
            self.run_cycle()
        self.assertEqual(["ERROR"], self.lease.ended)

    def test_errors_have_one_table(self):
        for sqlstate, outcome, reason in ((None, "TOPOLOGY_CHANGED", "CONNECTION_LOST"),
                                          *((code, "TOPOLOGY_CHANGED", code) for code in ("57P01", "08006", "40001")),
                                          ("57014", "CANCELLED", "57014"), ("42501", "HISTORY_UNKNOWN", "42501"),
                                          # No other text of the server becomes a reason.
                                          ("a text", "HISTORY_UNKNOWN", "SQLSTATE_UNKNOWN")):
            for step in ("observe0", "read", "observe1"):
                with self.subTest(sqlstate=sqlstate, step=step):
                    self.setUp()
                    self.lease.fail[step] = cycle.StatementFailed(sqlstate)
                    decision = self.run_cycle()
                    self.assertEqual((outcome, reason, None), (decision.outcome, decision.reason, decision.held))
                    self.assertEqual("read_error", self.events[-1])

    def test_a_target_that_moved_away_after_the_read_releases_nothing(self):
        self.lease.observations["observe1"] = (self.observation(self.lease, completed=ANCHOR.end - 8,
                                                                started=ANCHOR.end - 8), "COVERED")
        decision = self.run_cycle()
        self.assertNotEqual("SATISFIED", decision.outcome)
        self.assertIsNone(decision.held)

    def test_rows_that_the_workload_refuses_are_not_released(self):
        self.operation.accept = lambda columns: (_ for _ in ()).throw(outcomes.Refusal("UNSUPPORTED:RESULT_LIMIT"))
        decision = self.run_cycle()
        self.assertEqual(("UNSUPPORTED:RESULT_LIMIT", None), (decision.outcome, decision.held))


class WriteCycleTests(CycleTests):
    def setUp(self):
        super().setUp()
        self.lease = Lease(self, writer=True)
        self.operation = Write()

    def run_cycle(self, request=ANCHOR.request, **options):
        return cycle.write_cycle(self.lease, self.operation, request, phase=self.phase, **options)

    def test_an_exact_write_sends_eight_steps(self):
        decision = self.run_cycle(require_lineage=True)
        self.assertEqual(("EXACT", "COMMITTED", TOKEN, LINEAGE, None),
                         (decision.outcome, decision.state, decision.token, decision.lineage, decision.reason))
        self.assertEqual(["designated", "negotiated", "ready", "begin", "arm", "write", "transaction_id", "revision",
                          "check", "commit", "ready", "check", "take", "revision", "check"], self.lease.log)
        self.assertEqual(["before_arm", "before_write", "before_commit", "committed", "before_take", "captured"],
                         self.events)
        self.assertEqual([], self.lease.ended)

    def test_every_decision_names_the_backend_that_it_was_made_on(self):
        self.assertEqual(incarnation(), self.run_cycle().incarnation)
        for failing in ("designated", "write", "commit", "take"):
            with self.subTest(failing=failing):
                self.setUp()
                self.lease.fail[failing] = cycle.StatementFailed(None)
                decision = self.run_cycle()
                self.assertNotEqual("EXACT", decision.outcome)
                self.assertEqual(incarnation(), decision.incarnation)

    def test_without_the_transaction_id_the_request_still_binds_the_token(self):
        decision = self.run_cycle(read_transaction_id=False)
        self.assertEqual("EXACT", decision.outcome)
        self.assertNotIn("transaction_id", self.lease.log)
        self.setUp()
        decision = self.run_cycle(request="another-request", read_transaction_id=False)
        self.assertEqual(("COMMIT_UNKNOWN", "TOKEN_MISMATCH"), (decision.outcome, decision.reason))

    def test_a_write_needs_an_adapter_that_can_prove_where_it_ran(self):
        """The adapter says what proves that arm, write, COMMIT and delivery ran on one backend."""
        for evidence in (None, "", "assumed", True):
            with self.subTest(evidence=evidence):
                self.setUp()
                self.lease.write_evidence = evidence
                decision = self.run_cycle()
                self.assertEqual(("UNSUPPORTED:WRITE_EVIDENCE", "NOT_STARTED"), (decision.outcome, decision.state))
                self.assertNotIn("begin", self.lease.log)

    def test_a_backend_without_proof_of_its_node_writes_nothing(self):
        for evidence in (None, "", "assumed", True):
            with self.subTest(evidence=evidence):
                self.setUp()
                self.lease.node_evidence = evidence
                decision = self.run_cycle()
                self.assertEqual(("AUTHORITY_UNKNOWN", "NODE_EVIDENCE", "NOT_STARTED"),
                                 (decision.outcome, decision.reason, decision.state))
                self.assertEqual(["designated"], self.lease.log)

    def test_the_proof_has_to_be_about_the_node_that_the_writer_has_now(self):
        self.lease.declared = designation(node="another node")
        decision = self.run_cycle()
        self.assertEqual(("TOPOLOGY_CHANGED", "DESIGNATION", "NOT_STARTED"),
                         (decision.outcome, decision.reason, decision.state))
        self.assertEqual((["designated"], ["DESIGNATION"]), (self.lease.log, self.lease.ended))

    def test_a_code_that_is_not_for_the_adapter_to_give_ends_with_the_true_state(self):
        states = {"NOT_STARTED": ("HISTORY_UNKNOWN", ("designated", "negotiated", "role", "ready")),
                  "NOT_COMMITTED": ("WRITE_FAILED", ("begin", "arm", "write", "transaction_id", "revision", "check")),
                  "UNKNOWN": ("COMMIT_UNKNOWN", ("commit",)), "COMMITTED": ("COMMITTED_NO_TOKEN", ("take",))}
        for state, (outcome, steps) in states.items():
            for step in steps:
                for code in FOREIGN:
                    with self.subTest(step=step, code=code):
                        self.setUp()
                        self.operation.role = "role statement"
                        self.lease.fail[step] = outcomes.Refusal(code, "WHY")
                        decision = self.run_cycle()
                        self.assertEqual((outcome, "INTERNAL_ERROR", state, None),
                                         (decision.outcome, decision.reason, decision.state, decision.token))
                        self.assertIn("ERROR", self.lease.ended)
                        self.assertEqual("internal_error", self.events[-1])
        self.setUp()
        self.operation.accept = lambda row: (_ for _ in ()).throw(outcomes.Refusal("EXACT", "WHY"))
        decision = self.run_cycle()
        self.assertEqual(("WRITE_FAILED", "INTERNAL_ERROR", "NOT_COMMITTED"),
                         (decision.outcome, decision.reason, decision.state))

    def test_the_cycle_itself_judges_the_negotiation_of_a_write(self):
        for changes, reason in ((dict(state="SERVER_VERSION_UNQUALIFIED", incarnation=None),
                                 "SERVER_VERSION_UNQUALIFIED"),
                                (dict(state="PROTOCOL_UNPROVED"), "PROTOCOL_UNPROVED"),
                                (dict(state="BRAND_NEW"), "STATE_UNKNOWN"),
                                (dict(modes=frozenset({"automatic"})), "ARMING_MODE"),
                                (dict(privileges=frozenset({"validate", "arm"})), "PRIVILEGE_MISSING")):
            with self.subTest(changes=changes):
                self.setUp()
                self.lease.negotiates(**changes)
                decision = self.run_cycle()
                self.assertEqual(("UNSUPPORTED:" + reason, reason, "NOT_STARTED"),
                                 (decision.outcome, decision.reason, decision.state))
                self.assertEqual(["designated", "negotiated"], self.lease.log)

    def test_an_adapter_or_a_provider_that_is_not_qualified_writes_nothing(self):
        for name, value in (("adapter", "session-pool"), ("provider", "discovered")):
            with self.subTest(name=name):
                self.setUp()
                setattr(self.lease, name, value)
                decision = self.run_cycle()
                self.assertEqual(("UNSUPPORTED:PROFILE", "NOT_STARTED"), (decision.outcome, decision.state))
                self.assertNotIn("begin", self.lease.log)

    def test_a_defect_of_the_adapter_or_the_workload_ends_with_the_true_state(self):
        for step, outcome, state in (("negotiated", "HISTORY_UNKNOWN", "NOT_STARTED"),
                                     ("arm", "WRITE_FAILED", "NOT_COMMITTED"),
                                     ("write", "WRITE_FAILED", "NOT_COMMITTED"),
                                     ("commit", "COMMIT_UNKNOWN", "UNKNOWN"),
                                     ("take", "COMMITTED_NO_TOKEN", "COMMITTED")):
            with self.subTest(step=step):
                self.setUp()
                self.lease.fail[step] = ZeroDivisionError("a defect")
                decision = self.run_cycle()
                self.assertEqual((outcome, "INTERNAL_ERROR", state, None),
                                 (decision.outcome, decision.reason, decision.state, decision.token))
                self.assertIn("ERROR", self.lease.ended)
        self.setUp()
        self.operation.accept = lambda row: {}["a defect of the workload"]
        self.assertEqual(("WRITE_FAILED", "NOT_COMMITTED"), (self.run_cycle().outcome, self.run_cycle().state))
        self.setUp()
        self.lease.fail["commit"] = KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):
            self.run_cycle()
        self.assertEqual(["ERROR"], self.lease.ended)

    def test_a_statement_that_fails_before_begin_is_a_typed_refusal(self):
        self.operation.role = "role statement"
        for sqlstate, outcome in (("57014", "CANCELLED"), (None, "TOPOLOGY_CHANGED"), ("42501", "HISTORY_UNKNOWN")):
            with self.subTest(sqlstate=sqlstate):
                self.lease.fail["role"] = cycle.StatementFailed(sqlstate)
                decision = self.run_cycle()
                self.assertEqual((outcome, sqlstate or "CONNECTION_LOST", "NOT_STARTED"),
                                 (decision.outcome, decision.reason, decision.state))

    def test_a_target_that_is_not_the_designated_writer_writes_nothing(self):
        self.lease.target = "reader"
        decision = self.run_cycle()
        self.assertEqual(("AUTHORITY_UNKNOWN", "NOT_STARTED"), (decision.outcome, decision.state))
        self.assertEqual(["designated"], self.lease.log)

    def test_a_negotiation_of_another_backend_starts_no_write(self):
        self.lease.negotiates(incarnation=incarnation(random="1" * 32))
        decision = self.run_cycle()
        self.assertEqual(("TOPOLOGY_CHANGED", "INCARNATION", "NOT_STARTED"),
                         (decision.outcome, decision.reason, decision.state))
        self.assertNotIn("begin", self.lease.log)

    def test_a_write_without_a_declared_lineage_does_not_start(self):
        self.lease.declared = designation(issued=None)
        decision = self.run_cycle(require_lineage=True)
        self.assertEqual(("AUTHORITY_UNKNOWN", "NOT_STARTED"), (decision.outcome, decision.state))
        self.assertEqual(["designated"], self.lease.log)

    def test_an_arm_that_is_refused_ends_the_transaction_without_the_write(self):
        self.lease.armed = "UNSUPPORTED:LATE_LOAD"
        decision = self.run_cycle()
        self.assertEqual(("UNSUPPORTED:LATE_LOAD", "LATE_LOAD", "NOT_COMMITTED"),
                         (decision.outcome, decision.reason, decision.state))
        self.assertNotIn("write", self.lease.log)
        self.assertEqual(["ERROR"], self.lease.ended)
        self.assertTrue(self.lease.kept)

    def test_a_reason_of_the_state_list_ends_the_kept_result(self):
        self.lease.armed = "UNSUPPORTED:PROTOCOL_UNPROVED"
        self.assertEqual("UNSUPPORTED:PROTOCOL_UNPROVED", self.run_cycle().outcome)
        self.assertFalse(self.lease.kept)

    def test_an_unknown_answer_of_arm_is_a_refusal(self):
        unknown = ("armed", "UNSUPPORTED:BRAND_NEW", "TIMEOUT:LATE_LOAD", ":LATE_LOAD", "", None, 5)
        # Each mode has its own answer, and the one of the other mode says that another arm ran.
        for report, answers in ((False, ("ARMED:7", *unknown)), (True, ("ARMED", "ARMED:07", "ARMED:x", *unknown))):
            for answer in answers:
                with self.subTest(report=report, answer=answer):
                    self.setUp()
                    self.lease.armed = answer
                    decision = self.run_cycle(report=report)
                    self.assertEqual(("UNSUPPORTED:UNKNOWN_ANSWER", "NOT_COMMITTED"),
                                     (decision.outcome, decision.state))
                    self.assertNotIn("write", self.lease.log)

    def test_the_write_must_answer_what_it_should(self):
        self.lease.row = ("UNAVAILABLE:SOMETHING",)
        decision = self.run_cycle()
        self.assertEqual(("WRITE_FAILED", "UNEXPECTED_ANSWER", "NOT_COMMITTED"),
                         (decision.outcome, decision.reason, decision.state))
        self.assertNotIn("commit", self.lease.log)

    def test_a_backend_without_the_transaction_is_noticed_at_every_step(self):
        for step, outcome, state in (("begin", "TOPOLOGY_CHANGED", "NOT_COMMITTED"),
                                     ("arm", "TOPOLOGY_CHANGED", "NOT_COMMITTED"),
                                     ("write", "COMMIT_UNKNOWN", "UNKNOWN"),
                                     ("transaction_id", "TOPOLOGY_CHANGED", "NOT_COMMITTED")):
            with self.subTest(step=step):
                self.setUp()
                self.lease.open_after[step] = False
                decision = self.run_cycle()
                self.assertEqual((outcome, "OUTSIDE_TRANSACTION", state, None),
                                 (decision.outcome, decision.reason, decision.state, decision.token))
                self.assertEqual(step, self.lease.log[-1])
                self.assertEqual("TRANSACTION_STATE", self.lease.ended[0])

    def test_errors_before_commit_are_not_committed(self):
        for step in ("begin", "arm", "write", "transaction_id"):
            for sqlstate, reason in (("23505", "23505"), (None, "CONNECTION_LOST"), ("a text", "SQLSTATE_UNKNOWN")):
                with self.subTest(step=step, sqlstate=sqlstate):
                    self.setUp()
                    self.lease.fail[step] = cycle.StatementFailed(sqlstate)
                    decision = self.run_cycle()
                    self.assertEqual(("WRITE_FAILED", reason, "NOT_COMMITTED"),
                                     (decision.outcome, decision.reason, decision.state))

    def test_nothing_was_started_when_a_statement_before_begin_fails(self):
        self.lease.fail["ready"] = outcomes.Refusal("UNSUPPORTED", "SESSION_BUSY")
        decision = self.run_cycle()
        self.assertEqual(("UNSUPPORTED", "NOT_STARTED"), (decision.outcome, decision.state))
        self.assertEqual([], self.lease.ended)

    def test_a_write_without_a_transaction_id_has_written_nothing(self):
        self.lease.xid = None
        decision = self.run_cycle()
        self.assertEqual(("WRITE_FAILED", "NO_TRANSACTION_ID", "NOT_COMMITTED"),
                         (decision.outcome, decision.reason, decision.state))

    def test_a_generation_that_changes_before_commit_stops_the_write(self):
        self.lease.fail["generation"] = 1
        decision = self.run_cycle()
        self.assertEqual(("TOPOLOGY_CHANGED", "GENERATION", "NOT_COMMITTED"),
                         (decision.outcome, decision.reason, decision.state))
        self.assertNotIn("commit", self.lease.log)

    def test_the_acknowledgement_of_commit_decides_the_state(self):
        for acknowledgement, outcome, state, reason in (
                (("ROLLBACK", ()), "WRITE_FAILED", "NOT_COMMITTED", "ROLLED_BACK"),
                (("COMMIT", ("25P01",)), "COMMIT_UNKNOWN", "UNKNOWN", "NO_TRANSACTION"),
                (("COMMIT", ("01000", "25P01")), "COMMIT_UNKNOWN", "UNKNOWN", "NO_TRANSACTION"),
                (("COMMIT", (None,)), "COMMIT_UNKNOWN", "UNKNOWN", "WARNING_UNREADABLE"),
                (("SELECT 1", ()), "COMMIT_UNKNOWN", "UNKNOWN", "UNKNOWN_ANSWER"),
                ((None, ()), "COMMIT_UNKNOWN", "UNKNOWN", "UNKNOWN_ANSWER")):
            with self.subTest(acknowledgement=acknowledgement):
                self.setUp()
                self.lease.acknowledgement = cycle.Acknowledgement(*acknowledgement)
                decision = self.run_cycle()
                self.assertEqual((outcome, state, reason, None),
                                 (decision.outcome, decision.state, decision.reason, decision.token))
                self.assertNotIn("take", self.lease.log)
                self.assertEqual("ERROR" if outcome == "WRITE_FAILED" else "TRANSACTION_STATE", self.lease.ended[0])

    def test_the_observation_points_of_a_write(self):
        """The suites act at these points, and the audits read what they carry."""
        armed = ["before_arm", "before_write", "before_commit"]
        report = dict(armed="ARMED:7", token=f"R1:7:{ANCHOR.request}:{TOKEN}")
        for options, script, events in (
                ({}, dict(acknowledgement=cycle.Acknowledgement("ROLLBACK")), [*armed, "commit_rolled_back"]),
                ({}, dict(acknowledgement=cycle.Acknowledgement("COMMIT", ("25P01",))), armed),
                ({}, dict(token="UNAVAILABLE:SUBXACT_ABORT"), [*armed, "committed", "before_take", "take_refused"]),
                (dict(report=True), report, ["negotiated", *armed, "committed", "reported", "captured"]),
                (dict(report=True), dict(report, token=f"R1:7:{ANCHOR.request}:UNAVAILABLE:SUBXACT_ABORT"),
                 ["negotiated", *armed, "committed", "reported", "report_refused"])):
            with self.subTest(events=events):
                self.setUp()
                for name, value in script.items():
                    setattr(self.lease, name, value)
                self.run_cycle(**options)
                self.assertEqual(events, self.events)

    def test_a_refusal_after_commit_is_the_reason_of_the_missing_token(self):
        ready = iter([None, outcomes.Refusal("TIMEOUT")])

        def step():
            failure = next(ready)
            if failure is not None:
                raise failure

        self.lease.ready = step
        decision = self.run_cycle()
        self.assertEqual(("COMMITTED_NO_TOKEN", "TIMEOUT", "COMMITTED"),
                         (decision.outcome, decision.reason, decision.state))
        # A refusal that is the outcome itself is not repeated as its reason.
        self.setUp()
        self.lease.fail["ready"] = outcomes.Refusal("TIMEOUT")
        decision = self.run_cycle()
        self.assertEqual(("TIMEOUT", None, "NOT_STARTED"), (decision.outcome, decision.reason, decision.state))

    def test_a_report_that_cannot_be_read_any_more(self):
        self.lease.armed = "ARMED:7"
        for failure, reason in ((outcomes.Refusal("TOPOLOGY_CHANGED", "CONNECTION"), "CONNECTION"),
                                (outcomes.Refusal("EXACT"), "INTERNAL_ERROR"), (KeyError(), "INTERNAL_ERROR")):
            with self.subTest(failure=failure):
                self.lease.fail["reported"] = failure
                decision = self.run_cycle(report=True)
                self.assertEqual(("COMMITTED_NO_TOKEN", reason, "COMMITTED", None),
                                 (decision.outcome, decision.reason, decision.state, decision.token))

    def test_another_warning_is_reported_with_the_committed_write(self):
        self.lease.acknowledgement = cycle.Acknowledgement("COMMIT", ("01000",))
        decision = self.run_cycle()
        self.assertEqual(("EXACT", "COMMITTED", ("01000",)), (decision.outcome, decision.state, decision.warnings))

    def test_an_error_of_commit_leaves_the_state_unknown(self):
        for sqlstate, reason in ((None, "CONNECTION_LOST"), ("57P01", "57P01"), ("40001", "40001")):
            with self.subTest(sqlstate=sqlstate):
                self.setUp()
                self.lease.fail["commit"] = cycle.StatementFailed(sqlstate)
                decision = self.run_cycle()
                self.assertEqual(("COMMIT_UNKNOWN", "UNKNOWN", reason),
                                 (decision.outcome, decision.state, decision.reason))

    def test_a_committed_write_without_a_token_says_why(self):
        """The backend knows the armed transaction and says why it has no token, or the answer is lost."""
        cases = {reason: dict(token="UNAVAILABLE:" + reason) for reason in (
            "NO_SUPPORTED_WRITE", "UNSUPPORTED_EFFECT", "SUBXACT_ABORT", "DURABILITY_UNPROVED",
            "COMMIT_LINKAGE_UNPROVED", "HISTORY_UNKNOWN")}
        cases.update({"57014": dict(fail={"take": cycle.StatementFailed("57014")}),
                      "CONNECTION_LOST": dict(fail={"take": cycle.StatementFailed(None)}),
                      "GENERATION": dict(fail={"generation": 2})})
        for reason, script in cases.items():
            with self.subTest(reason=reason):
                self.setUp()
                self.lease.token = script.get("token", TOKEN)
                self.lease.fail = script.get("fail", {})
                decision = self.run_cycle()
                self.assertEqual(("COMMITTED_NO_TOKEN", reason, "COMMITTED", None),
                                 (decision.outcome, decision.reason, decision.state, decision.token))

    def test_a_delivery_that_does_not_know_the_armed_transaction_leaves_the_state_unknown(self):
        """The backend that acknowledged COMMIT is then not the one that armed the transaction, and it
        can acknowledge COMMIT without a warning: with an open transaction of its own, or with
        messages of this level turned off.  A transaction that was prepared was not committed by COMMIT."""
        answers = {"UNAVAILABLE:NO_TOKEN": "NO_TOKEN", "UNAVAILABLE:REQUEST_MISMATCH": "REQUEST_MISMATCH",
                   "UNAVAILABLE:TWO_PHASE": "TWO_PHASE",
                   "UNAVAILABLE:ABORTED": "ABORTED", "UNAVAILABLE:CONTROLLED_CALL_REQUIRED": "CONTROLLED_CALL_REQUIRED",
                   "UNAVAILABLE:BRAND_NEW": "UNKNOWN_ANSWER", "UNAVAILABLE": "UNKNOWN_ANSWER",
                   "TXA2:garbage": "TOKEN_MISMATCH", None: "UNKNOWN_ANSWER", 7: "UNKNOWN_ANSWER"}
        for answer, reason in answers.items():
            with self.subTest(answer=answer):
                self.setUp()
                self.lease.token = answer
                decision = self.run_cycle()
                self.assertEqual(("COMMIT_UNKNOWN", reason, "UNKNOWN", None),
                                 (decision.outcome, decision.reason, decision.state, decision.token))
                self.assertIn("TRANSACTION_STATE", self.lease.ended)

    def test_a_token_of_another_transaction_is_not_issued_and_proves_no_commit(self):
        self.lease.xid = str(ANCHOR.xid + 1)
        decision = self.run_cycle()
        self.assertEqual(("COMMIT_UNKNOWN", "TOKEN_MISMATCH", None),
                         (decision.outcome, decision.reason, decision.token))
        self.setUp()
        decision = self.run_cycle(request="another-request")
        self.assertEqual(("COMMIT_UNKNOWN", "TOKEN_MISMATCH", None),
                         (decision.outcome, decision.reason, decision.token))

    def test_a_token_of_a_history_that_is_not_declared_is_not_issued(self):
        """The transaction is the client's own and has committed, on a timeline that nobody designated."""
        self.lease.declared.authority.history = lineage.History(ANCHOR.timeline, ((1, 0x3000028),)) \
            if ANCHOR.timeline > 1 else types.SimpleNamespace(tli=2, forks=())
        decision = self.run_cycle()
        self.assertEqual(("COMMITTED_NO_TOKEN", "TOKEN_MISMATCH", "COMMITTED", None),
                         (decision.outcome, decision.reason, decision.state, decision.token))

    def test_a_generation_that_changes_at_delivery_yields_no_dependency(self):
        for report in (False, True):
            with self.subTest(report=report):
                self.setUp()
                self.lease.fail["generation"] = 2
                if report:
                    self.lease.armed, self.lease.token = "ARMED:7", f"R1:7:{ANCHOR.request}:{TOKEN}"
                decision = self.run_cycle(report=report)
                self.assertEqual(("COMMITTED_NO_TOKEN", "GENERATION", "COMMITTED", None),
                                 (decision.outcome, decision.reason, decision.state, decision.token))

    def test_the_delivery_is_judged_before_the_generation(self):
        """Only the delivery can show that another backend acknowledged COMMIT.  A generation that changed
        in the meantime must not keep the cycle from looking at it."""
        for report, answer, reason in ((False, "UNAVAILABLE:NO_TOKEN", "NO_TOKEN"),
                                       (True, f"R1:8:{ANCHOR.request}:{TOKEN}", "NO_REPORT"), (True, "", "NO_REPORT")):
            with self.subTest(report=report, answer=answer):
                self.setUp()
                self.lease.fail["generation"] = 2
                self.lease.armed, self.lease.token = "ARMED:7" if report else "ARMED", answer
                decision = self.run_cycle(report=report)
                self.assertEqual(("COMMIT_UNKNOWN", reason, "UNKNOWN", None),
                                 (decision.outcome, decision.reason, decision.state, decision.token))

    def test_the_backend_is_checked_last_before_commit(self):
        self.run_cycle()
        place = self.lease.log.index("commit")
        self.assertEqual(["revision", "check"], self.lease.log[place - 2:place])

    def test_report_delivery_needs_the_word_the_privilege_and_the_adapter(self):
        self.lease.armed, self.lease.token = "ARMED:7", f"R1:7:{ANCHOR.request}:{TOKEN}"
        decision = self.run_cycle(report=True)
        self.assertEqual(("EXACT", TOKEN, True), (decision.outcome, decision.token, self.lease.report))
        self.assertNotIn("take", self.lease.log)
        for missing in ("capabilities", "privileges", "carries_report"):
            with self.subTest(missing=missing):
                self.setUp()
                if missing == "carries_report":
                    self.lease.carries_report = False
                else:
                    kept = getattr(self.lease.negotiation, missing) - {"token-report", "report"}
                    self.lease.negotiates(**{missing: kept})
                self.assertEqual("EXACT", self.run_cycle(report=True).outcome)
                self.assertFalse(self.lease.report)
                self.assertIn("take", self.lease.log)

    def test_a_report_of_another_arm_is_no_token(self):
        for value in (f"R1:8:{ANCHOR.request}:{TOKEN}", "", None, f"R1:7:other:{TOKEN}"):
            with self.subTest(value=value):
                self.setUp()
                self.lease.armed, self.lease.token = "ARMED:7", value
                decision = self.run_cycle(report=True)
                self.assertEqual(("COMMIT_UNKNOWN", "NO_REPORT", "UNKNOWN"),
                                 (decision.outcome, decision.reason, decision.state))

    def test_a_report_is_judged_before_the_session_that_brought_it(self):
        """The report came with the answer to COMMIT.  An adapter that notices a lost connection right
        after it must not turn a report that disproves the commit into a committed write."""
        for sequence, expected in ((8, ("COMMIT_UNKNOWN", "NO_REPORT", "UNKNOWN")),
                                   (7, ("COMMITTED_NO_TOKEN", "CONNECTION", "COMMITTED"))):
            with self.subTest(sequence=sequence):
                self.setUp()
                self.lease.armed, self.lease.token = "ARMED:7", f"R1:{sequence}:{ANCHOR.request}:{TOKEN}"

                def lost(step):
                    def look():
                        step()
                        if "commit" in self.lease.log:
                            raise outcomes.Refusal("TOPOLOGY_CHANGED", "CONNECTION")
                    return look

                self.lease.check, self.lease.ready = lost(self.lease.check), lost(self.lease.ready)
                decision = self.run_cycle(report=True)
                self.assertEqual(expected, (decision.outcome, decision.reason, decision.state))

    def test_a_writer_role_is_checked_before_begin(self):
        self.operation.role = "role statement"
        self.lease.role_answer = cycle.RoleAnswer(self.lease.incarnation, True, True)
        decision = self.run_cycle()
        self.assertEqual(("UNSUPPORTED:WRITER_ROLE", "NOT_STARTED"), (decision.outcome, decision.state))
        self.assertNotIn("begin", self.lease.log)


class SeparationTests(unittest.TestCase):
    """The core knows no driver, transport, statement text, bound or diagnostics."""

    ALLOWED = {
        "outcomes": {"re", "contextlib", "dataclasses"},
        "protected_cycle": {"dataclasses", "typing", "lineage", "negotiation", "outcomes", "token_report"},
        "backend_lease": {"contextlib", "datetime", "threading", "contract_sql", "lineage", "negotiation",
                          "outcomes", "protected_cycle"},
        "registered_read": {"decimal", "json", "outcomes"},
        "request_bounds": {"math", "os", "threading", "time", "contextlib"},
        "cycle_counters": {"re", "threading"},
    }

    def imports(self, module):
        tree = ast.parse((ROOT / "lab" / f"{module}.py").read_text())
        names = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                names.add(node.module.split(".")[0])
        return names

    def test_each_part_imports_only_what_it_may_know(self):
        for module, allowed in self.ALLOWED.items():
            with self.subTest(module=module):
                self.assertLessEqual(self.imports(module), allowed)

    def test_the_core_has_no_statement_text_and_names_no_transport(self):
        tree = ast.parse((ROOT / "lab" / "protected_cycle.py").read_text())
        documentation = {id(node.body[0].value) for node in ast.walk(tree)
                         if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef)) and ast.get_docstring(node)}
        words = {node.value for node in ast.walk(tree) if isinstance(node, ast.Constant) and
                 isinstance(node.value, str) and id(node) not in documentation}
        words |= {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
        words |= {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
        for foreign in ("select ", "begin ", "address", "host", "socket", "certificate", "deadline",
                        "watchdog", "queue", "diagnostic", "cursor", "connection"):
            with self.subTest(foreign=foreign):
                self.assertEqual([], [word for word in words - {"CONNECTION_LOST"} if foreign in word.lower()])


if __name__ == "__main__":
    unittest.main()
