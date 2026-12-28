"""TXA-61: what every audit checks about the outcome of the protected cycle, for both callers.
Each check is shown to fail on evidence of the defect that it looks for.  No server is needed."""

import pathlib
import sys
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))
try:
    import audit_core as core
finally:
    sys.path.remove(str(ROOT / "lab"))

RECEIPT, ROWS = ["r-1", "op-r-1", 700], [[7, 1007]]
HOME = dict(system=7, database=5, pid=4242, started_us=81, random="ab" * 16)
SNAPSHOTS = dict(receipt=dict(phase="snapshot", receipts={"r-1": RECEIPT}),
                 application=dict(phase="application_snapshot", rows=ROWS))
VALUES = dict(receipt=RECEIPT, application=ROWS)
WRITING = ("before_arm", "before_write", "before_commit", "committed", "before_take", "captured")
TOKEN = "TXA1:v2:exact:7:5:1:700:0/10:0/20:9:" + "0" * 32 + ":r-1"


def observed(stage="initial", answer="COVERED", incarnation=HOME):
    return dict(phase="replay", stage=stage, local_outcome=answer, observation=dict(incarnation=incarnation))


def read(caller="receipt", **changes):
    row = dict(request="r-1", outcome="SATISFIED", core="SATISFIED", reason=None, state=None, in_time=True,
               incarnation=HOME, binding="issuing-lineage", warnings=[], value=VALUES[caller],
               trace=[observed(), SNAPSHOTS[caller], observed("release")])
    return dict(row, **changes)


def waited(status, answer="BEHIND"):
    return [observed(answer=answer), dict(phase="wait_started"), dict(phase="wait_finished", status=status)]


# The steps behind the decisions that only certain steps lead to.
LED_TO = dict(DIVERGED=[observed(answer="HISTORY_UNKNOWN"), dict(phase="preliminary", verdict="DIVERGED")],
              BEHIND=[observed(answer="BEHIND"), dict(phase="preliminary", verdict="BEHIND")],
              TIMEOUT=waited("timeout"))


def refused(outcome, **changes):
    decided = changes.get("core", outcome)
    trace = dict(trace=LED_TO[decided]) if decided in LED_TO else {}
    return read(**dict(dict(outcome=outcome, core=outcome, value=None, reason="WHY", **trace), **changes))


def not_served(outcome, **changes):
    """A request that was refused before its cycle began."""
    return refused(outcome, **dict(dict(core=None, binding=None, incarnation=None, trace=[]), **changes))


def not_written(outcome, state, **changes):
    return written(outcome, state, 0, **dict(dict(core=None, binding=None, incarnation=None), **changes))


def step(name):
    known = {} if name in WRITING[:2] else dict(xid=700)
    return dict(phase=name, request="r-1", **known)


def written(outcome, state, steps=None, **changes):
    """A write whose cycle took the first `steps` observed steps."""
    default = {"NOT_STARTED": 0, "NOT_COMMITTED": 2, "UNKNOWN": 3}.get(state, 6)
    row = dict(request="r-1", outcome=outcome, core=outcome, state=state, in_time=True, incarnation=HOME,
               binding="issuing-lineage", warnings=[], token=TOKEN if outcome == "EXACT" else None,
               reason=None if outcome == "EXACT" else "WHY",
               trace=[step(name) for name in WRITING[:default if steps is None else steps]])
    return dict(row, **changes)


def effect(caller="receipt", xid="700"):
    return dict(value=VALUES[caller], xid=xid)


def codes(findings):
    return [code for code, _ in findings]


def of_read(row, **options):
    """A row that came late belongs to a suite with near deadlines."""
    return core.read_findings(row, row["trace"], **dict(dict(timed=not row.get("in_time")), **options))


def of_write(row, effects, **options):
    return core.write_findings(row, row["trace"], effects, **dict(dict(timed=not row.get("in_time")), **options))


class ReadTests(unittest.TestCase):
    def test_a_result_that_follows_from_its_cycle_has_no_finding(self):
        released = [observed("after_wait"), SNAPSHOTS["receipt"], observed("release")]
        for row in (read(), read("application"), read(trace=waited("success") + released), refused("DIVERGED"),
                    # A node that has not reached the timeline of the token does not know it yet.
                    read(trace=waited("success", "HISTORY_UNKNOWN") + released),
                    refused("BEHIND"), refused("BEHIND", trace=waited("success") + [observed("after_wait", "BEHIND")]),
                    refused("BEHIND", trace=[observed(answer="HISTORY_UNKNOWN"), dict(phase="preliminary")]),
                    refused("TIMEOUT"), refused("TIMEOUT", trace=[observed()], in_time=False),
                    refused("DIVERGED", trace=[observed(answer="BEHIND"), observed("after_wait", "HISTORY_UNKNOWN"),
                                               dict(phase="preliminary")]),
                    refused("TIMEOUT", in_time=False), refused("UNSUPPORTED:READER_ROLE", reason="READER_ROLE"),
                    refused("TIMEOUT", core="SATISFIED", in_time=False)):
            with self.subTest(row=row["outcome"], core=row["core"]):
                self.assertEqual([], of_read(row))

    def test_a_refusal_by_the_workload_alone_is_a_finding(self):
        # The cycle would have released these rows to a caller without a check of its own.
        self.assertEqual(["workload-refusal"], codes(of_read(
            refused("HISTORY_UNKNOWN", core="SATISFIED", reason="RECEIPT_MISMATCH"))))

    def test_a_result_better_than_its_cycle_is_a_finding(self):
        for decided in ("BEHIND", "TOPOLOGY_CHANGED"):
            row = read(core=decided, trace=LED_TO.get(decided, read()["trace"]))
            with self.subTest(core=decided):
                self.assertEqual(["core-differs"], codes(of_read(row)))
        # A workload may refuse the rows.  It cannot say that the write is lost.
        self.assertEqual(["core-differs"], codes(of_read(read(outcome="DIVERGED", value=None))))
        # A cycle that refused left the workload nothing to refuse.
        self.assertEqual(["core-differs"], codes(of_read(
            refused("HISTORY_UNKNOWN", core="BEHIND", reason="RECEIPT_MISMATCH", trace=LED_TO["BEHIND"]))))

    def test_a_cycle_that_ran_has_a_decision(self):
        """A client that loses the decision of its cycle would hide a refusal by the workload alone."""
        for row in (read(core=None), refused("HISTORY_UNKNOWN", core=None), not_served("REJECTED", trace=[observed()]),
                    not_served("REJECTED", trace=core.UNTRACED), not_served("SATISFIED")):
            with self.subTest(outcome=row["outcome"], trace=row["trace"]):
                self.assertEqual(["no-decision"], codes(of_read(row)))

    def test_only_a_cycle_can_say_something_about_the_write(self):
        """No request is told that its write is there, or lost, before anything was compared."""
        for outcome in ("SATISFIED", "DIVERGED"):
            with self.subTest(outcome=outcome):
                row = not_served(outcome)
                self.assertEqual(["no-decision"], codes(of_read(row, early={f"{outcome}:WHY"})))
        self.assertIn("no-decision", codes(of_write(not_written("EXACT", "COMMITTED"), [effect()],
                                                    early={"EXACT:None"})))

    def test_only_a_request_that_the_suite_names_is_refused_before_its_cycle(self):
        """Evidence that lost the decision, the steps and the backend of a cycle looks like such a request."""
        for row, findings in ((not_served("REJECTED", reason="READ_QUEUE"), of_read),
                              (not_served("AUTHORITY_UNKNOWN", reason="CONNECTION", in_time=None), of_read),
                              (not_served("UNSUPPORTED:3F000", reason="3F000"), of_read),
                              (not_written("UNSUPPORTED", "NOT_STARTED", reason="LEASE_BUSY"),
                               lambda row, **options: of_write(row, [], **options))):
            answer = f"{row['outcome'].partition(':')[0]}:{row['reason']}"
            with self.subTest(answer=answer):
                self.assertEqual([], findings(row, early={answer}))
                self.assertEqual([], findings(row, early=[answer, "TIMEOUT:DEADLINE"]))
                self.assertEqual(["no-cycle"], codes(findings(row)))
                for early in ({"TIMEOUT:DEADLINE"}, {f"{answer}:X"}, {row["outcome"].partition(":")[0]}):
                    self.assertEqual(["no-cycle"], codes(findings(row, early=early)))

    def test_steps_that_are_missing_from_the_evidence_are_a_finding(self):
        """A suite says that it keeps none.  Evidence that lost them cannot pass for such a suite."""
        for outcome in ("SATISFIED", "TOPOLOGY_CHANGED"):
            for trace in (None, {}, "replay", []):
                with self.subTest(outcome=outcome, trace=trace):
                    self.assertEqual(["no-trace"], codes(of_read(refused(outcome, trace=trace))))
            self.assertEqual([], of_read(refused(outcome, trace=core.UNTRACED)))
        for row in (not_served("REJECTED", trace=None), read(core=None, trace=None)):
            self.assertEqual(["no-trace"], codes(of_read(row)))
        for outcome, state in (("EXACT", "COMMITTED"), ("WRITE_FAILED", "NOT_COMMITTED")):
            row = written(outcome, state, trace=None)
            effects = [effect()] if state == "COMMITTED" else []
            self.assertEqual(["no-trace"], codes(of_write(row, effects)))
            self.assertEqual(["no-trace"], codes(of_write(row, effects, state=state)))

    def test_a_decision_follows_from_the_observations_of_its_cycle(self):
        """What a node answered about the dependency decides, and in the right order."""
        row, release, unknown = SNAPSHOTS["receipt"], observed("release"), "HISTORY_UNKNOWN"
        for trace in ([row], [observed(), row], [row, release], [observed(answer="BEHIND"), row, release],
                      [observed(answer=unknown), row, release], [observed(), row, observed("release", "BEHIND")],
                      [observed(), row, observed("release", None)], [observed(answer=None), row, release],
                      [observed(answer="BEHIND"), observed("after_wait", "BEHIND"), row, release]):
            for changes in ({}, dict(outcome="TIMEOUT", value=None, reason="DEADLINE", in_time=False)):
                with self.subTest(trace=trace, **changes):
                    self.assertEqual(["steps-differ"], codes(of_read(read(trace=trace, **changes))))
        for trace in ([observed()], [observed(), dict(phase="preliminary")], [observed(answer=unknown)],
                      [observed(answer=unknown), observed("after_wait"), dict(phase="preliminary")],
                      [dict(phase="preliminary")]):
            with self.subTest(trace=trace):
                self.assertEqual(["steps-differ"], codes(of_read(refused("DIVERGED", trace=trace))))

    def test_the_last_step_of_a_cycle_decides_where_it_failed(self):
        """A wait that did not succeed and a statement that ended with an error were the end of the cycle."""
        failed = lambda sqlstate: [observed(), dict(phase="read_error", sqlstate=sqlstate)]
        lost = [None, "08006", "57P01", "57P02", "40001"]
        for trace, decided in ((waited("timeout"), "TIMEOUT"), (waited("not in recovery"), "TOPOLOGY_CHANGED"),
                               (waited("other"), "HISTORY_UNKNOWN"), (waited(None), "HISTORY_UNKNOWN"),
                               (failed("57014"), "CANCELLED"), (failed("42501"), "HISTORY_UNKNOWN"),
                               *((failed(sqlstate), "TOPOLOGY_CHANGED") for sqlstate in lost)):
            for named in ("TIMEOUT", "TOPOLOGY_CHANGED", "HISTORY_UNKNOWN", "CANCELLED", "BEHIND", "REJECTED"):
                for changes in ({}, dict(outcome="TIMEOUT", in_time=False)):
                    with self.subTest(trace=trace[-1], named=named, **changes):
                        self.assertEqual([] if named == decided else ["steps-differ"], codes(of_read(
                            dict(refused(named, trace=trace), **changes))))

    def test_a_node_that_is_behind_has_said_so(self):
        for trace in ([observed()], waited("success") + [observed("after_wait")], [observed(answer=None)],
                      [dict(phase="issuing_lineage", matched=True)]):
            with self.subTest(trace=trace):
                self.assertEqual(["steps-differ"], codes(of_read(refused("BEHIND", trace=trace))))

    def test_only_a_wait_and_a_near_deadline_time_out(self):
        for trace in ([observed()], [observed(answer="BEHIND"), dict(phase="preliminary")], waited("success")):
            with self.subTest(trace=trace[-1]):
                row = refused("TIMEOUT", trace=trace)
                self.assertEqual(["steps-differ"], codes(of_read(row)))
                self.assertEqual([], of_read(row, timed=True))

    def test_every_result_carries_the_whole_envelope(self):
        for name in core.ENVELOPE:
            for row, findings in ((read(), of_read), (written("EXACT", "COMMITTED"), lambda row, **options: of_write(
                    row, [effect()], **options))):
                del row[name]
                with self.subTest(missing=name):
                    self.assertEqual(["no-envelope"], codes(findings(row))[:1])

    def test_a_result_says_which_warnings_came(self):
        """An empty list says that none came.  Anything else leaves it open."""
        for warnings in (None, "", {}, 0):
            with self.subTest(warnings=warnings):
                self.assertEqual(["no-envelope"], codes(of_read(read(warnings=warnings))))
                self.assertEqual(["no-envelope"], codes(of_read(not_served("REJECTED", warnings=warnings))))
                self.assertEqual(["no-envelope"], codes(of_write(written("EXACT", "COMMITTED", warnings=warnings),
                                                                 [effect()])))

    def test_an_outcome_outside_the_contract_is_a_finding(self):
        for changes in (dict(outcome=None), dict(outcome="FINE"), dict(outcome="FINE", core="FINE"), dict(core="FINE"),
                        dict(outcome="EXACT", core="EXACT"), dict(outcome="WRITE_FAILED:X", core="WRITE_FAILED:X")):
            with self.subTest(**changes):
                self.assertIn("unknown-outcome", codes(of_read(dict(refused("BEHIND"), **changes))))
        for outcome in ("SATISFIED", "DIVERGED", "BEHIND", "FINE"):
            with self.subTest(outcome=outcome):
                self.assertIn("unknown-outcome", codes(of_write(written(outcome, "NOT_COMMITTED"), [])))

    def test_a_refusal_says_why_unless_an_observation_of_the_node_does(self):
        """What the comparison of the dependency with an observation found has no other reason."""
        unobserved = [dict(phase="issuing_lineage", matched=False)]
        for outcome in ("BEHIND", "NOT_COVERED", "HISTORY_UNKNOWN", "TOPOLOGY_CHANGED", "AUTHORITY_UNKNOWN",
                        "CLUSTER_MISMATCH", "INVALID_TOKEN", "UNSUPPORTED"):
            for reason in (None, ""):
                with self.subTest(outcome=outcome, reason=reason):
                    self.assertEqual([], of_read(refused(outcome, reason=reason)))
                    if outcome != "BEHIND":
                        self.assertEqual(["no-reason"], codes(of_read(refused(outcome, reason=reason,
                                                                              trace=unobserved))))
                        self.assertEqual(["no-reason"], codes(of_read(refused(outcome, reason=reason,
                                                                              trace=core.UNTRACED))))
        # The client itself gives these, whatever the node has answered.
        for outcome in ("TIMEOUT", "CANCELLED", "REJECTED"):
            self.assertEqual(["no-reason"], codes(of_read(refused(outcome, reason=None))))
        late = dict(refused("DIVERGED", reason=None), outcome="TIMEOUT", in_time=False)
        self.assertEqual(["no-reason"], codes(of_read(late)))
        for row in (read(), refused("DIVERGED", reason=None)):
            self.assertEqual([], of_read(row))

    def test_a_late_result_must_be_a_timeout(self):
        self.assertEqual(["core-differs"], codes(of_read(read(in_time=False))))
        self.assertEqual(["core-differs"], codes(of_read(refused("DIVERGED", in_time=False))))
        # This is not the refusal of a workload, which the suites report as a known limitation.
        self.assertEqual(["core-differs"], codes(of_read(
            refused("HISTORY_UNKNOWN", core="SATISFIED", reason="RECEIPT_MISMATCH", in_time=False))))

    def test_a_suite_without_near_deadlines_has_no_late_result(self):
        for row in (refused("TIMEOUT", in_time=False), not_served("REJECTED", in_time=False)):
            self.assertEqual(["in-time-untrue"], codes(of_read(row, timed=False, early={"REJECTED:WHY"})))
        for row, effects in ((written("EXACT", "COMMITTED", in_time=False), [effect()]),
                             (written("TIMEOUT", "NOT_COMMITTED", in_time=False), [])):
            self.assertEqual(["in-time-untrue"], codes(of_write(row, effects, timed=False)))

    def test_a_result_of_a_cycle_says_whether_it_was_in_time(self):
        for value in (None, "yes", 1):
            with self.subTest(in_time=value):
                self.assertIn("no-deadline", codes(of_read(refused("TIMEOUT", in_time=value))))
                self.assertIn("no-deadline", codes(of_write(written("EXACT", "COMMITTED", in_time=value), [effect()])))

    def test_a_refusal_carries_no_value(self):
        self.assertEqual(["value-with-refusal"], codes(of_read(refused("BEHIND", value=RECEIPT))))
        self.assertEqual(["value-with-refusal"], codes(of_read(refused("BEHIND", value=[]))))

    def test_a_dependency_without_its_lineage_is_a_finding(self):
        for binding in ("none", None):
            with self.subTest(binding=binding):
                self.assertEqual(["unbound-read"], codes(of_read(read(binding=binding))))
                self.assertEqual([], of_read(read(binding=binding), bound=False))

    def test_a_cycle_that_refused_a_dependency_for_its_missing_lineage_had_nothing_to_bind(self):
        self.assertEqual([], of_read(refused("INVALID_TOKEN", reason="BINDING", binding=None, trace=[])))
        self.assertEqual(["unbound-read"], codes(of_read(refused("AUTHORITY_UNKNOWN", binding=None))))


class LeaseTests(unittest.TestCase):
    """The record names the whole backend, and the observations of the cycle come from that one."""

    def both(self, expected, incarnation, trace=None, **options):
        for row, findings in ((read(), of_read), (written("EXACT", "COMMITTED"), lambda row, **options: of_write(
                row, [effect()], **options))):
            row = dict(row, incarnation=incarnation, trace=(trace or []) + row["trace"])
            with self.subTest(outcome=row["outcome"], incarnation=incarnation):
                self.assertEqual(expected, codes(findings(row, **options)))

    def test_a_backend_that_is_not_recorded_whole_is_a_finding(self):
        partial = {name: value for name, value in HOME.items() if name != "random"}
        for incarnation in (None, 4242, {}, partial, dict(HOME, random=None), dict(HOME, random=""), dict(HOME, more=1),
                            dict(HOME, pid=0), dict(HOME, pid=4242.0), dict(HOME, system=True),
                            dict(HOME, started_us=-1)):
            self.both(["no-incarnation"], incarnation)

    def test_an_observation_of_another_backend_is_a_finding(self):
        for other in (dict(HOME, random="cd" * 16), dict(HOME, started_us=82), dict(HOME, pid=1), None):
            self.both(["foreign-observation"], HOME, [dict(phase="other", observation=dict(incarnation=other))])
        self.both(["foreign-observation"], HOME, [dict(phase="other", observation={})])
        self.both(["foreign-observation"], HOME, [dict(phase="other", observation=None)])

    def test_the_backend_of_the_suites_own_evidence_is_the_recorded_one(self):
        self.both([], HOME, backend=4242)
        self.both(["other-backend"], HOME, backend=4243)


class OwnWriteTests(unittest.TestCase):
    def test_the_value_of_the_requests_own_write_has_no_finding(self):
        for caller in ("receipt", "application"):
            with self.subTest(caller=caller):
                for row in (read(caller), read(caller, token=TOKEN)):
                    self.assertEqual([], core.own_write_findings(row, row["trace"], [effect(caller)], 700))

    def test_a_transaction_id_is_compared_without_its_epoch(self):
        # A row carries the low 32 bits of the ID of the transaction that wrote it.
        row = read("application")
        self.assertEqual([], core.own_write_findings(row, row["trace"], [effect("application")], 2 ** 32 + 700))

    def test_each_deviation_is_a_false_satisfied(self):
        for caller, other in (("receipt", ["r-1", "op-r-1", 701]), ("application", [[7, 1]])):
            held = SNAPSHOTS[caller]
            missing = (dict(held, receipts={}) if caller == "receipt" else dict(held, rows=[]))
            for name, row, effects, xid in (
                    ("another value released", read(caller, value=other), [effect(caller)], 700),
                    ("nothing in the snapshot", read(caller, trace=[missing]), [effect(caller)], 700),
                    ("no snapshot", read(caller, trace=[]), [effect(caller)], 700),
                    ("no trace", read(caller, trace=None), [effect(caller)], 700),
                    ("no row on the writer", read(caller), [], 700),
                    ("two rows on the writer", read(caller), [effect(caller)] * 2, 700),
                    ("another value on the writer", read(caller), [dict(effect(caller), value=other)], 700),
                    ("another transaction", read(caller), [effect(caller)], 701),
                    ("a dependency on another transaction", read(caller, token=TOKEN.replace(":700:", ":701:")),
                     [effect(caller)], 700),
                    ("a dependency of another request", read(caller, token=TOKEN[:-1] + "2"), [effect(caller)], 700),
                    ("no dependency", read(caller, token=None), [effect(caller)], 700),
                    ("no transaction", read(caller), [effect(caller)], None)):
                with self.subTest(caller=caller, name=name):
                    self.assertEqual(["false-satisfied"], codes(core.own_write_findings(
                        row, row["trace"], effects, xid))[:1])

    def test_nothing_agrees_with_nothing(self):
        """A read that released no value, held none and finds none on the writer proves nothing."""
        for caller, empty in (("receipt", dict(receipts={})), ("receipt", dict(receipts=None)),
                              ("application", dict(rows=[]))):
            row, nothing = read(caller, value=None), [dict(effect(caller), value=None)]
            for trace in ([], [dict(SNAPSHOTS[caller], **empty)]):
                with self.subTest(caller=caller, trace=trace):
                    self.assertEqual(["false-satisfied"], codes(core.own_write_findings(row, trace, nothing, 700)))


class WriteTests(unittest.TestCase):
    def test_a_state_that_agrees_with_the_writer_has_no_finding(self):
        for row, effects in ((written("EXACT", "COMMITTED"), [effect()]),
                             (written("COMMITTED_NO_TOKEN", "COMMITTED"), [effect()]),
                             (written("COMMIT_UNKNOWN", "UNKNOWN"), [effect()]),
                             (written("COMMIT_UNKNOWN", "UNKNOWN"), []),
                             (written("COMMIT_UNKNOWN", "UNKNOWN", 5), []),
                             (written("COMMIT_UNKNOWN", "UNKNOWN", 2, reason="OUTSIDE_TRANSACTION"), [effect()]),
                             (written("WRITE_FAILED", "NOT_COMMITTED"), []),
                             (written("TOPOLOGY_CHANGED", "NOT_COMMITTED", 0), []),
                             (written("TOPOLOGY_CHANGED", "NOT_COMMITTED", 3), []),
                             (written("TIMEOUT", "NOT_STARTED"), []),
                             (written("TIMEOUT", "NOT_COMMITTED", core="WRITE_FAILED", in_time=False), []),
                             (written("EXACT", "COMMITTED", in_time=False), [effect()]),
                             (not_written("AUTHORITY_UNKNOWN", None, in_time=None), [])):
            with self.subTest(outcome=row["outcome"], state=row["state"], trace=len(row["trace"])):
                self.assertEqual([], of_write(row, effects, early={"AUTHORITY_UNKNOWN:WHY"}))

    def test_a_decision_of_a_late_write_agrees_with_its_state(self):
        """The outcome became TIMEOUT.  What the cycle had decided still says whether it committed."""
        for decided in ("EXACT", "COMMITTED_NO_TOKEN", "COMMIT_UNKNOWN"):
            with self.subTest(core=decided):
                self.assertEqual(["state-differs"], codes(of_write(
                    written("TIMEOUT", "NOT_COMMITTED", core=decided, in_time=False), [])))

    def test_a_state_that_the_writer_contradicts_is_a_finding(self):
        for row, effects in ((written("EXACT", "COMMITTED"), []), (written("EXACT", "COMMITTED"), [effect()] * 2),
                             (written("WRITE_FAILED", "NOT_COMMITTED"), [effect()]),
                             (written("TIMEOUT", "NOT_STARTED"), [effect()]),
                             (not_written("REJECTED", None), [effect()])):
            with self.subTest(outcome=row["outcome"], state=row["state"]):
                self.assertEqual(["state-untrue"], codes(of_write(row, effects, early={"REJECTED:WHY"})))

    def test_an_outcome_with_the_state_of_another_one_is_a_finding(self):
        for outcome, state in (("EXACT", "UNKNOWN"), ("COMMIT_UNKNOWN", "NOT_COMMITTED"),
                               ("COMMITTED_NO_TOKEN", "UNKNOWN"), ("EXACT", None)):
            with self.subTest(outcome=outcome, state=state):
                self.assertIn("state-differs", codes(of_write(written(outcome, state), [])))
        for state in ("COMMITTED", "UNKNOWN"):
            with self.subTest(outcome="TIMEOUT", state=state):
                self.assertIn("state-differs", codes(of_write(written("TIMEOUT", state), [effect()])))

    def test_a_state_that_the_steps_of_the_cycle_exclude_is_a_finding(self):
        """The trace shows how far the write came: whether BEGIN was answered, and COMMIT acknowledged."""
        for row, effects in ((written("WRITE_FAILED", "NOT_STARTED", 1), []),
                             (written("WRITE_FAILED", "NOT_STARTED", 3), []),
                             (written("COMMIT_UNKNOWN", "UNKNOWN", 0), []),
                             (written("COMMIT_UNKNOWN", "UNKNOWN", 2), []),
                             (written("COMMIT_UNKNOWN", "UNKNOWN", 1, reason="OUTSIDE_TRANSACTION"), []),
                             (written("COMMIT_UNKNOWN", "UNKNOWN", 4), []),
                             (written("COMMITTED_NO_TOKEN", "COMMITTED", 3), [effect()]),
                             (written("WRITE_FAILED", "NOT_COMMITTED", 4), []),
                             (written("COMMIT_UNKNOWN", "UNKNOWN", 3, trace=[
                                 dict(phase=name) for name in (*WRITING[:3], "commit_rolled_back")]), []),
                             (written("AUTHORITY_UNKNOWN", None, 1, core=None, in_time=None, incarnation=None), [])):
            with self.subTest(outcome=row["outcome"], state=row["state"], trace=len(row["trace"])):
                self.assertIn("state-differs", codes(of_write(row, effects)))

    def test_the_suites_own_evidence_can_name_the_state(self):
        row = written("WRITE_FAILED", "NOT_COMMITTED", trace=core.UNTRACED)
        self.assertEqual([], of_write(row, [], state="NOT_COMMITTED"))
        self.assertEqual(["state-differs"], codes(of_write(row, [], state="NOT_STARTED")))
        # The trace has to allow that state as well.
        row = written("WRITE_FAILED", "NOT_COMMITTED")
        self.assertEqual([], of_write(row, [], state="NOT_COMMITTED"))
        self.assertEqual(["state-differs"], codes(of_write(dict(row, state="NOT_STARTED"), [], state="NOT_STARTED")))

    def test_a_refused_write_without_a_trace_or_a_state_to_expect_proves_nothing(self):
        for outcome, state in (("WRITE_FAILED", "NOT_COMMITTED"), ("COMMIT_UNKNOWN", "UNKNOWN")):
            row = written(outcome, state, trace=core.UNTRACED)
            self.assertEqual(["no-trace"], codes(of_write(row, [])))
        self.assertEqual([], of_write(written("EXACT", "COMMITTED", trace=core.UNTRACED), [effect()]))

    def test_a_write_without_a_token_says_why(self):
        for outcome, state in (("COMMITTED_NO_TOKEN", "COMMITTED"), ("COMMIT_UNKNOWN", "UNKNOWN"),
                               ("WRITE_FAILED", "NOT_COMMITTED"), ("TOPOLOGY_CHANGED", "NOT_STARTED"),
                               ("TIMEOUT", "NOT_STARTED"), ("AUTHORITY_UNKNOWN", "NOT_STARTED"),
                               ("UNSUPPORTED:LATE_LOAD", "NOT_COMMITTED")):
            for reason in (None, ""):
                with self.subTest(outcome=outcome, reason=reason):
                    self.assertEqual(["no-reason"], codes(of_write(
                        written(outcome, state, reason=reason), [effect()] if state == "COMMITTED" else [])))

    def test_the_outcome_of_a_write_follows_from_its_cycle(self):
        for changes in (dict(core="WRITE_FAILED"), dict(core="WRITE_FAILED", in_time=True, outcome="TIMEOUT"),
                        dict(in_time=False)):
            row = written("TOPOLOGY_CHANGED", "NOT_COMMITTED", **changes) if "outcome" not in changes else \
                dict(written("TIMEOUT", "NOT_COMMITTED"), **changes)
            with self.subTest(**changes):
                self.assertEqual(["core-differs"], codes(of_write(row, [])))
        self.assertEqual(["core-differs"], codes(of_write(
            written("COMMITTED_NO_TOKEN", "COMMITTED", core="EXACT"), [effect()])))
        self.assertEqual(["no-decision"], codes(of_write(written("WRITE_FAILED", "NOT_COMMITTED", core=None), [])))
        self.assertEqual(["no-decision"], codes(of_write(written("EXACT", "COMMITTED", 0, core=None, trace=[]),
                                                         [effect()]))[:1])

    def test_a_token_belongs_to_exact_and_to_nothing_else(self):
        self.assertEqual(["token-differs"], codes(of_write(
            written("COMMITTED_NO_TOKEN", "COMMITTED", token="TXA1"), [effect()])))
        self.assertEqual(["token-differs"], codes(of_write(
            written("EXACT", "COMMITTED", token=None), [effect()])))

    def test_a_token_is_about_the_write_of_its_cycle(self):
        for name, token in (("another cluster", TOKEN.replace(":7:", ":8:")),
                            ("another database", TOKEN.replace(":5:", ":6:")),
                            ("another transaction", TOKEN.replace(":700:", ":701:")),
                            ("another request", TOKEN[:-1] + "2"), ("no token", "TXA1")):
            for changes in ({}, dict(trace=core.UNTRACED)):
                if name == "another transaction" and changes:
                    continue  # only the steps know the transaction
                with self.subTest(name=name, **changes):
                    self.assertEqual({"token-differs"}, set(codes(of_write(
                        written("EXACT", "COMMITTED", token=token, **changes), [effect()]))))
        # A client that does not ask for the transaction ID has nothing to compare.
        trace = [dict(item, xid=None) for item in written("EXACT", "COMMITTED")["trace"]]
        self.assertEqual([], of_write(written("EXACT", "COMMITTED", trace=trace), [effect()]))

    def test_a_token_was_delivered_and_bound_to_its_lineage(self):
        self.assertEqual(["no-delivery"], codes(of_write(written("EXACT", "COMMITTED", 5), [effect()])))
        for binding in (None, "none"):
            self.assertEqual(["unbound-write"], codes(of_write(
                written("EXACT", "COMMITTED", binding=binding), [effect()])))


class RecordTests(unittest.TestCase):
    """The token names the place of the COMMIT record that the server wrote."""

    def test_the_place_that_the_token_names_is_the_one_of_the_record(self):
        self.assertEqual([], core.record_findings(TOKEN, 0x10, 0x20))
        far = TOKEN.replace(":0/10:0/20:", ":1A/FFFFFFD8:1B/0:")
        self.assertEqual([], core.record_findings(far, 0x1AFFFFFFD8, 0x1B00000000))
        for token, start, end in ((TOKEN, 0x11, 0x20), (TOKEN, 0x10, 0x21), (TOKEN, 0x20, 0x10), (far, 0x10, 0x20),
                                  (TOKEN.replace(":0/10:", ":0/00000010:"), 0x10, 0x20), ("TXA1", 0x10, 0x20),
                                  (None, 0x10, 0x20)):
            with self.subTest(token=token, start=start, end=end):
                self.assertEqual(["other-record"], codes(core.record_findings(token, start, end)))

    def test_a_token_without_a_whole_record_is_a_finding(self):
        for start, end in ((None, None), (0x10, None), (None, 0x20)):
            with self.subTest(start=start, end=end):
                self.assertEqual(["no-record"], codes(core.record_findings(TOKEN, start, end)))


class TimingTests(unittest.TestCase):
    """What a result says about its deadline, against the clock of the driver."""

    def test_a_result_agrees_with_the_drivers_clock(self):
        for in_time, finished in ((True, 2.0), (True, 3.25), (False, 3.0), (False, 9.0), (None, 9.0)):
            with self.subTest(in_time=in_time, finished=finished):
                self.assertEqual([], core.timing_findings(read(in_time=in_time), finished, 3.0, 0.25, 1.0))

    def test_a_late_result_that_says_in_time_and_an_early_one_that_says_late_are_findings(self):
        for in_time, finished in ((True, 3.26), (False, 2.9)):
            with self.subTest(in_time=in_time, finished=finished):
                self.assertEqual(["in-time-untrue"], codes(core.timing_findings(
                    read(in_time=in_time), finished, 3.0, 0.25, 1.0)))

    def test_a_timeout_comes_at_the_deadline_or_when_only_the_reserve_is_left(self):
        refused = dict(read(outcome="TIMEOUT"), in_time=True)
        for finished in (1.75, 2.0, 3.1):
            with self.subTest(finished=finished):
                self.assertEqual([], core.timing_findings(refused, finished, 3.0, 0.25, 1.0))
        self.assertEqual(["early-timeout"], codes(core.timing_findings(refused, 1.74, 3.0, 0.25, 1.0)))
        self.assertEqual([], core.timing_findings(dict(refused, outcome="REJECTED"), 0.1, 3.0, 0.25, 1.0))


class IndependenceTests(unittest.TestCase):
    def test_the_module_imports_nothing_from_the_client(self):
        source = (ROOT / "lab/audit_core.py").read_text()
        self.assertNotIn("\nimport ", source)
        self.assertNotIn("\nfrom ", source)


if __name__ == "__main__":
    unittest.main()
