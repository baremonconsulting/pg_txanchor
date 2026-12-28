"""TXA-61: what every audit checks about the outcome of the protected cycle, for both callers.
Each check is shown to fail on evidence of the defect that it looks for.  No server is needed."""

import pathlib
import sys
import unittest
from functools import partial

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))

import whole_results as whole  # noqa: E402

sys.path.insert(0, str(ROOT / "lab"))
try:
    import audit_core as core
finally:
    sys.path.remove(str(ROOT / "lab"))

PID, XID = 4242, 700
HOME, END = whole.home(PID), whole.RECORD[1]
RECEIPT, ROWS = ["r-1", "op-r-1", XID], [[7, 1007]]
SNAPSHOTS = dict(receipt=dict(phase="snapshot", receipts={"r-1": RECEIPT}),
                 application=dict(phase="application_snapshot", rows=ROWS))
VALUES = dict(receipt=RECEIPT, application=ROWS)
WRITING = whole.WRITING
TOKEN = whole.token("r-1", XID)
UNKNOWN = "HISTORY_UNKNOWN"
looked, compared, waited = (partial(steps, PID) for steps in (whole.looked, whole.compared, whole.waited))


def released(caller="receipt", answer="COVERED", before=None, /, **changes):
    """The read and the second look at the node, once a look has found the dependency covered."""
    return whole.released(PID, SNAPSHOTS[caller], answer, whole.seen(PID, **(before or {})), **changes)


def covered(caller="receipt", /, **seen):
    """The steps of a read that released its row."""
    return compared(**seen) + released(caller, "COVERED", seen, **seen)


def read(caller="receipt", **changes):
    row = dict(request="r-1", outcome="SATISFIED", core="SATISFIED", reason=None, state=None, in_time=True,
               incarnation=HOME, binding="issuing-lineage", warnings=[], value=VALUES[caller], token=TOKEN,
               trace=covered(caller))
    return dict(row, **changes)


# The steps behind the decisions that only certain steps lead to.
LED_TO = dict(DIVERGED=compared(UNKNOWN, "DIVERGED"), BEHIND=compared("BEHIND"), TIMEOUT=waited("timeout"))


def refused(outcome, **changes):
    decided = changes.get("core", outcome)
    trace = dict(trace=LED_TO[decided]) if decided in LED_TO else {}
    reason = None if outcome in core.POSITIVE else "WHY"
    return read(**dict(dict(outcome=outcome, core=outcome, value=None, reason=reason, **trace), **changes))


def not_served(outcome, **changes):
    """A request that was refused before its cycle began."""
    return refused(outcome, **dict(dict(core=None, binding=None, incarnation=None, trace=[]), **changes))


def not_written(outcome, state, **changes):
    return written(outcome, state, 0, **dict(dict(core=None, binding=None, incarnation=None), **changes))


def moved_token(by):
    """The token of the same write with a COMMIT record that lies `by` bytes further on."""
    return whole.token("r-1", XID, [position + by for position in whole.RECORD])


def step(name, **changes):
    return whole.write_step(name, "r-1", XID, **changes)


def written(outcome, state, steps=None, **changes):
    """A write whose cycle took the first `steps` observed steps."""
    default = {"NOT_STARTED": 0, "NOT_COMMITTED": 2, "UNKNOWN": 3, "COMMITTED": 5}.get(state, 0)
    steps = 6 if outcome == "EXACT" and steps is None else default if steps is None else steps
    row = dict(request="r-1", outcome=outcome, core=outcome, state=state, in_time=True, incarnation=HOME,
               binding="issuing-lineage", warnings=[], token=TOKEN if outcome == "EXACT" else None,
               reason=None if outcome == "EXACT" else "WHY", trace=whole.write_steps("r-1", XID, steps))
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


def out_of_order(trace):
    """Every trace that one step sets apart from this one: left out, taken twice, or taken too early."""
    for at, item in enumerate(trace):
        name = f"{item['phase']} {item.get('stage', '')}"
        yield f"without {name}", trace[:at] + trace[at + 1:]
        yield f"twice {name}", trace[:at] + [item] + trace[at:]
        if at:
            yield f"early {name}", trace[:at - 1] + [item, trace[at - 1]] + trace[at + 1:]


class ReadTests(unittest.TestCase):
    def test_a_result_that_follows_from_its_cycle_has_no_finding(self):
        again = looked("after_wait")
        for row in (read(), read("application"), read(trace=waited() + again + released()), refused("DIVERGED"),
                    # A node that has not reached the timeline of the token does not know it yet.
                    read(trace=waited("success", UNKNOWN) + again + released()),
                    refused("BEHIND"), refused("BEHIND", trace=waited() + looked("after_wait", "BEHIND")),
                    refused("BEHIND", trace=compared(UNKNOWN, "BEHIND")),
                    refused("TIMEOUT"), refused("TIMEOUT", trace=compared(), in_time=False),
                    refused("TIMEOUT", in_time=False), refused("TIMEOUT", core="SATISFIED", in_time=False),
                    refused("UNSUPPORTED:READER_ROLE", reason="READER_ROLE", trace=compared()[:1]),
                    # The operator moved the generation after the first look, or after the last one.
                    refused("TOPOLOGY_CHANGED", trace=LED_TO["DIVERGED"]), refused("TOPOLOGY_CHANGED")):
            with self.subTest(row=row["outcome"], core=row["core"], steps=len(row["trace"])):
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
            refused("HISTORY_UNKNOWN", core="BEHIND", reason="RECEIPT_MISMATCH"))))

    def test_a_cycle_that_ran_has_a_decision(self):
        """A client that loses the decision of its cycle would hide a refusal by the workload alone."""
        for row in (read(core=None), refused("HISTORY_UNKNOWN", core=None), not_served("REJECTED", trace=looked()),
                    not_served("REJECTED", trace=core.UNTRACED), not_served("SATISFIED")):
            with self.subTest(outcome=row["outcome"], trace=row["trace"]):
                self.assertEqual(["no-decision"], codes(of_read(row)))

    def test_only_a_cycle_can_say_something_about_the_write(self):
        """No request is told that its write is there, or lost, before anything was compared."""
        for outcome in ("SATISFIED", "DIVERGED"):
            with self.subTest(outcome=outcome):
                row = not_served(outcome)
                self.assertEqual(["no-decision"], codes(of_read(row, early={f"{outcome}:None"})))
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

    def test_a_released_row_took_every_step_of_its_way_in_their_order(self):
        """A trace that leaves a step out does not show that the cycle took it."""
        for steps in (covered(), covered("application"), waited() + looked("after_wait") + released()):
            for name, trace in out_of_order(steps):
                for changes in ({}, dict(outcome="TIMEOUT", value=None, reason="DEADLINE", in_time=False)):
                    with self.subTest(name=name, steps=len(steps), **changes):
                        self.assertEqual({"steps-differ"}, set(codes(of_read(read(trace=trace, **changes)))))

    def test_a_step_that_ended_the_cycle_was_its_last_one(self):
        """Nothing that the evidence says after such a step is true, and least of all a positive result."""
        for row in (read(), refused("DIVERGED"), refused("BEHIND"), refused("TOPOLOGY_CHANGED")):
            whole = row["trace"]
            for ending in (dict(phase="read_error", sqlstate="57014"),
                           dict(phase="internal_error", error="ValueError")):
                for at in range(len(whole) + 1):
                    with self.subTest(outcome=row["outcome"], ending=ending["phase"], at=at):
                        self.assertEqual(["steps-differ"], codes(of_read(
                            dict(row, trace=whole[:at] + [ending] + whole[at:]))))
        error, defect = dict(phase="read_error", sqlstate="XX000"), dict(phase="internal_error", error="ValueError")
        for endings, expected in (([error], []), ([defect], []), ([error, defect], ["steps-differ"]),
                                  ([defect, error], ["steps-differ"]), ([defect, defect], ["steps-differ"])):
            with self.subTest(endings=[ending["phase"] for ending in endings]):
                self.assertEqual(expected, codes(of_read(refused(UNKNOWN, trace=compared() + endings))))

    def test_a_cycle_goes_on_only_from_an_answer_that_lets_it(self):
        """Each step that compares something was the last one unless it found what the next step needs."""
        long = waited() + looked("after_wait") + released()

        def with_step(trace, phase, **values):
            return [dict(item, **values) if item["phase"] == phase else item for item in trace]

        for name, trace in (
                *((f"lineage {value}", with_step(covered(), "issuing_lineage", matched=value))
                  for value in (False, None, "yes")),
                *((f"compared as {value}", with_step(covered(), "preliminary", verdict=value))
                  for value in ("DIVERGED", "BEHIND", UNKNOWN, None)),
                *((f"wait after {value}", with_step(long, "preliminary", verdict=value))
                  for value in ("DIVERGED", "COVERED", UNKNOWN, None)),
                *((f"wait ended with {value}", with_step(long, "wait_finished", status=value))
                  for value in ("timeout", "not in recovery", None)),
                *((f"node said {value}", compared(value, "COVERED") + released())
                  for value in ("BEHIND", UNKNOWN, "INVALID_TOKEN", None)),
                *((f"node said {value} and it waited", waited("success", value) + looked("after_wait") + released())
                  for value in ("COVERED", "INVALID_TOKEN", None)),
                *((f"node said {value} after the wait", waited() + looked("after_wait", value) + released())
                  for value in ("BEHIND", UNKNOWN, None))):
            for row in (read(trace=trace), refused("TOPOLOGY_CHANGED", trace=trace)):
                with self.subTest(name=name, outcome=row["outcome"]):
                    self.assertEqual(["steps-differ"], codes(of_read(row)))

    def test_a_node_that_releases_a_row_covers_it_to_the_end(self):
        for answer in ("BEHIND", UNKNOWN, "TOPOLOGY_CHANGED", None):
            with self.subTest(answer=answer):
                self.assertEqual(["steps-differ"], codes(of_read(read(trace=compared() + released("receipt", answer)))))

    def test_a_released_row_rests_on_two_positions_past_its_commit(self):
        """The word COVERED is not enough: each look also says where the node was, and on which history."""
        later = dict(completed=dict(tli=2, end=END + 40), history=dict(tli=2, forks=[[1, END]]))
        for seen in ({}, dict(completed=dict(tli=1, end=END + 1)), later):
            with self.subTest(**seen):
                self.assertEqual([], of_read(read(trace=covered(**seen))))
        for name, seen in (("before the end of the record", dict(completed=dict(tli=1, end=END - 1))),
                           ("no position", dict(completed=None)), ("no end", dict(completed=dict(tli=1))),
                           ("no history", dict(history=None)),
                           ("a history without the timeline", dict(later, history=dict(tli=2, forks=[[3, END]]))),
                           ("a timeline that ended in the record",
                            dict(later, history=dict(tli=2, forks=[[1, END - 1]]))),
                           ("not in recovery", dict(recovery=False)), ("recovery unknown", dict(recovery=None)),
                           ("unsupported", dict(unsupported=True))):
            for place, trace in (("before the read", compared(**seen) + released("receipt", "COVERED", seen)),
                                 ("at the release", compared() + released(**seen)), ("both", covered(**seen))):
                with self.subTest(name=name, place=place):
                    self.assertEqual(["not-covered"], codes(of_read(read(trace=trace))))
        end = f":{whole.lsn(END)}:"
        for token in (None, "TXA1", TOKEN.replace(end, f":{whole.lsn(END + 1)}:"), TOKEN.replace(end, f":{END:X}:")):
            with self.subTest(token=token):
                self.assertEqual(["not-covered"], codes(of_read(read(token=token))))
        without = read()
        del without["token"]
        self.assertEqual(["not-covered"], codes(of_read(without)))

    def test_the_short_form_of_a_look_names_its_position_and_its_timeline(self):
        """The overload suite keeps no history, so only a node on the timeline of the token covers it."""
        def short(trace, **seen):
            form = dict(dict(incarnation=HOME, endpoint="reader", recovery=True, completed=whole.lsn(END),
                             completed_tli=1), **seen)
            return [dict(item, observation=form) if "observation" in item else item for item in trace]

        self.assertEqual([], of_read(read(trace=short(covered()))))
        self.assertEqual([], of_read(read(trace=short(covered(), completed="1/0"))))
        for seen in (dict(completed=whole.lsn(END - 1)), dict(completed=None), dict(completed=f"{END:X}"),
                     dict(completed_tli=2), dict(completed_tli=None), dict(recovery=False)):
            with self.subTest(**seen):
                self.assertEqual(["not-covered"], codes(of_read(read(trace=short(covered(), **seen)))))

    def test_a_comparison_was_about_the_look_before_it(self):
        other = whole.seen(PID, completed=dict(tli=1, end=END + 1))
        for phase in ("preliminary", "pre_snapshot"):
            for observation in (other, None):
                trace = [dict(item, observation=observation) if item["phase"] == phase else item for item in covered()]
                with self.subTest(phase=phase, observation=observation):
                    self.assertIn("steps-differ", codes(of_read(read(trace=trace))))

    def test_a_row_comes_from_the_database_that_the_dependency_names(self):
        for place, other in ((3, whole.SYSTEM + 1), (4, whole.DATABASE + 1)):
            fields = TOKEN.split(":")
            fields[place] = str(other)
            with self.subTest(place=place):
                self.assertEqual(["not-covered"], codes(of_read(read(token=":".join(fields)))))

    def test_what_refuses_a_read_before_its_first_step(self):
        """The dependency names no lineage or another database, or the declaration does not let the cycle begin."""
        for outcome, reason in (("INVALID_TOKEN", "BINDING"), ("CLUSTER_MISMATCH", "TOKEN"),
                                ("AUTHORITY_UNKNOWN", "DECLARATION"), ("AUTHORITY_UNKNOWN", "DESIGNATION"),
                                ("TOPOLOGY_CHANGED", "DESIGNATION")):
            with self.subTest(outcome=outcome, reason=reason):
                self.assertEqual([], of_read(refused(outcome, reason=reason, trace=[])))
                # What has another reason was found later, and the evidence has lost the steps.
                self.assertEqual(["no-trace"], codes(of_read(refused(outcome, reason="LINEAGE", trace=[]))))

    def test_the_lineage_is_compared_first_and_only_where_the_dependency_names_one(self):
        unbound = covered()[1:]
        self.assertEqual([], of_read(read(binding="none", trace=unbound), bound=False))
        self.assertEqual(["steps-differ"], codes(of_read(read(binding="none"), bound=False)))
        self.assertEqual(["steps-differ"], codes(of_read(read(trace=unbound))))
        self.assertEqual(["steps-differ"], codes(of_read(refused("TOPOLOGY_CHANGED", trace=unbound))))

    def test_a_divergence_is_what_the_first_comparison_found(self):
        """The declared history excludes the dependency.  The node does not know its branch, or it is still on
        the timeline that the branch left, and then it has not reached the dependency."""
        for answer in (UNKNOWN, "BEHIND"):
            self.assertEqual([], of_read(refused("DIVERGED", trace=compared(answer, "DIVERGED"))))
        for trace in (compared(), compared(UNKNOWN), compared(UNKNOWN, "COVERED"), compared(UNKNOWN, "BEHIND"),
                      compared("COVERED", "DIVERGED"), compared(None, "DIVERGED"),
                      LED_TO["DIVERGED"][:-1], waited() + looked("after_wait", UNKNOWN), covered()):
            with self.subTest(trace=[item["phase"] for item in trace], answer=trace[2]["local_outcome"]):
                self.assertEqual(["steps-differ"], codes(of_read(refused("DIVERGED", trace=trace))))

    def test_the_last_step_of_a_cycle_decides_where_it_failed(self):
        """What a comparison refused, a wait that did not succeed and a statement that ended with an error were
        the end of the cycle."""
        failed = lambda sqlstate: [*covered()[:6], dict(phase="read_error", sqlstate=sqlstate)]
        lost = [None, "08006", "57P01", "57P02", "40001"]
        first, *_ = compared()
        for trace, decided in ((waited("timeout"), "TIMEOUT"), (waited("not in recovery"), "TOPOLOGY_CHANGED"),
                               (waited("other"), UNKNOWN), (waited(None), UNKNOWN),
                               (failed("57014"), "CANCELLED"), (failed("42501"), UNKNOWN),
                               *((failed(sqlstate), "TOPOLOGY_CHANGED") for sqlstate in lost),
                               ([dict(first, matched=False)], "AUTHORITY_UNKNOWN"),
                               (compared("COVERED", "TOPOLOGY_CHANGED"), "TOPOLOGY_CHANGED"),
                               (compared(UNKNOWN), UNKNOWN),
                               ([first, dict(phase="internal_error", error="ValueError")], UNKNOWN)):
            for named in ("TIMEOUT", "TOPOLOGY_CHANGED", UNKNOWN, "CANCELLED", "AUTHORITY_UNKNOWN", "BEHIND",
                          "REJECTED"):
                for changes in ({}, dict(outcome="TIMEOUT", in_time=False)):
                    with self.subTest(trace=trace[-1], named=named, **changes):
                        self.assertEqual([] if named == decided else ["steps-differ"], codes(of_read(
                            dict(refused(named, trace=trace), **changes))))

    def test_a_node_that_is_behind_has_said_so(self):
        for trace in (compared(), waited() + looked("after_wait"), compared(None, "BEHIND"),
                      compared("BEHIND", "COVERED"), compared("BEHIND")[:-1], waited(), waited()[:-1], compared()[:1]):
            with self.subTest(trace=[item["phase"] for item in trace]):
                self.assertEqual(["steps-differ"], codes(of_read(refused("BEHIND", trace=trace))))

    def test_only_a_wait_and_a_near_deadline_time_out(self):
        for trace in (compared(), compared("BEHIND"), waited(), covered()):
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
        # A write learns nothing about a dependency.
        for outcome in ("SATISFIED", "DIVERGED", "BEHIND", "NOT_COVERED", "FINE"):
            with self.subTest(outcome=outcome):
                self.assertIn("unknown-outcome", codes(of_write(written(outcome, "NOT_COMMITTED"), [])))

    def test_a_refusal_says_why_unless_an_observation_of_the_node_does(self):
        """What the comparison of a look with the declaration and the dependency found has no other reason.  It
        comes right after that look, so a reason that was lost later does not pass for one."""
        whole = covered()
        for outcome in ("BEHIND", UNKNOWN, "TOPOLOGY_CHANGED", "AUTHORITY_UNKNOWN", "CLUSTER_MISMATCH", "UNSUPPORTED"):
            for reason in (None, ""):
                with self.subTest(outcome=outcome, reason=reason):
                    self.assertEqual([], of_read(refused(outcome, reason=reason, trace=compared(
                        UNKNOWN if outcome == UNKNOWN else "BEHIND" if outcome == "BEHIND" else "COVERED", outcome))))
        for outcome in (UNKNOWN, "TOPOLOGY_CHANGED", "AUTHORITY_UNKNOWN"):
            self.assertEqual([], of_read(refused(outcome, reason=None)))
            for steps in (1, 2, 3, 5, 6, 7, 8, 9):
                with self.subTest(outcome=outcome, last=whole[steps - 1]["phase"]):
                    self.assertEqual(["no-reason"], codes(of_read(refused(outcome, reason=None, trace=whole[:steps]))))
            self.assertEqual(["no-reason"], codes(of_read(refused(outcome, reason=None, trace=core.UNTRACED))))
        # The client itself gives these, whatever the node has answered.
        for row in (*(refused(outcome, reason=None) for outcome in ("TIMEOUT", "CANCELLED", "REJECTED")),
                    dict(refused("DIVERGED"), outcome="TIMEOUT", in_time=False)):
            self.assertEqual(["no-reason"], codes(of_read(row)))

    def test_a_positive_result_has_nothing_to_explain(self):
        for row, findings in ((read(), of_read), (refused("DIVERGED"), of_read),
                              (written("EXACT", "COMMITTED"), lambda row: of_write(row, [effect()]))):
            with self.subTest(outcome=row["outcome"]):
                self.assertEqual([], findings(row))
                self.assertEqual(["reason-differs"], codes(findings(dict(row, reason="LINEAGE"))))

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
                row = read(binding=binding, trace=covered()[1:])
                self.assertEqual(["unbound-read"], codes(of_read(row)))
                self.assertEqual([], of_read(row, bound=False))

    def test_a_cycle_that_refused_a_dependency_for_its_missing_lineage_had_nothing_to_bind(self):
        self.assertEqual([], of_read(refused("INVALID_TOKEN", reason="BINDING", binding=None, trace=[])))
        self.assertEqual(["unbound-read"], codes(of_read(refused("AUTHORITY_UNKNOWN", binding=None,
                                                                 trace=covered()[1:]))))


class LeaseTests(unittest.TestCase):
    """The record names the whole backend, and the observations of the cycle come from that one."""

    def both(self, expected, incarnation, **options):
        for row, findings in ((read(trace=covered(incarnation=incarnation)), of_read),
                              (written("EXACT", "COMMITTED"), lambda row, **options: of_write(
                                  row, [effect()], **options))):
            row = dict(row, incarnation=incarnation)
            with self.subTest(outcome=row["outcome"], incarnation=incarnation):
                self.assertEqual(expected, codes(findings(row, **options)))

    def test_a_backend_that_is_not_recorded_whole_is_a_finding(self):
        partial = {name: value for name, value in HOME.items() if name != "random"}
        for incarnation in (None, 4242, {}, partial, dict(HOME, random=None), dict(HOME, random=""), dict(HOME, more=1),
                            dict(HOME, pid=0), dict(HOME, pid=4242.0), dict(HOME, system=True),
                            dict(HOME, started_us=-1)):
            self.both(["no-incarnation"], incarnation)

    def test_an_observation_of_another_backend_or_node_is_a_finding(self):
        others = [dict(incarnation=other) for other in (
            dict(HOME, random="cd" * 16), dict(HOME, started_us=82), dict(HOME, pid=1), None)]
        for other in (*others, dict(endpoint="elsewhere"), dict(endpoint=None)):
            for trace in (compared() + released(**other), compared(**other) + released("receipt", "COVERED", other)):
                with self.subTest(**other, first=trace[2]["observation"] != whole.seen(PID)):
                    self.assertEqual(["foreign-observation"], codes(of_read(read(trace=trace))))
        for nothing in ({}, None):
            trace = [dict(item, observation=nothing) if "observation" in item else item for item in covered()]
            self.assertIn("foreign-observation", codes(of_read(read(trace=trace))))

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
        epoch = 2 ** 32 + 700
        row = read("application", token=TOKEN.replace(":700:", f":{epoch}:"))
        self.assertEqual([], core.own_write_findings(row, row["trace"], [effect("application")], epoch))
        row = written("EXACT", "COMMITTED", trace=[dict(item, xid=epoch) if "xid" in item else item
                                                   for item in written("EXACT", "COMMITTED")["trace"]])
        row["token"] = row["trace"][-1]["token"] = TOKEN.replace(":700:", f":{epoch}:")
        self.assertEqual([], of_write(row, [effect()]))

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
                    ("a row of another transaction", read(caller), [effect(caller, "701")], 700),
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
                self.assertIn("state-differs", codes(of_write(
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

    def test_a_token_that_the_server_refused_is_missing_for_the_reason_that_it_gave(self):
        for refusal, report in (("take_refused", False), ("report_refused", True)):
            asked = [step(name) for name in WRITING[:4]] + [step("reported" if report else "before_take"), dict(
                phase=refusal, request="r-1", outcome="UNAVAILABLE:ABORTED")]
            asked = [dict(phase="negotiated", report=True), *asked] if report else asked
            for outcome, state, reason, expected in (
                    ("COMMITTED_NO_TOKEN", "COMMITTED", "ABORTED", []),
                    ("COMMITTED_NO_TOKEN", "COMMITTED", "OTHER", ["reason-differs"]),
                    ("COMMITTED_NO_TOKEN", "COMMITTED", "UNKNOWN_ANSWER", ["reason-differs"]),
                    ("COMMIT_UNKNOWN", "UNKNOWN", "ABORTED", []), ("COMMIT_UNKNOWN", "UNKNOWN", "UNKNOWN_ANSWER", []),
                    ("COMMIT_UNKNOWN", "UNKNOWN", "OTHER", ["reason-differs"])):
                with self.subTest(refusal=refusal, outcome=outcome, reason=reason):
                    self.assertEqual(expected, codes(of_write(
                        written(outcome, state, trace=asked, reason=reason), [effect()])))

    def test_a_committed_write_keeps_the_warnings_of_its_commit_and_no_other(self):
        """One says that the wait for a standby was cancelled.  Another says that there was no transaction."""
        for outcome in ("EXACT", "COMMITTED_NO_TOKEN"):
            for came, known, expected in (([], (), []), (["01000"], ("01000",), []),
                                          ([], ("01000",), ["warning-differs"]),
                                          (["01000"], (), ["warning-differs"]), (["25P01"], (), ["warning-differs"]),
                                          (["01000", "25P01"], ("01000",), ["warning-differs"]),
                                          ([None], ("01000",), ["warning-differs"])):
                with self.subTest(outcome=outcome, came=came, known=known):
                    self.assertEqual(expected, codes(of_write(written(outcome, "COMMITTED", warnings=came),
                                                              [effect()], warnings=known)))
        self.assertEqual([], of_write(written("COMMIT_UNKNOWN", "UNKNOWN", warnings=["25P01"]), [effect()]))

    def test_the_outcome_of_a_write_follows_from_its_cycle(self):
        for changes in (dict(core="WRITE_FAILED"), dict(core="WRITE_FAILED", in_time=True, outcome="TIMEOUT"),
                        dict(in_time=False)):
            row = written("TOPOLOGY_CHANGED", "NOT_COMMITTED", **changes) if "outcome" not in changes else \
                dict(written("TIMEOUT", "NOT_COMMITTED"), **changes)
            with self.subTest(**changes):
                self.assertEqual(["core-differs"], codes(of_write(row, [])))
        self.assertEqual(["core-differs"], codes(of_write(
            written("COMMITTED_NO_TOKEN", "COMMITTED", 6, core="EXACT"), [effect()])))
        self.assertEqual(["no-decision"], codes(of_write(written("WRITE_FAILED", "NOT_COMMITTED", core=None), [])))
        self.assertEqual(["no-decision"], codes(of_write(written("EXACT", "COMMITTED", 0, core=None, trace=[]),
                                                         [effect()]))[:1])

    def test_a_token_belongs_to_exact_and_to_nothing_else(self):
        self.assertEqual(["token-differs"], codes(of_write(
            written("COMMITTED_NO_TOKEN", "COMMITTED", token="TXA1"), [effect()])))
        self.assertEqual(["token-differs"], codes(of_write(
            written("EXACT", "COMMITTED", token=None), [effect()])))

    def test_a_token_is_about_the_write_of_its_cycle(self):
        def with_token(token, **changes):
            row = written("EXACT", "COMMITTED", token=token)
            row["trace"][-1]["token"] = token
            return dict(row, **changes)

        self.assertEqual([], of_write(with_token(TOKEN), [effect()]))
        for name, token in (("another cluster", TOKEN.replace(":7:", ":8:")),
                            ("another database", TOKEN.replace(":5:", ":6:")),
                            ("another transaction", TOKEN.replace(":700:", ":701:")),
                            ("another request", TOKEN[:-1] + "2"), ("no token", "TXA1")):
            for changes in ({}, dict(trace=core.UNTRACED)):
                with self.subTest(name=name, traced=not changes):
                    self.assertEqual({"token-differs"}, set(codes(of_write(with_token(token, **changes), [effect()]))))
        # The steps of a write that changed together with its token do not hide the row that the writer holds.
        for name, token, changes in (("transaction", TOKEN.replace(":700:", ":701:"), dict(xid=701)),
                                     ("request", TOKEN[:-1] + "2", dict(request="r-2"))):
            row = with_token(token)
            row["trace"] = [dict(item, **{key: value for key, value in changes.items() if key in item})
                            for item in row["trace"]]
            with self.subTest(steps=name):
                self.assertIn("token-differs", codes(of_write(row, [effect()])))
        # A client that does not ask for the transaction ID learns it with the token.
        row = written("EXACT", "COMMITTED")
        row["trace"] = [dict(item, xid=None) if item["phase"] in ("before_commit", "committed", "before_take") else item
                        for item in row["trace"]]
        self.assertEqual([], of_write(row, [effect()]))
        self.assertEqual(["token-differs"], codes(of_write(row, [effect(xid="701")])))

    def test_a_write_is_about_one_request_and_one_transaction(self):
        for outcome, state in (("EXACT", "COMMITTED"), ("COMMITTED_NO_TOKEN", "COMMITTED"),
                               ("COMMIT_UNKNOWN", "UNKNOWN")):
            whole = written(outcome, state)
            for at, item in enumerate(whole["trace"]):
                for changes in (dict(request="r-2"), dict(xid=701), dict(token=moved_token(8))):
                    trace = list(whole["trace"])
                    trace[at] = dict(item, **{key: value for key, value in changes.items() if key in item})
                    with self.subTest(outcome=outcome, step=item["phase"], **changes):
                        found = codes(of_write(dict(whole, trace=trace), [effect()]))
                        self.assertEqual([], found) if trace[at] == item or changes.keys() == {"xid"} and sum(
                            "xid" in item for item in trace) == 1 else self.assertIn("steps-differ", found)

    def test_an_exact_write_took_every_step_of_its_way_in_their_order(self):
        taken = written("EXACT", "COMMITTED")["trace"]
        wrote = [*taken[:2], dict(phase="application_write", operation="insert", row=[7, 1007, "(0,1)"]), *taken[2:]]
        offered = dict(phase="negotiated", report=True)
        reported = [offered, *taken[:4], step("reported", sequence=1, value="1:" + TOKEN), taken[-1]]
        for name, whole in (("take", taken), ("application", wrote), ("report", reported),
                            ("report asked for, not offered", [dict(offered, report=False), *taken])):
            self.assertEqual([], of_write(written("EXACT", "COMMITTED", trace=whole), [effect()]))
            for change, trace in out_of_order(whole):
                if "application_write" in change and change.startswith("without") or \
                        name == "report asked for, not offered" and change.startswith("without negotiated"):
                    continue  # what is left is a whole way as well
                with self.subTest(way=name, change=change):
                    found = codes(of_write(written("EXACT", "COMMITTED", trace=trace), [effect()]))
                    self.assertIn("no-delivery" if change.startswith("without captured") else "steps-differ", found)
        for name, trace in (("a report that was not offered", [dict(offered, report=False), *reported[1:]]),
                            ("a take although the report was offered", [offered, *taken])):
            with self.subTest(way=name):
                found = of_write(written("EXACT", "COMMITTED", trace=trace), [effect()])
                self.assertEqual(["steps-differ"], codes(found))

    def test_a_step_that_ended_a_write_was_its_last_one(self):
        endings = (dict(phase="internal_error", error="ValueError"), dict(phase="commit_rolled_back", request="r-1"),
                   *(dict(phase=name, request="r-1", outcome="UNAVAILABLE:WHY")
                     for name in ("take_refused", "report_refused")))
        for outcome, state in (("EXACT", "COMMITTED"), ("COMMITTED_NO_TOKEN", "COMMITTED"),
                               ("WRITE_FAILED", "NOT_COMMITTED")):
            row = written(outcome, state)
            for ending in endings:
                for at in range(len(row["trace"])):
                    trace = [*row["trace"][:at], ending, *row["trace"][at:]]
                    with self.subTest(outcome=outcome, ending=ending["phase"], at=at):
                        self.assertIn("steps-differ", codes(of_write(dict(row, trace=trace), [effect()] if
                                                                     state == "COMMITTED" else [])))
        # After its last step, only an ending that belongs there is one of the write.
        for ending, steps, outcome, state in ((endings[1], 3, "WRITE_FAILED", "NOT_COMMITTED"),
                                              (endings[2], 5, "COMMITTED_NO_TOKEN", "COMMITTED"),
                                              (endings[0], 2, "WRITE_FAILED", "NOT_COMMITTED")):
            for taken in range(7):
                row = written(outcome, state, taken)
                effects = [effect()] if state == "COMMITTED" else []
                found = codes(of_write(dict(row, trace=[*row["trace"], ending]), effects))
                with self.subTest(ending=ending["phase"], after=taken):
                    self.assertEqual([], found) if taken == steps else None
                    self.assertTrue(taken == steps or found or ending is endings[0])
        row = written("WRITE_FAILED", "NOT_COMMITTED")
        self.assertEqual(["steps-differ"], codes(of_write(dict(row, trace=[*row["trace"], *endings[:1] * 2]), [])))

    def test_only_a_delivered_token_is_exact(self):
        self.assertIn("no-delivery", codes(of_write(written("EXACT", "COMMITTED", 5), [effect()])))
        for outcome in ("COMMITTED_NO_TOKEN", "COMMIT_UNKNOWN"):
            row = written(outcome, "COMMITTED" if outcome == "COMMITTED_NO_TOKEN" else "UNKNOWN", 6)
            self.assertEqual(["no-delivery"], codes(of_write(row, [effect()])))

    def test_an_exact_write_is_bound_to_the_lineage_of_its_token(self):
        for binding in (None, "none"):
            self.assertEqual(["unbound-write"], codes(of_write(
                written("EXACT", "COMMITTED", binding=binding), [effect()])))


class RecordTests(unittest.TestCase):
    """The token names the place of the COMMIT record that the server wrote."""

    def test_the_place_that_the_token_names_is_the_one_of_the_record(self):
        start, end = whole.RECORD
        self.assertEqual([], core.record_findings(TOKEN, start, end))
        far = TOKEN.replace(f":{whole.lsn(start)}:{whole.lsn(end)}:", ":1A/FFFFFFD8:1B/0:")
        self.assertEqual([], core.record_findings(far, 0x1AFFFFFFD8, 0x1B00000000))
        padded = TOKEN.replace(f":{whole.lsn(start)}:", f":0/{start:08X}:")
        for token, *record in ((TOKEN, start + 1, end), (TOKEN, start, end + 1), (TOKEN, end, start),
                               (far, start, end), (padded, start, end), ("TXA1", start, end), (None, start, end)):
            with self.subTest(token=token, record=record):
                self.assertEqual(["other-record"], codes(core.record_findings(token, *record)))

    def test_a_token_without_a_whole_record_is_a_finding(self):
        for record in ((None, None), (whole.RECORD[0], None), (None, END)):
            with self.subTest(record=record):
                self.assertEqual(["no-record"], codes(core.record_findings(TOKEN, *record)))

    def test_a_token_names_the_declared_database_and_the_history_of_its_timeline(self):
        declared = dict(system=whole.SYSTEM, database=whole.DATABASE, timeline=1, ancestry=whole.NO_ANCESTORS)
        self.assertEqual([], core.origin_findings(TOKEN, **declared))
        for token, changes in ((TOKEN, dict(system=whole.SYSTEM + 1)), (TOKEN, dict(database=whole.DATABASE + 1)),
                               (TOKEN, dict(timeline=2)), (TOKEN, dict(ancestry="e4" * 16)),
                               (TOKEN, dict.fromkeys(declared)), (None, {}), (None, dict.fromkeys(declared)),
                               ("TXA1", dict(ancestry=None))):
            with self.subTest(token=token, **changes):
                self.assertEqual(["other-origin"], codes(core.origin_findings(token, **dict(declared, **changes))))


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
