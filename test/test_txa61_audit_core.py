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
SNAPSHOTS = dict(receipt=dict(phase="snapshot", receipts={"r-1": RECEIPT}),
                 application=dict(phase="application_snapshot", rows=ROWS))
VALUES = dict(receipt=RECEIPT, application=ROWS)


def read(caller="receipt", **changes):
    row = dict(request="r-1", outcome="SATISFIED", core="SATISFIED", reason=None, in_time=True,
               binding="issuing-lineage", value=VALUES[caller], trace=[SNAPSHOTS[caller]])
    return dict(row, **changes)


def refused(outcome, **changes):
    return read(**dict(dict(outcome=outcome, core=outcome, value=None), **changes))


def written(outcome, state, **changes):
    return dict(dict(request="r-1", outcome=outcome, state=state, token="TXA1" if outcome == "EXACT" else None),
                **changes)


def effect(caller="receipt", xid="700"):
    return dict(value=VALUES[caller], xid=xid)


def codes(findings):
    return [code for code, _ in findings]


class ReadTests(unittest.TestCase):
    def test_a_result_that_follows_from_its_cycle_has_no_finding(self):
        for row in (read(), read("application"), refused("DIVERGED"), refused("TIMEOUT", in_time=False),
                    refused("REJECTED", core=None, in_time=None, binding=None),
                    refused("TIMEOUT", core="SATISFIED", in_time=False)):
            with self.subTest(row=row["outcome"], core=row["core"]):
                self.assertEqual([], core.read_findings(row))

    def test_a_refusal_by_the_workload_alone_is_a_finding(self):
        # The cycle would have released these rows to a caller without a check of its own.
        self.assertEqual(["workload-refusal"], codes(core.read_findings(
            refused("HISTORY_UNKNOWN", core="SATISFIED", reason="RECEIPT_MISMATCH"))))

    def test_a_result_better_than_its_cycle_is_a_finding(self):
        for decided in (None, "BEHIND", "TOPOLOGY_CHANGED"):
            with self.subTest(core=decided):
                self.assertEqual(["core-differs"], codes(core.read_findings(read(core=decided))))

    def test_a_late_result_must_be_a_timeout(self):
        self.assertEqual(["core-differs"], codes(core.read_findings(read(in_time=False))))
        self.assertEqual(["core-differs"], codes(core.read_findings(refused("DIVERGED", in_time=False))))

    def test_a_refusal_carries_no_value(self):
        self.assertEqual(["value-with-refusal"], codes(core.read_findings(refused("BEHIND", value=RECEIPT))))
        self.assertEqual(["value-with-refusal"], codes(core.read_findings(refused("BEHIND", value=[]))))

    def test_a_dependency_without_its_lineage_is_a_finding(self):
        for binding in ("none", None):
            with self.subTest(binding=binding):
                self.assertEqual(["unbound-read"], codes(core.read_findings(read(binding=binding))))
                self.assertEqual([], core.read_findings(read(binding=binding), bound=False))

    def test_a_cycle_that_refused_a_dependency_for_its_missing_lineage_had_nothing_to_bind(self):
        self.assertEqual([], core.read_findings(refused("INVALID_TOKEN", reason="BINDING", binding=None)))
        self.assertEqual(["unbound-read"], codes(core.read_findings(refused("AUTHORITY_UNKNOWN", binding=None))))

    def test_missing_evidence_is_a_finding(self):
        for row in (read(), refused("TOPOLOGY_CHANGED")):
            with self.subTest(outcome=row["outcome"]):
                del row["core"]
                self.assertEqual(["no-decision"], codes(core.read_findings(row)))
        row = written("WRITE_FAILED", "NOT_COMMITTED")
        del row["state"]
        self.assertEqual(["no-state"], codes(core.write_findings(row, [])))


class OwnWriteTests(unittest.TestCase):
    def test_the_value_of_the_requests_own_write_has_no_finding(self):
        for caller in ("receipt", "application"):
            with self.subTest(caller=caller):
                self.assertEqual([], core.own_write_findings(read(caller), [effect(caller)], 700))

    def test_a_transaction_id_is_compared_without_its_epoch(self):
        # A row carries the low 32 bits of the ID of the transaction that wrote it.
        self.assertEqual([], core.own_write_findings(read("application"), [effect("application")], 2 ** 32 + 700))

    def test_each_deviation_is_a_false_satisfied(self):
        for caller, other in (("receipt", ["r-1", "op-r-1", 701]), ("application", [[7, 1]])):
            held = SNAPSHOTS[caller]
            missing = (dict(held, receipts={}) if caller == "receipt" else dict(held, rows=[]))
            for name, row, effects, xid in (
                    ("another value released", read(caller, value=other), [effect(caller)], 700),
                    ("nothing in the snapshot", read(caller, trace=[missing]), [effect(caller)], 700),
                    ("no snapshot", read(caller, trace=[]), [effect(caller)], 700),
                    ("no row on the writer", read(caller), [], 700),
                    ("two rows on the writer", read(caller), [effect(caller)] * 2, 700),
                    ("another value on the writer", read(caller), [dict(effect(caller), value=other)], 700),
                    ("another transaction", read(caller), [effect(caller)], 701),
                    ("no transaction", read(caller), [effect(caller)], None)):
                with self.subTest(caller=caller, name=name):
                    self.assertEqual(["false-satisfied"], codes(core.own_write_findings(row, effects, xid))[:1])


class WriteTests(unittest.TestCase):
    def test_a_state_that_agrees_with_the_writer_has_no_finding(self):
        for row, effects in ((written("EXACT", "COMMITTED"), [effect()]),
                             (written("COMMITTED_NO_TOKEN", "COMMITTED"), [effect()]),
                             (written("COMMIT_UNKNOWN", "UNKNOWN"), [effect()]),
                             (written("COMMIT_UNKNOWN", "UNKNOWN"), []),
                             (written("WRITE_FAILED", "NOT_COMMITTED"), []),
                             (written("TIMEOUT", "NOT_STARTED"), []),
                             (written("AUTHORITY_UNKNOWN", None), [])):
            with self.subTest(outcome=row["outcome"], state=row["state"]):
                self.assertEqual([], core.write_findings(row, effects))

    def test_a_state_that_the_writer_contradicts_is_a_finding(self):
        for row, effects in ((written("EXACT", "COMMITTED"), []), (written("EXACT", "COMMITTED"), [effect()] * 2),
                             (written("WRITE_FAILED", "NOT_COMMITTED"), [effect()]),
                             (written("TIMEOUT", "NOT_STARTED"), [effect()]), (written("REJECTED", None), [effect()])):
            with self.subTest(outcome=row["outcome"], state=row["state"]):
                self.assertEqual(["state-untrue"], codes(core.write_findings(row, effects)))

    def test_an_outcome_with_the_state_of_another_one_is_a_finding(self):
        for outcome, state in (("EXACT", "UNKNOWN"), ("COMMIT_UNKNOWN", "NOT_COMMITTED"),
                               ("COMMITTED_NO_TOKEN", "UNKNOWN"), ("EXACT", None)):
            with self.subTest(outcome=outcome, state=state):
                self.assertIn("state-differs", codes(core.write_findings(written(outcome, state), [])))
        for state in ("COMMITTED", "UNKNOWN"):
            with self.subTest(outcome="TIMEOUT", state=state):
                self.assertIn("state-differs", codes(core.write_findings(written("TIMEOUT", state), [effect()])))

    def test_a_token_belongs_to_exact_and_to_nothing_else(self):
        self.assertEqual(["token-differs"], codes(core.write_findings(
            written("COMMITTED_NO_TOKEN", "COMMITTED", token="TXA1"), [effect()])))
        self.assertEqual(["token-differs"], codes(core.write_findings(
            written("EXACT", "COMMITTED", token=None), [effect()])))


class IndependenceTests(unittest.TestCase):
    def test_the_module_imports_nothing_from_the_client(self):
        source = (ROOT / "lab/audit_core.py").read_text()
        self.assertNotIn("\nimport ", source)
        self.assertNotIn("\nfrom ", source)


if __name__ == "__main__":
    unittest.main()
