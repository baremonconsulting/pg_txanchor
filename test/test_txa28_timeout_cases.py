"""TXA-28, scenario O3: how the laboratory driver induces a target the writer has not
flushed, and when it observes a read.  Stand-in connections and sessions; no server is
needed."""

import contextlib
import pathlib
import tempfile
import types
import unittest
from unittest import mock

import whole_results as whole
from test_txa28_timeout_diagnostics import load

cases, lineage = load("direct_timeout_cases", "lineage")


class Connection:
    """Answers the driver's statements in order and logs them, shared by name."""

    def __init__(self, name, log, answers):
        self.name, self.log, self.answers = name, log, answers

    def cursor(self):
        return Cursor(self)


class Cursor:
    def __init__(self, connection):
        self.connection, self.description, self.rowcount, self.rows = connection, None, 1, []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.connection.log.append((self.connection.name, sql))
        for prefix, answer in self.connection.answers:
            if sql.startswith(prefix):
                self.description, self.rows = [("value",)], [(answer(),)]
                return
        self.description, self.rows = None, []

    def fetchall(self):
        return self.rows


def driver(inserted, flushed):
    """A driver whose writer reports the given insert and flush positions in turn."""
    log, inserted, flushed = [], iter(inserted), iter(flushed)
    lab = cases.O3.__new__(cases.O3)
    lab.asynchronous = Connection("asynchronous", log,
                                  [("SELECT pg_catalog.pg_current_wal_insert_lsn()", lambda: next(inserted))])
    lab.watch = Connection("watch", log, [("SELECT pg_catalog.pg_current_wal_flush_lsn()", lambda: next(flushed))])
    return lab, log


class NotFlushedTests(unittest.TestCase):
    def test_a_checkpoint_precedes_each_attempt(self):
        # A checkpoint in progress flushes the WAL when it completes, which would end the
        # case early; the driver finishes one before each pair of asynchronous commits.
        lab, log = driver(["0/100", "0/200", "0/300", "0/400"], ["0/100", "0/200", "0/300", "0/380"])
        target, attempts = lab.induce_not_flushed()
        self.assertEqual((lineage.parse_lsn("0/400"), 2), (target, attempts))
        statements = [(name, sql.split()[0]) for name, sql in log
                      if not sql.startswith("SELECT pg_catalog.pg_current_wal_")]
        self.assertEqual([("watch", "CHECKPOINT"), ("asynchronous", "INSERT"), ("asynchronous", "INSERT")] * 2,
                         statements)

    def test_a_target_flushed_at_once_three_times_is_blocked(self):
        lab, log = driver([f"0/{n}00" for n in range(1, 7)], [f"0/{n}00" for n in range(1, 7)])
        with self.assertRaisesRegex(RuntimeError, "BLOCKED"):
            lab.induce_not_flushed()
        self.assertEqual(3, sum(1 for _, sql in log if sql == "CHECKPOINT"))


class ReadTests(unittest.TestCase):
    def lab(self, waits):
        """A driver whose read either finishes a wait that times out or returns at once."""
        lab, labels = cases.O3.__new__(cases.O3), []
        lab.observe = lambda label: labels.append(label) or dict(label=label)
        lab.arms, lab.reader, lab.forbidden = dict(off=None), types.SimpleNamespace(name="reader"), list
        lab.watch = "writer"
        session = types.SimpleNamespace(handler=None, _identity=(1, 5, 4242, None, True), trace=[dict(phase="replay")])

        def read(leased, request, captured, wait_ms):
            self.assertEqual((session, "r1", "captured"), (leased, request, captured))
            if waits:
                session.handler(session, "wait_finished", dict(status="timeout"))
            outcome = "TIMEOUT" if waits else "SATISFIED"
            return types.SimpleNamespace(outcome=outcome, envelope=types.SimpleNamespace(
                core=outcome, reason=None, in_time=True, binding="issuing-lineage", state=None, warnings=(),
                incarnation=dict(pid=4242)))

        lab.caller = types.SimpleNamespace(
            read=read, returned=lambda result: None if waits else ["r1", "op-r1", 7],
            effects=lambda connection, request: [dict(value=["r1", "op-r1", 7], xid="7")],
            client=types.SimpleNamespace(diagnostics=None, open=lambda name: contextlib.nullcontext(session)))
        return lab, labels

    def test_a_read_without_a_wait_is_observed_before_and_after(self):
        # Without these samples a read that skipped its wait would leave the audit nothing
        # to judge it by.
        lab, labels = self.lab(waits=False)
        entry = lab.read("r1", "captured", "off")
        self.assertEqual(["before_read", "post_sample"], labels)
        self.assertEqual(["before_read", "post_sample"], [item["label"] for item in entry["observations"]])
        self.assertIsNone(entry["wait_status"])
        # What the audit compares: the decision of the cycle, the value and the writer's own row.
        self.assertEqual(("SATISFIED", ["r1", "op-r1", 7], [dict(value=["r1", "op-r1", 7], xid="7")]),
                         (entry["core"], entry["value"], entry["effects"]))
        self.assertEqual((dict(pid=4242), 4242), (entry["incarnation"], entry["reader_pid"]))
        self.assertEqual([dict(phase="replay")], entry["trace"])

    def test_a_read_that_timed_out_is_observed_at_the_timeout(self):
        lab, labels = self.lab(waits=True)
        entry = lab.read("r1", "captured", "off")
        self.assertEqual(["before_read", "at_timeout", "post_sample"], labels)
        self.assertEqual("timeout", entry["wait_status"])


class RunTests(unittest.TestCase):
    def test_a_run_keeps_the_commit_record_that_the_writer_has_for_the_write(self):
        """The audit compares the token with it, so it comes from the writer's log and not from the token."""
        steps, token = [], whole.token("o3-c2a-detached-off-1", 2**32 + 700)
        lab = cases.O3.__new__(cases.O3)
        lab.settle = lab.detach = lambda: {}
        lab.release = lambda case: None
        lab.read = lambda request, captured, arm, on_timeout: dict(forbidden=[])
        lab.caller = types.SimpleNamespace(token=lambda captured: captured.token)

        def answer(sql, params):
            steps.append((" ".join(sql.split()).partition(" WHERE ")[0], params))
            return [("0/B00000",)] if "pg_get_wal_records_info" not in sql else [("0/00B00100", "0/00B00128")]

        def execute(cursor, sql, params=None):
            cursor.description, cursor.rows = [("value",)], answer(sql, params)

        def written(caller, request):
            steps.append("write")
            return types.SimpleNamespace(outcome="EXACT", token=token, envelope=types.SimpleNamespace(
                **whole.envelope("EXACT", 4242, state="COMMITTED")))

        lab.watch = Connection("watch", [], [])
        with mock.patch.object(Cursor, "execute", execute), mock.patch.object(cases, "write", written):
            entry = lab.run("c2a-detached", "off", 1)
        self.assertEqual(dict(start_lsn="0/00B00100", end_lsn="0/00B00128"), entry["commit"])
        self.assertEqual("write", steps[1])
        (flush, _), _, (record, (since, xid)) = steps
        self.assertIn("pg_current_wal_flush_lsn", flush)
        self.assertIn("pg_get_wal_records_info", record)
        # The log names a transaction by its last 32 bits.
        self.assertEqual(("0/B00000", "700"), (since, xid))


class LoginTests(unittest.TestCase):
    """The diagnostics run on logins of their own; the documented roles keep their grants."""

    def statements(self):
        log = []
        node = types.SimpleNamespace(connection=lambda: contextlib.nullcontext(Connection("writer", log, [])))
        fixture = cases.TimeoutFixture.__new__(cases.TimeoutFixture)
        fixture.diag_password = fixture.basic_password = "x"
        with mock.patch.object(cases.ApplicationFixture, "init_writer", lambda self, name: node):
            cases.TimeoutFixture.init_writer(fixture, "writer")
        return [" ".join(sql.split()) for _, sql in log]

    def test_the_diagnostics_role_keeps_its_documented_grants(self):
        # The sampler reads node identity with txanchor.validate(NULL); the documented
        # txanchor_diagnostics role grants only the history.
        statements = self.statements()
        self.assertFalse([sql for sql in statements if "TO txanchor_diagnostics" in sql], statements)
        self.assertIn("GRANT EXECUTE ON FUNCTION txanchor.validate(text) TO txa28_diag, txa28_basic", statements)

    def test_the_basic_login_has_no_statistics_and_no_client_rights(self):
        grants = [sql for sql in self.statements() if sql.startswith("GRANT") and "txa28_basic" in sql]
        self.assertEqual(["GRANT txanchor_diagnostics TO txa28_diag, txa28_basic",
                          "GRANT EXECUTE ON FUNCTION txanchor.validate(text) TO txa28_diag, txa28_basic"], grants)

    def test_both_logins_must_use_tls(self):
        with tempfile.TemporaryDirectory() as root:
            data = pathlib.Path(root)
            (data / "pg_hba.conf").write_text("host all all 127.0.0.1/32 reject\n")
            fixture = cases.TimeoutFixture.__new__(cases.TimeoutFixture)
            with mock.patch.object(cases.ApplicationFixture, "start", lambda self, node: None):
                cases.TimeoutFixture.start(fixture, types.SimpleNamespace(data=data))
            rules = (data / "pg_hba.conf").read_text().splitlines()
        for user in ("txa28_diag", "txa28_basic"):
            self.assertIn(f"hostssl all {user} 127.0.0.1/32 scram-sha-256", rules)
            self.assertIn(f"hostnossl all {user} 127.0.0.1/32 reject", rules)

    def test_each_arm_uses_its_own_login(self):
        with tempfile.TemporaryDirectory() as root:
            fixture = types.SimpleNamespace(
                evidence=types.SimpleNamespace(path=pathlib.Path(root)),
                client=types.SimpleNamespace(authority_file=None), passfile=pathlib.Path("/run/client.pass"),
                app_passfile=pathlib.Path("/run/application.pass"),
                diag_passfile=pathlib.Path("/run/diag.pass"), basic_passfile=pathlib.Path("/run/basic.pass"),
                broken_passfile=pathlib.Path("/run/broken.pass"))
            lab = cases.O3(fixture, None, types.SimpleNamespace(name="reader"), None)
            try:
                logins = {arm: (diag._user, diag._passfile) for arm, diag in lab.arms.items() if diag}
            finally:
                for diag in lab.arms.values():
                    if diag:
                        diag.close()
                lab.records.close()
        self.assertEqual(dict(monitor=("txa28_diag", "/run/diag.pass"), basic=("txa28_basic", "/run/basic.pass"),
                              broken=("txa28_diag", "/run/broken.pass")), logins)


if __name__ == "__main__":
    unittest.main()
