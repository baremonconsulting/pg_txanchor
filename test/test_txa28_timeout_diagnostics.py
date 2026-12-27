"""TXA-28, scenario O3: sampling after a protected-read timeout, and the hook of the
reference client.  These tests need no server.  Stand-in connections answer the sampling
statements; the client tests drive the real read cycle with a wait that times out."""

import importlib
import importlib.util
import json
import os
import pathlib
import sys
import threading
import time
import types
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[1]


def stand_in_psycopg2():
    """Modules that satisfy the lab imports on a host without psycopg2.  Nothing here talks to a server."""
    class Error(Exception):
        pgcode = None

    def module(name, **attributes):
        stub = types.ModuleType(name)
        stub.__path__ = []
        stub.__dict__.update(attributes)
        stub.__getattr__ = lambda attr: type(attr, (Error,), {}) if attr[:1].isupper() and not attr.isupper() else 0
        return stub

    extensions = module("psycopg2.extensions", cursor=type("cursor", (), {}),
                        connection=type("connection", (), {}), libpq_version=lambda: 0,
                        TRANSACTION_STATUS_IDLE=0)
    errors, extras, sql = module("psycopg2.errors"), module("psycopg2.extras"), module("psycopg2.sql")
    root = module("psycopg2", Error=Error, extensions=extensions, errors=errors, extras=extras, sql=sql,
                  connect=lambda *args, **kwargs: None, __version__="stand-in")
    return {"psycopg2": root, "psycopg2.extensions": extensions, "psycopg2.errors": errors,
            "psycopg2.extras": extras, "psycopg2.sql": sql}


def load(*names):
    """Import lab modules; without psycopg2 behind the stand-in, which is removed again afterwards."""
    lab = str(ROOT / "lab")
    before, added = set(sys.modules), lab not in sys.path
    if added:
        sys.path.insert(0, lab)
    stand_in = importlib.util.find_spec("psycopg2") is None
    try:
        if stand_in:
            sys.modules.update(stand_in_psycopg2())
        return [importlib.import_module(name) for name in names]
    finally:
        for module in set(sys.modules) - before:
            del sys.modules[module]
        if added:
            sys.path.remove(lab)


def negotiation_answer(system, database, pid, started, *, state="ready", capabilities=("token-report",),
                       users=("txa_role", "txa_role"), privileges=(True, True, True), **incarnation):
    """One row of the negotiation statement (TXA-60), as the backend of a scripted session answers it."""
    members = dict(system_identifier=str(system), database_oid=database, backend_pid=pid,
                   backend_start_us=(started - datetime(2000, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1),
                   random="5e" * 16)
    members.update(incarnation)
    document = json.dumps({"contracts": {"txa-physical/1": {"state": state}},
                           "capabilities": list(capabilities), "arming_modes": ["explicit"],
                           "incarnation": members, "diagnostics": {"library_version": "0.7.0"}})
    return (document, len(document), *users, *privileges)


def kept_negotiation(system, database, pid, started):
    """The result that a session holds once it is open; tests that build a session without opening it set it."""
    return client.negotiation.parse(negotiation_answer(system, database, pid, started))


diagnostics, record, client, lineage = load("timeout_diagnostics", "timeout_record", "direct_client", "lineage")
Error = diagnostics.psycopg2.Error

SYSTEM = 7400000000000000001
TARGET = 0x3000148
T0 = datetime(2026, 12, 24, 23, 0, 0, tzinfo=timezone.utc)


def sql_error(code):
    # psycopg2.Error.pgcode is read-only; a subclass supplies the code.
    return type("StandInError", (Error,), {"pgcode": code})("stand-in")


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.description = None
        self.rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.connection.log.append((self.connection.label, sql, params))
        result = self.connection.answers[sql]
        if isinstance(result, Exception):
            raise result
        self.rows, self.description = list(result), [("column",)]

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return list(self.rows)


class FakeConnection:
    def __init__(self, label, answers, log=None):
        self.label, self.answers = label, answers
        self.log = [] if log is None else log
        self.closed = False
        self.autocommit = False
        self.info = types.SimpleNamespace(ssl_in_use=True)

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        self.closed = True


def writer_row(*, monitor=True, flush="0/3000200", walfile="000000010000000000000003", recovery=False):
    return [(str(SYSTEM), 5, recovery, monitor, flush, walfile)]


def sender_rows(*rows):
    return [tuple(row) for row in rows]


def standby_row(*, monitor=True, received="0/3000200", replay="0/3000200", pause="not paused",
                present=True, status="streaming", written="0/3000200", flushed="0/3000200", recovery=True,
                timeline=1):
    if not monitor:
        status = written = flushed = None
    if not present:
        status = written = flushed = None
    return [(str(SYSTEM), 5, recovery, monitor, received, replay, pause, present, status, written, flushed,
             timeline)]


def writer_answers(row=None, senders=None):
    return {diagnostics.WRITER_SQL: row or writer_row(),
            diagnostics.WALSENDER_SQL: senders if senders is not None else
            sender_rows(("streaming", "0/3000200", "0/3000200", "0/3000200", "0/3000100"))}


def standby_answers(row=None):
    return {diagnostics.STANDBY_SQL: row or standby_row()}


class WriterSampleTests(unittest.TestCase):
    def sample(self, answers, name="txa3-stream"):
        connection = FakeConnection("writer", answers)
        return diagnostics.sample_writer(connection, "writer", name), connection

    def test_privileged_sample(self):
        sample, connection = self.sample(writer_answers())
        self.assertEqual("monitor", sample["privileges"])
        self.assertEqual(dict(system=SYSTEM, database=5, in_recovery=False), sample["identity"])
        self.assertEqual((0x3000200, 1), (sample["flush_lsn"], sample["timeline"]))
        self.assertEqual(dict(state="streaming", sent_lsn=0x3000200, write_lsn=0x3000200, flush_lsn=0x3000200,
                              replay_lsn=0x3000100), sample["walsender"])
        self.assertEqual({}, sample["unavailable"])
        self.assertEqual([diagnostics.WRITER_SQL, diagnostics.WALSENDER_SQL], [sql for _, sql, _ in connection.log])
        self.assertEqual(("txa3-stream",), connection.log[1][2])
        self.assertLessEqual(sample["started_at"], sample["ended_at"])

    def test_positions_hidden_without_privileges(self):
        hidden = sender_rows((None, None, None, None, None))
        sample, _ = self.sample(writer_answers(writer_row(monitor=False), hidden))
        self.assertEqual("basic", sample["privileges"])
        self.assertEqual(dict(state=None, sent_lsn=None, write_lsn=None, flush_lsn=None, replay_lsn=None),
                         sample["walsender"])
        self.assertEqual(dict(walsender="privilege"), sample["unavailable"])

    def test_no_or_several_walsenders(self):
        sample, _ = self.sample(writer_answers(senders=[]))
        self.assertEqual((None, dict(walsender="absent")), (sample["walsender"], sample["unavailable"]))
        two = sender_rows(("streaming", "0/1", "0/1", "0/1", "0/1"), ("catchup", "0/1", "0/1", "0/1", "0/1"))
        sample, _ = self.sample(writer_answers(senders=two))
        self.assertEqual((None, dict(walsender="ambiguous")), (sample["walsender"], sample["unavailable"]))

    def test_unnamed_walsender_is_not_looked_up(self):
        sample, connection = self.sample(writer_answers(), name=None)
        self.assertEqual(dict(walsender="not-applicable"), sample["unavailable"])
        self.assertEqual([diagnostics.WRITER_SQL], [sql for _, sql, _ in connection.log])

    def test_statement_errors(self):
        for code, reason in (("57014", "timeout"), ("42501", "error:42501"), (None, "connect-failed")):
            with self.subTest(code=code):
                sample, _ = self.sample({diagnostics.WRITER_SQL: sql_error(code)})
                self.assertIsNone(sample["identity"])
                self.assertIsNone(sample["flush_lsn"])
                self.assertEqual(dict(identity=reason), sample["unavailable"])

    def test_writer_in_recovery(self):
        sample, _ = self.sample(writer_answers(writer_row(flush=None, walfile=None, recovery=True), []))
        self.assertTrue(sample["identity"]["in_recovery"])
        self.assertIsNone(sample["flush_lsn"])


class StandbySampleTests(unittest.TestCase):
    def sample(self, answers):
        return diagnostics.sample_standby(FakeConnection("reader", answers), "reader")

    def test_privileged_sample(self):
        sample = self.sample(standby_answers(standby_row(replay="0/3000100", pause="paused")))
        self.assertEqual("monitor", sample["privileges"])
        self.assertEqual(dict(system=SYSTEM, database=5, in_recovery=True), sample["identity"])
        self.assertEqual((0x3000200, 0x3000100, "paused", "streaming", 0x3000200, 0x3000200),
                         (sample["receive_lsn"], sample["replay_lsn"], sample["pause_state"], sample["receiver"],
                          sample["written_lsn"], sample["flushed_lsn"]))
        self.assertEqual({}, sample["unavailable"])

    def test_without_privileges(self):
        sample = self.sample(standby_answers(standby_row(monitor=False)))
        self.assertEqual(("basic", "present", None, None),
                         (sample["privileges"], sample["receiver"], sample["written_lsn"], sample["flushed_lsn"]))
        self.assertEqual(dict(written_lsn="privilege", flushed_lsn="privilege"), sample["unavailable"])

    def test_no_wal_receiver(self):
        sample = self.sample(standby_answers(standby_row(present=False)))
        self.assertEqual("absent", sample["receiver"])
        self.assertEqual(dict(written_lsn="absent", flushed_lsn="absent"), sample["unavailable"])

    def test_never_streamed(self):
        sample = self.sample(standby_answers(standby_row(received=None, present=False)))
        self.assertIsNone(sample["receive_lsn"])

    def test_the_timeline_of_the_replay_is_sampled(self):
        self.assertEqual(2, self.sample(standby_answers(standby_row(timeline=2)))["timeline"])
        self.assertIsNone(self.sample(standby_answers(standby_row(timeline=None)))["timeline"])

    def test_statement_error(self):
        sample = self.sample({diagnostics.STANDBY_SQL: sql_error("55000")})
        self.assertEqual((None, dict(identity="error:55000")), (sample["identity"], sample["unavailable"]))


def context(request="o3-c3a-1", endpoint="reader"):
    return dict(request=request, side="read", phase="wait", outcome="TIMEOUT", phase_result="timeout",
                started_at=T0, ended_at=T0,
                node=dict(endpoint=endpoint, system=SYSTEM, database=5, backend_pid=4242, backend_start=T0,
                          in_recovery=True),
                authority_generation="0123456789abcdef",
                target=dict(kind="exact", lsn=TARGET, timeline=1, token_sha256="fedcba9876543210"),
                replay=None)


class Declaration:
    writer = "writer"
    database = "postgres"
    revision = (1, 2, "0123456789abcdef" + "0" * 48)

    def __init__(self):
        self.endpoints = {name: types.SimpleNamespace(label=name, route="direct", host=f"{name}.txa4.invalid",
                                                      address="127.0.0.1", port=port, ca=pathlib.Path(f"/ca/{name}"))
                          for name, port in (("writer", 55001), ("reader", 55002))}

    def endpoint(self, label, *, writer=False):
        if label not in self.endpoints or writer != (label == "writer"):
            raise client.Refusal("AUTHORITY_UNKNOWN")
        return self.endpoints[label]


class AuthorityFile:
    def load(self):
        return Declaration()


class DiagnosticsTests(unittest.TestCase):
    def make(self, connect, **options):
        sink = record.MemorySink()
        diag = diagnostics.TimeoutDiagnostics(AuthorityFile(), user="txa28_diag", passfile="/run/diag.pass",
                                              sink=sink, walsender_names={"reader": "txa3-stream"},
                                              connect=connect, **options)
        self.addCleanup(diag.close)
        return diag, sink

    def test_samples_the_writer_before_the_standby_and_writes_one_record(self):
        log, opened = [], []

        def connect(declaration, endpoint):
            answers = writer_answers() if endpoint.label == "writer" else standby_answers(
                standby_row(replay="0/3000100"))
            connection = FakeConnection(endpoint.label, answers, log)
            opened.append(connection)
            return connection

        diag, sink = self.make(connect)
        self.assertTrue(diag.submit(context()))
        self.assertTrue(diag.drain(5))
        self.assertEqual(1, len(sink.records))
        rec = sink.records[0]
        self.assertEqual([], record.validate_record(rec))
        self.assertEqual("NOT_REPLAYED", rec["classification"]["class"])
        self.assertEqual(["writer", "writer", "reader"], [label for label, _, _ in log])
        self.assertTrue(all(connection.closed for connection in opened))
        self.assertEqual(["writer", "reader"], [connection.label for connection in opened])
        self.assertEqual(dict(submitted=1, written=1, skipped=0, failed=0), diag.stats())

    def test_connection_failure_gives_an_incomplete_record(self):
        def connect(declaration, endpoint):
            if endpoint.label == "writer":
                raise sql_error(None)
            return FakeConnection(endpoint.label, standby_answers())

        diag, sink = self.make(connect)
        diag.submit(context())
        self.assertTrue(diag.drain(5))
        rec = sink.records[0]
        self.assertEqual("INCOMPLETE", rec["classification"]["class"])
        self.assertEqual(dict(identity="connect-failed"), rec["samples"][0]["unavailable"])
        self.assertEqual("standby", rec["samples"][1]["node"])

    def test_a_changed_authority_is_not_sampled(self):
        # The nodes of another generation need not be those the read used.
        opened = []

        class Changed(AuthorityFile):
            def load(self):
                declaration = Declaration()
                declaration.revision = (1, 3, "f" * 64)
                return declaration

        def connect(declaration, endpoint):
            opened.append(endpoint.label)
            return FakeConnection(endpoint.label, writer_answers() if endpoint.label == "writer"
                                  else standby_answers())

        sink = record.MemorySink()
        diag = diagnostics.TimeoutDiagnostics(Changed(), user="txa28_diag", passfile="/run/diag.pass", sink=sink,
                                              walsender_names={"reader": "txa3-stream"}, connect=connect)
        self.addCleanup(diag.close)
        diag.submit(context())
        self.assertTrue(diag.drain(5))
        rec = sink.records[0]
        self.assertEqual([], opened)
        self.assertEqual(("INCOMPLETE", ["authority-changed"]),
                         (rec["classification"]["class"], rec["classification"]["basis"]))
        self.assertEqual(["standby"], [sample["node"] for sample in rec["samples"]])
        self.assertEqual(dict(identity="authority-changed"), rec["samples"][0]["unavailable"])
        self.assertEqual([], record.validate_record(rec))

    def test_close_keeps_its_timeout_while_a_sample_hangs(self):
        release, entered = threading.Event(), threading.Event()

        def connect(declaration, endpoint):
            entered.set()
            release.wait(3)
            raise sql_error(None)

        diag, _ = self.make(connect, queue_limit=1)
        self.addCleanup(release.set)
        self.assertTrue(diag.submit(context("r1")))
        self.assertTrue(entered.wait(5))
        self.assertTrue(diag.submit(context("r2")))
        started = time.monotonic()
        diag.close(timeout=0.2)
        self.assertLess(time.monotonic() - started, 1.5)

    def test_a_full_queue_skips_without_blocking(self):
        release, entered = threading.Event(), threading.Event()

        def connect(declaration, endpoint):
            entered.set()
            release.wait(5)
            return FakeConnection(endpoint.label, writer_answers() if endpoint.label == "writer"
                                  else standby_answers())

        diag, sink = self.make(connect, queue_limit=1)
        self.assertTrue(diag.submit(context("r1")))
        self.assertTrue(entered.wait(5))
        self.assertTrue(diag.submit(context("r2")))
        self.assertFalse(diag.submit(context("r3")))
        release.set()
        self.assertTrue(diag.drain(5))
        self.assertEqual(["r1", "r2"], [rec["request"] for rec in sink.records])
        self.assertEqual(dict(submitted=3, written=2, skipped=1, failed=0), diag.stats())

    def test_an_unexpected_failure_is_counted(self):
        def connect(declaration, endpoint):
            return FakeConnection(endpoint.label, writer_answers() if endpoint.label == "writer"
                                  else standby_answers())

        diag, sink = self.make(connect)
        bad = context()
        bad["request"] = "has space"
        diag.submit(bad)
        self.assertTrue(diag.drain(5))
        self.assertEqual([], sink.records)
        self.assertEqual(1, diag.stats()["failed"])

    def test_closed_diagnostics_refuse_new_work(self):
        diag, sink = self.make(lambda declaration, endpoint: None)
        diag.close()
        self.assertFalse(diag.submit(context()))
        self.assertEqual(1, diag.stats()["skipped"])

    def test_dial_uses_the_declared_endpoint_and_its_own_identity(self):
        seen = []

        def connect(**options):
            seen.append(options)
            return FakeConnection("dial", {})

        diag, _ = self.make(None)
        with mock.patch.object(diagnostics.psycopg2, "connect", connect):
            connection = diag._dial(Declaration(), Declaration().endpoints["writer"])
        self.assertTrue(connection.autocommit)
        options = seen[0]
        self.assertEqual(("writer.txa4.invalid", "127.0.0.1", 55001, "postgres", "txa28_diag", "/run/diag.pass"),
                         (options["host"], options["hostaddr"], options["port"], options["dbname"], options["user"],
                          options["passfile"]))
        self.assertEqual(("verify-full", "/ca/writer", "require"),
                         (options["sslmode"], options["sslrootcert"], options["channel_binding"]))
        self.assertEqual(diagnostics.APPLICATION_NAME, options["application_name"])
        self.assertIn("statement_timeout", options["options"])

    def test_dial_gives_up_on_a_lost_peer(self):
        # Without keepalives and a TCP user timeout a sample waits for a lost peer as long
        # as the kernel retransmits, and every later timeout finds the queue full.
        seen = []

        def connect(**options):
            seen.append(options)
            return FakeConnection("dial", {})

        diag, _ = self.make(None)
        with mock.patch.object(diagnostics.psycopg2, "connect", connect):
            diag._dial(Declaration(), Declaration().endpoints["reader"])
        options = seen[0]
        self.assertEqual((1, 1, 1, 2), (options["keepalives"], options["keepalives_idle"],
                                        options["keepalives_interval"], options["keepalives_count"]))
        self.assertEqual(2000, options["tcp_user_timeout"])

    def test_dial_refuses_a_connection_without_tls(self):
        diag, _ = self.make(None)
        plain = FakeConnection("dial", {})
        plain.info.ssl_in_use = False
        with mock.patch.object(diagnostics.psycopg2, "connect", lambda **options: plain):
            with self.assertRaises(Error):
                diag._dial(Declaration(), Declaration().endpoints["reader"])
        self.assertTrue(plain.closed)


VECTORS = json.loads((ROOT / "test/data/token_vectors_v2.json").read_text())
TOKEN = next(vector["token"] for vector in VECTORS["tokens"] if vector["parsed"] is not None)
ANCHOR = lineage.parse_exact_token(TOKEN)


class WaitConnection:
    def __init__(self, status):
        self.status = status
        self.statements = []

    def cursor(self):
        connection = self

        class Cursor:
            description = [("status",)]

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def execute(self, sql, params=None):
                connection.statements.append(sql)

            def fetchone(self):
                return (connection.status,)
        return Cursor()


class Recorder:
    def __init__(self, error=None):
        self.contexts = []
        self.error = error

    def submit(self, item):
        self.contexts.append(item)
        if self.error:
            raise self.error
        return True


def session(diag, status="timeout", wait_outcome="BEHIND"):
    """A session whose server answers are stand-ins; the read cycle and the wait are the real ones."""
    instance = client.DirectSession.__new__(client.DirectSession)
    instance._lease = threading.Lock()
    instance._writer = False
    instance._diagnostics = diag
    instance._waited = None
    instance._endpoint = types.SimpleNamespace(label="reader")
    instance._identity = (ANCHOR.system, ANCHOR.database, 4242, T0, True)
    instance._negotiation = kept_negotiation(ANCHOR.system, ANCHOR.database, 4242, T0)
    connection = WaitConnection(status)
    instance.connection_stub = connection
    observation = lineage.Observation("reader", ANCHOR.system, ANCHOR.database, None,
                                      lineage.Point(ANCHOR.end - 8, ANCHOR.timeline),
                                      lineage.Point(ANCHOR.end - 4, ANCHOR.timeline), None, True, 4242)
    revision = (1, 2, 3, 4, 5, "ab" * 32)
    instance._idle = lambda: None
    instance._bound = lambda: connection
    instance._policy = lambda: types.SimpleNamespace(authority=None, revision=revision)
    instance._same_policy = lambda initial: None
    instance._observe = lambda stage, token: (observation, wait_outcome)
    return instance


class ClientHookTests(unittest.TestCase):
    def read(self, instance, coverage="BEHIND"):
        with mock.patch.object(client, "coverage", lambda authority, observation, anchor: coverage), \
                mock.patch.object(client, "eligibility", lambda authority, observation, point: client.COVERED):
            return instance.protected_read(ANCHOR.request, TOKEN, wait_ms=1000)

    def test_timeout_hands_the_context_to_the_diagnostics_after_the_outcome(self):
        recorder = Recorder()
        instance = session(recorder)
        result = self.read(instance)
        self.assertEqual("TIMEOUT", result.outcome)
        self.assertEqual([client.WAIT_SQL], instance.connection_stub.statements)
        self.assertEqual(1, len(recorder.contexts))
        item = recorder.contexts[0]
        self.assertEqual((ANCHOR.request, "read", "wait", "TIMEOUT", "timeout"),
                         (item["request"], item["side"], item["phase"], item["outcome"], item["phase_result"]))
        self.assertEqual(dict(kind="exact", lsn=ANCHOR.end, timeline=ANCHOR.timeline,
                              token_sha256=record.fingerprint(TOKEN)), item["target"])
        self.assertEqual(dict(endpoint="reader", system=ANCHOR.system, database=ANCHOR.database, backend_pid=4242,
                              backend_start=T0, in_recovery=True), item["node"])
        self.assertEqual("abababababababab", item["authority_generation"])
        self.assertEqual(dict(completed=dict(lsn=ANCHOR.end - 8, timeline=ANCHOR.timeline),
                              started=dict(lsn=ANCHOR.end - 4, timeline=ANCHOR.timeline)), item["replay"])
        self.assertLessEqual(item["started_at"], item["ended_at"])
        self.assertNotIn(TOKEN, json.dumps(item, default=str))
        self.assertIsNone(instance._waited)
        # The context is a valid record context.
        rec = record.build_record(item, None, None)
        self.assertEqual("INCOMPLETE", rec["classification"]["class"])

    def test_failing_diagnostics_do_not_change_the_outcome(self):
        recorder = Recorder(RuntimeError("diagnostics broke"))
        self.assertEqual("TIMEOUT", self.read(session(recorder)).outcome)
        self.assertEqual(1, len(recorder.contexts))

    def test_other_outcomes_are_not_diagnosed(self):
        recorder = Recorder()
        self.assertEqual("TOPOLOGY_CHANGED", self.read(session(recorder, status="not in recovery")).outcome)
        self.assertEqual("DIVERGED", self.read(session(recorder), coverage="DIVERGED").outcome)
        self.assertEqual([], recorder.contexts)

    def test_without_diagnostics_nothing_is_kept(self):
        instance = session(None)
        self.assertEqual("TIMEOUT", self.read(instance).outcome)
        self.assertIsNone(instance._waited)
        self.assertEqual([client.WAIT_SQL], instance.connection_stub.statements)

    def test_a_session_built_without_init_still_reads(self):
        # Laboratory tests build sessions with __new__; the hook must not need __init__.
        instance = session(None)
        del instance._waited
        del instance._diagnostics
        self.assertEqual("TIMEOUT", self.read(instance).outcome)

    def test_clients_pass_their_diagnostics_to_new_sessions(self):
        recorder = Recorder()
        direct = client.DirectClient(AuthorityFile(), user="u", passfile="/p", diagnostics=recorder)
        with mock.patch.object(client, "DirectSession", lambda *args, **kwargs: kwargs):
            self.assertIs(recorder, direct._new_session(None, None, None, False)["diagnostics"])
        self.assertIsNone(client.DirectClient(AuthorityFile(), user="u", passfile="/p").diagnostics)


if __name__ == "__main__":
    unittest.main()
