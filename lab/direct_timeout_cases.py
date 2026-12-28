"""TXA-28, scenario O3: protected reads that time out for a known reason, and their records.

Laboratory only.  A writer and one asynchronous standby whose replication connection
passes through a relay (replication_relay.py).  Each case induces one condition, takes
an exact token through one caller of the reference client, the receipt workload or the
application profile (callers.py), or, for the not-flushed case, a numeric target.  It then
lets a protected read with a short wait time out and keeps the record that the
diagnostics wrote.  The stall cases run with diagnostics that have the privileges of
pg_read_all_stats ("monitor") and with diagnostics without them ("basic"), and all but
the not-flushed case also without diagnostics ("off"); the case whose diagnostics cannot
log in runs only with those ("broken"), and the read without a stall runs with "monitor"
and "off" (PLAN in audit_timeout_record.py).  Both diagnostic arms use logins of their
own, members of txanchor_diagnostics with EXECUTE on txanchor.validate(text), which
reads the node identity; the documented grants of txanchor_diagnostics stay as they are.

An observer on superuser connections samples the writer and the standby before each
protected read, at the timeout and after the record, and in the not-flushed case at the
timeout and after the record; audit_timeout_record.py classifies the cases from those
samples alone.  Both nodes log every statement so that the audit can check which
sessions ran what.

The not-flushed case cannot occur with an exact token: the capture returns a token only
after the writer has flushed the commit.  That case therefore uses the numeric baseline:
the insert position after an asynchronous commit that the WAL writer has not yet
flushed, and WAIT FOR LSN on the standby, with the same diagnostics.
"""

import json
import os
import secrets
import time
from contextlib import ExitStack
from datetime import datetime, timezone

from application_fixture import ApplicationFixture
from audit_timeout_record import PLAN
from callers import CALLERS, write
from capture_boundaries import configure
from capture_oracle import query, require, value
from contract_sql import IDENTITY_SQL, WAIT_SQL
from direct_fixture import commit_record, decided
from lineage import parse_exact_token, parse_lsn
from replication_relay import Relay
import timeout_diagnostics
import timeout_record

DIAG_USER = "txa28_diag"
BASIC_USER = "txa28_basic"
STREAM = "txa3-stream"
WAIT_MS = 1000
APPLY_DELAY_MS = 5000
FILL_BATCHES = 192
SETTLE_S = 60
LOG_SETTINGS = dict(log_statement="all", log_line_prefix="%m [%p] [%a] ", log_timezone="UTC")
WRITER_SETTINGS = dict(wal_writer_delay="10s", **LOG_SETTINGS)
STANDBY_SETTINGS = dict(max_standby_streaming_delay="120s", max_standby_archive_delay="30s",
                        wal_receiver_status_interval="1s", recovery_min_apply_delay="0", **LOG_SETTINGS)
OBSERVED_SETTINGS = ["log_statement", "log_line_prefix", "log_timezone", "wal_writer_delay",
                     "wal_receiver_status_interval", "wal_retrieve_retry_interval", "wal_sender_timeout",
                     "wal_receiver_timeout", "max_standby_streaming_delay", "recovery_min_apply_delay",
                     "synchronous_commit", "synchronous_standby_names"]
SETTINGS_SQL = "SELECT name, setting FROM pg_catalog.pg_settings WHERE name = ANY(%s) ORDER BY name"
OBSERVE_WRITER_SQL = """
    SELECT pg_catalog.pg_current_wal_flush_lsn()::text,
           coalesce((SELECT pg_catalog.json_agg(pg_catalog.json_build_array(state, sent_lsn::text, write_lsn::text,
                                                                            flush_lsn::text, replay_lsn::text))
                     FROM pg_catalog.pg_stat_replication WHERE application_name = %s), '[]'::json)
"""
OBSERVE_READER_SQL = """
    SELECT pg_catalog.pg_last_wal_receive_lsn()::text, pg_catalog.pg_last_wal_replay_lsn()::text,
           pg_catalog.pg_get_wal_replay_pause_state(),
           (SELECT pg_catalog.json_build_array(status, written_lsn::text, flushed_lsn::text)
            FROM pg_catalog.pg_stat_wal_receiver)
"""
CLIENT_BACKENDS_SQL = """
    SELECT count(*) FROM pg_catalog.pg_stat_activity
    WHERE usename = ANY(%s) AND pid <> pg_catalog.pg_backend_pid()
"""
FILL_SQL = "INSERT INTO public.txa28_fill SELECT pg_catalog.repeat('x', 1000) FROM pg_catalog.generate_series(1, 1000)"


def now():
    return datetime.now(timezone.utc)


def stamp(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _secret_file(path, line):
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w", encoding="ascii") as stream:
        stream.write(line)


class TimeoutFixture(ApplicationFixture):
    """The fixture of both callers with diagnostic logins of their own."""

    def __init__(self, path, evidence, port):
        super().__init__(path, evidence, port)
        self.diag_password = secrets.token_hex(24)
        self.diag_passfile = self.path / "diag.passfile"
        _secret_file(self.diag_passfile, f"*:*:*:{DIAG_USER}:{self.diag_password}\n")
        self.basic_password = secrets.token_hex(24)
        self.basic_passfile = self.path / "basic.passfile"
        _secret_file(self.basic_passfile, f"*:*:*:{BASIC_USER}:{self.basic_password}\n")
        self.broken_passfile = self.path / "broken.passfile"
        _secret_file(self.broken_passfile, f"*:*:*:{DIAG_USER}:{secrets.token_hex(24)}\n")

    def secrets(self):
        return [*super().secrets(), self.diag_password, self.basic_password]

    def start(self, node):
        auth = node.data / "pg_hba.conf"
        rules = "".join(f"hostssl all {user} 127.0.0.1/32 scram-sha-256\n"
                        f"hostnossl all {user} 127.0.0.1/32 reject\n" for user in (DIAG_USER, BASIC_USER))
        if rules not in auth.read_text():
            auth.write_text(rules + auth.read_text())
        super().start(node)

    def init_writer(self, name):
        node = super().init_writer(name)
        with node.connection() as conn:
            query(conn, f"CREATE ROLE {DIAG_USER} LOGIN PASSWORD %s", self.diag_password)
            query(conn, f"CREATE ROLE {BASIC_USER} LOGIN PASSWORD %s", self.basic_password)
            query(conn, f"GRANT txanchor_diagnostics TO {DIAG_USER}, {BASIC_USER}")
            # The node identity comes from txanchor.validate(NULL), which the documented
            # txanchor_diagnostics role does not grant: grant it to the logins alone.
            query(conn, f"GRANT EXECUTE ON FUNCTION txanchor.validate(text) TO {DIAG_USER}, {BASIC_USER}")
            query(conn, f"GRANT pg_monitor TO {DIAG_USER}")
            query(conn, "CREATE TABLE public.txa28_fill (payload text)")
        return node


def topology(fixture):
    writer = fixture.init_writer("writer")
    configure(writer.data, **WRITER_SETTINGS)
    fixture.programs.run("cluster.log", "pg_ctl", "-D", writer.data, "reload")
    fixture.wait(writer, lambda c: value(c, "SHOW log_statement") == "all" and
                 value(c, "SHOW wal_writer_delay") == "10s", "logging and WAL writer settings")
    base = fixture.backup(writer, "base")
    relay = Relay(fixture.allocate_port(), writer.port)
    reader = fixture.standby(base, "reader", upstream=writer, start=False)
    configure(reader.data, primary_conninfo=f"host=127.0.0.1 port={relay.port} application_name={STREAM}",
              **STANDBY_SETTINGS)
    fixture.start(reader)
    fixture.ready(reader)
    authority = fixture.authority(writer, [reader])
    fixture.declare(authority, writer, [reader])
    fixture.evidence.save("nodes", dict(role="relay", port=relay.port, target=writer.port))
    return writer, reader, relay


class O3:
    def __init__(self, fixture, writer, reader, relay, caller="receipt"):
        self.fixture = fixture
        self.caller = CALLERS[caller](fixture)
        self.evidence = fixture.evidence
        self.writer, self.reader, self.relay = writer, reader, relay
        self.declaration_file = fixture.client.authority_file
        self.records = (self.evidence.path / "records.jsonl").open("a", encoding="ascii")
        sink = timeout_record.JsonLinesSink(self.records)
        names = {reader.name: STREAM}

        def diagnostics(user, passfile):
            return timeout_diagnostics.TimeoutDiagnostics(self.declaration_file, user=user, passfile=passfile,
                                                          sink=sink, walsender_names=names)

        self.arms = dict(monitor=diagnostics(DIAG_USER, fixture.diag_passfile),
                         basic=diagnostics(BASIC_USER, fixture.basic_passfile),
                         broken=diagnostics(DIAG_USER, fixture.broken_passfile), off=None)

    def __enter__(self):
        self.stack = ExitStack()
        self.watch = self.stack.enter_context(self.writer.connection())
        self.control = self.stack.enter_context(self.reader.connection())
        self.asynchronous = self.stack.enter_context(self.writer.connection())
        query(self.asynchronous, "SET synchronous_commit = off")
        return self

    def __exit__(self, *exc):
        for arm in self.arms.values():
            if arm is not None:
                arm.close()
        self.records.close()
        self.stack.close()

    # Observation and control, all on superuser connections of the lab.

    def observe(self, label):
        started = now()
        flush, senders = query(self.watch, OBSERVE_WRITER_SQL, STREAM)[0]
        middle = now()
        received, replay, pause, receiver = query(self.control, OBSERVE_READER_SQL)[0]
        return dict(label=label, started=stamp(started), middle=stamp(middle), ended=stamp(now()), flush=flush,
                    walsenders=senders, received=received, replay=replay, pause=pause, receiver=receiver)

    def settings(self):
        return [dict(node=node, name=name, setting=setting)
                for node, conn in (("writer", self.watch), ("reader", self.control))
                for name, setting in query(conn, SETTINGS_SQL, OBSERVED_SETTINGS)]

    def await_state(self, predicate, description, limit=SETTLE_S):
        stop = time.monotonic() + limit
        while True:
            result = predicate()
            if result:
                return result
            require(time.monotonic() < stop, f"BLOCKED: the lab did not reach {description}")
            time.sleep(0.02)

    def flush_lsn(self):
        return parse_lsn(value(self.watch, "SELECT pg_catalog.pg_current_wal_flush_lsn()::text"))

    def sent_lsn(self):
        rows = value(self.watch, "SELECT coalesce(pg_catalog.json_agg(sent_lsn::text), '[]'::json) "
                                 "FROM pg_catalog.pg_stat_replication WHERE application_name = %s", STREAM)
        return parse_lsn(rows[0]) if len(rows) == 1 and rows[0] else None

    def reader_lsn(self, function):
        text = value(self.control, f"SELECT pg_catalog.{function}()::text")
        return parse_lsn(text) if text else 0

    def pause_state(self):
        return value(self.control, "SELECT pg_catalog.pg_get_wal_replay_pause_state()")

    def pause(self):
        query(self.control, "SELECT pg_catalog.pg_wal_replay_pause()")
        self.await_state(lambda: self.pause_state() == "paused", "paused replay")

    def resume(self):
        query(self.control, "SELECT pg_catalog.pg_wal_replay_resume()")
        self.await_state(lambda: self.pause_state() == "not paused", "resumed replay")

    def set_delay(self, delay_ms):
        configure(self.reader.data, recovery_min_apply_delay=f"{delay_ms}ms")
        query(self.control, "SELECT pg_catalog.pg_reload_conf()")
        self.await_state(lambda: int(value(self.control, "SELECT setting FROM pg_catalog.pg_settings "
                                                         "WHERE name = 'recovery_min_apply_delay'")) == delay_ms,
                         f"recovery_min_apply_delay {delay_ms} ms")

    def streaming(self):
        rows = value(self.watch, "SELECT coalesce(pg_catalog.json_agg(state), '[]'::json) "
                                 "FROM pg_catalog.pg_stat_replication WHERE application_name = %s", STREAM)
        return rows == ["streaming"]

    def settle(self):
        """Relay passing, replay running without delay and caught up, no client or diagnostic session left."""
        self.relay.set_mode("pass")
        if self.pause_state() != "not paused":
            self.resume()
        if int(value(self.control, "SELECT setting FROM pg_catalog.pg_settings "
                                   "WHERE name = 'recovery_min_apply_delay'")):
            self.set_delay(0)
        self.await_state(self.streaming, "a streaming walsender")
        target = self.flush_lsn()
        self.await_state(lambda: self.reader_lsn("pg_last_wal_replay_lsn") >= target, "the writer's flushed WAL")
        logins = [self.caller.user, self.caller.reader_user, DIAG_USER, BASIC_USER]
        for conn in (self.watch, self.control):
            self.await_state(lambda: value(conn, CLIENT_BACKENDS_SQL, logins) == 0,
                             "no client or diagnostic sessions")

    # The conditions.

    def detach(self):
        self.relay.set_mode("cut")
        self.await_state(lambda: value(self.watch, "SELECT count(*) FROM pg_catalog.pg_stat_replication "
                                                   "WHERE application_name = %s", STREAM) == 0
                         and value(self.control, "SELECT count(*) FROM pg_catalog.pg_stat_wal_receiver") == 0,
                         "no walsender and no WAL receiver")
        return dict(relay="cut")

    def block_sender(self):
        """Hold the relay and write WAL until the walsender stops sending."""
        self.relay.set_mode("hold")
        previous, steady = None, 0
        for batch in range(1, FILL_BATCHES + 1):
            query(self.watch, FILL_SQL)
            time.sleep(0.05)
            sent = self.sent_lsn()
            steady = steady + 1 if sent is not None and sent == previous and self.flush_lsn() > sent else 0
            if steady >= 3:
                return dict(relay="hold", batches=batch, sent=timeout_record.lsn_text(sent))
            previous = sent
        raise RuntimeError("BLOCKED: the walsender kept sending while the relay was held")

    def await_sent(self, anchor):
        self.await_state(lambda: (self.sent_lsn() or 0) >= anchor.end, "the walsender sending the commit", 10)
        require(self.reader_lsn("pg_last_wal_receive_lsn") < anchor.end,
                "BLOCKED: the standby received the commit through a held relay")
        return dict(relay="hold")

    def await_received(self, anchor):
        self.await_state(lambda: self.reader_lsn("pg_last_wal_receive_lsn") >= anchor.end,
                         "the standby receiving the commit", 10)

    def release(self, case):
        self.relay.set_mode("pass")
        if case == "c2b-sender-blocked":
            self.settle()
            query(self.watch, "TRUNCATE public.txa28_fill")
        self.settle()

    # One run.

    def run(self, case, arm, rep):
        request = f"o3-{case}-{arm}-{rep}"
        self.settle()
        if case == "c1-not-flushed":
            return self.not_flushed(request, case, arm, rep)
        condition = {}
        if case == "c2a-detached":
            condition = self.detach()
        elif case == "c2b-sender-blocked":
            condition = self.block_sender()
        elif case == "c2c-in-flight":
            self.relay.set_mode("hold")
        elif case in ("c3a-replay-paused", "c4-replayed", "c5-no-diagnostic-login"):
            self.pause()
            condition = dict(replay="paused")
        elif case == "c3b-apply-delay":
            self.set_delay(APPLY_DELAY_MS)
            condition = dict(recovery_min_apply_delay_ms=APPLY_DELAY_MS)
        since = value(self.watch, "SELECT pg_catalog.pg_current_wal_flush_lsn()::text")
        captured = write(self.caller, request)
        token = self.caller.token(captured)
        anchor = parse_exact_token(token)
        commit = commit_record(self.watch, since, anchor.xid)
        if case == "c2c-in-flight":
            condition = self.await_sent(anchor)
        elif case.startswith(("c3", "c4", "c5")):
            self.await_received(anchor)
        on_timeout = None
        if case == "c4-replayed":
            def on_timeout(observations):
                self.resume()
                self.await_state(lambda: self.reader_lsn("pg_last_wal_replay_lsn") >= anchor.end,
                                 "replay of the commit", 10)
                observations.append(self.observe("pre_sample"))
        try:
            entry = self.read(request, captured, arm, on_timeout)
        finally:
            self.release(case)
        entry.update(case=case, arm=arm, rep=rep, request=request, condition=condition, captures=1,
                     target=dict(kind="exact", lsn=timeout_record.lsn_text(anchor.end), timeline=anchor.timeline),
                     token=token, token_sha256=timeout_record.fingerprint(token), xid=anchor.xid, commit=commit,
                     write=dict(decided(captured), outcome=captured.outcome, token=token),
                     forbidden=entry["forbidden"] + [f"op-{request}", "txa4-receipt"])
        return entry

    def read(self, request, captured, arm, on_timeout=None):
        diagnostics = self.arms[arm]
        before = diagnostics.stats() if diagnostics else None
        observations, marks = [], {}

        def handler(session, name, details):
            if name == "wait_finished":
                marks["wait_status"] = details["status"]
                observations.append(self.observe("at_timeout"))
                if on_timeout is not None:
                    on_timeout(observations)

        started = now()
        client = self.caller.client
        client.diagnostics = diagnostics
        try:
            with client.open(self.reader.name) as session:
                session.handler = handler
                # Also a read that never finishes a wait is observed before and after it.
                observations.append(self.observe("before_read"))
                result = self.caller.read(session, request, captured, wait_ms=WAIT_MS)
                pid, trace = session._identity[2], list(session.trace)
        finally:
            client.diagnostics = None
        if diagnostics is not None:
            require(diagnostics.drain(30), "BLOCKED: the diagnostics did not finish")
        observations.append(self.observe("post_sample"))
        after = diagnostics.stats() if diagnostics else None
        return dict(decided(result), outcome=result.outcome, value=self.caller.returned(result), trace=trace,
                    effects=self.caller.effects(self.watch, request), wait_status=marks.get("wait_status"),
                    reader_pid=pid, started=stamp(started), ended=stamp(now()), observations=observations,
                    stats=None if before is None else {key: after[key] - before[key] for key in after},
                    forbidden=self.forbidden())

    def forbidden(self):
        declaration = self.declaration_file.load()
        values = [str(path) for path in (self.fixture.path, self.fixture.passfile, self.fixture.app_passfile,
                                         self.fixture.diag_passfile, self.fixture.basic_passfile)]
        for endpoint in declaration.endpoints.values():
            values += [endpoint.host, endpoint.address, str(endpoint.ca)]
        return sorted(set(values))

    def induce_not_flushed(self):
        """A numeric target the WAL writer has not yet flushed, and the attempts it took."""
        for attempt in range(1, 4):
            # A checkpoint in progress flushes the WAL when it completes; finish one first.
            query(self.watch, "CHECKPOINT")
            query(self.asynchronous, "INSERT INTO public.txa28_fill VALUES ('async-a')")
            first = parse_lsn(value(self.asynchronous, "SELECT pg_catalog.pg_current_wal_insert_lsn()::text"))
            # Right after the WAL writer's flush, an asynchronous commit waits for its next one.
            self.await_state(lambda: self.flush_lsn() >= first, "the WAL writer's flush", 30)
            query(self.asynchronous, "INSERT INTO public.txa28_fill VALUES ('async-b')")
            target = parse_lsn(value(self.asynchronous, "SELECT pg_catalog.pg_current_wal_insert_lsn()::text"))
            if self.flush_lsn() < target:
                return target, attempt
        raise RuntimeError("BLOCKED: the asynchronous commit was flushed at once")

    def not_flushed(self, request, case, arm, rep):
        """The numeric baseline: a target the WAL writer has not yet flushed."""
        target, attempt = self.induce_not_flushed()
        diagnostics = self.arms[arm]
        before = diagnostics.stats()
        declaration = self.declaration_file.load()
        endpoint = declaration.endpoint(self.reader.name)
        connection = self.caller.client._connect(endpoint, declaration, user=self.caller.reader_user)
        try:
            connection.autocommit = True
            with connection.cursor() as cursor:
                cursor.execute(IDENTITY_SQL)
                _, system, database, pid, backend_start, recovery = cursor.fetchone()
                started = now()
                cursor.execute(WAIT_SQL, (timeout_record.lsn_text(target), f"{WAIT_MS}ms"))
                status, = cursor.fetchone()
                ended = now()
        finally:
            connection.close()
        observations = [self.observe("at_timeout")]
        if status == "timeout":
            diagnostics.submit(dict(
                request=request, side="read", phase="wait", outcome="TIMEOUT", phase_result="timeout",
                started_at=started, ended_at=ended,
                node=dict(endpoint=self.reader.name, system=int(system), database=database, backend_pid=pid,
                          backend_start=backend_start, in_recovery=recovery),
                authority_generation=declaration.revision[-1][:16],
                target=dict(kind="lsn", lsn=target, timeline=None, token_sha256=None), replay=None))
            require(diagnostics.drain(30), "BLOCKED: the diagnostics did not finish")
        observations.append(self.observe("post_sample"))
        after = diagnostics.stats()
        # Make the asynchronous commits durable before the next case.
        query(self.watch, "INSERT INTO public.txa28_fill VALUES ('sync')")
        query(self.watch, "TRUNCATE public.txa28_fill")
        return dict(case=case, arm=arm, rep=rep, request=request, outcome="TIMEOUT" if status == "timeout" else status,
                    wait_status=status, reader_pid=pid, started=stamp(started), ended=stamp(now()),
                    observations=observations, stats={key: after[key] - before[key] for key in after},
                    condition=dict(attempts=attempt, checkpoint="before each attempt", wal_writer_delay="10s"), captures=0,
                    target=dict(kind="lsn", lsn=timeout_record.lsn_text(target), timeline=None),
                    token=None, token_sha256=None, forbidden=self.forbidden())


def o3(fixture, *, repeat, cases=None, caller="receipt"):
    cases = list(cases or PLAN)
    writer, reader, relay = topology(fixture)
    (fixture.evidence.path / "plan.json").write_text(json.dumps(dict(
        cases=cases, repeat=repeat, wait_ms=WAIT_MS, apply_delay_ms=APPLY_DELAY_MS, caller=caller), sort_keys=True))
    (fixture.evidence.path / "diagnostic-sql.json").write_text(json.dumps(dict(
        writer=timeout_diagnostics.WRITER_SQL, walsender=timeout_diagnostics.WALSENDER_SQL,
        standby=timeout_diagnostics.STANDBY_SQL), sort_keys=True))
    try:
        with O3(fixture, writer, reader, relay, caller) as lab:
            for entry in lab.settings():
                fixture.evidence.save("settings", entry)
            for rep in range(1, repeat + 1):
                for case in cases:
                    for arm in PLAN[case]["expected"]:
                        fixture.evidence.save("runs", lab.run(case, arm, rep))
            lab.settle()
            stats = {arm: diagnostics.stats() for arm, diagnostics in lab.arms.items() if diagnostics}
    finally:
        relay.close()
    fixture.evidence.save("diagnostics", stats)
    return fixture.secrets()
