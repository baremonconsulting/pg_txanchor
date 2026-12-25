"""TXA-57, cases O1-D and O3-D: the end-to-end deadline of the reference client.

Laboratory only.  A writer with one synchronous standby ("sync") and one asynchronous
standby that serves the protected reads ("reader").  The client reaches the writer
through a loopback relay (replication_relay.py) that the declaration names as the
writer's endpoint, so that the lab can cut or hold the client's connections, the cancel
connection included; the lab's own superuser connections go to the servers directly.

Each case first sets up its condition, then starts one Deadline for the request and
passes it to every session of the request (PLAN in audit_deadline.py):

  a  the synchronous standby's WAL receiver is stopped; the deadline ends COMMIT's
     wait for it: the server's WARNING, EXACT with expired; the read of the same
     request is TIMEOUT; after the standby returns, a read with a fresh deadline is
     SATISFIED;
  b  the lab holds a SHARE lock on txanchor.capture_receipts, so the armed write waits;
     the deadline cancels it before COMMIT: TIMEOUT, and nothing committed;
  c  the standby's WAL receiver is stopped and the relay cuts the connection while
     COMMIT waits: COMMIT_UNKNOWN before the deadline; the writer committed;
  d  the relay holds the server-to-client direction from COMMIT on, so the cancel's
     connection cannot complete either: the client shuts its socket down one second
     after the deadline: COMMIT_UNKNOWN with expired; the writer committed;
  e  replay paused on the standby; the WAIT asks for the time left before the reserve,
     and the server's own timeout ends it: TIMEOUT with its TXA-28 record;
  f  as e with no reserve: the server's timeout and the deadline coincide, so either
     ends the read; TIMEOUT, never CANCELLED; a record only for the server's timeout;
  g  after the capture the writer holds an ACCESS EXCLUSIVE lock on the receipt table
     and the standby replays it: the WAIT succeeds, the read's snapshot waits on the
     lock, and the client cancels it at the deadline: TIMEOUT, and no TXA-28 record.

While a capture runs, a sampler on a lab connection keeps each change of the wait of the
capture's backend.  After each case the lab keeps the COMMIT record of the write
(pg_walinspect), its receipt on the writer and the client backends left.
audit_deadline.py judges the evidence alone.
"""

import json
import threading
import time
from contextlib import ExitStack
from datetime import datetime, timezone

import psycopg2.extensions

from audit_deadline import HARD_GRACE_S, PLAN
from capture_boundaries import configure
from capture_oracle import lsn_text, query, require, value
from direct_authority import Refusal
from direct_client import HARD_GRACE_S as CLIENT_GRACE_S
from direct_client import Deadline
from direct_fixture import PROBE_USER, TracedClient, TracedSession
from direct_timeout_cases import DIAG_USER, STREAM, TimeoutFixture
from lineage import parse_exact_token, parse_lsn
from replication_relay import Relay
import timeout_diagnostics
import timeout_record

SYNC_NAME = "txa57_sync"
SAMPLE_S = 0.02
SETTLE_S = 60
QUIET_S = 15
CONTROL_BUDGET_S = 10.0
LOG_SETTINGS = dict(log_statement="all", log_line_prefix="%m [%p] [%a] ", log_timezone="UTC")
STANDBY_SETTINGS = dict(max_standby_streaming_delay="120s", max_standby_archive_delay="30s",
                        wal_receiver_status_interval="1s", recovery_min_apply_delay="0", **LOG_SETTINGS)
OBSERVED_SETTINGS = ["synchronous_commit", "synchronous_standby_names", "statement_timeout",
                     "client_connection_check_interval", "wal_receiver_status_interval", "wal_sender_timeout",
                     "log_statement", "log_line_prefix", "log_timezone"]
SETTINGS_SQL = "SELECT name, setting FROM pg_catalog.pg_settings WHERE name = ANY(%s) ORDER BY name"
WAIT_EVENT_SQL = "SELECT wait_event_type, wait_event FROM pg_catalog.pg_stat_activity WHERE pid = %s"
SENDERS_SQL = "SELECT count(*) FROM pg_catalog.pg_stat_replication WHERE application_name = %s"
CAUGHT_UP_SQL = """
    SELECT EXISTS (SELECT FROM pg_catalog.pg_stat_replication
                   WHERE application_name = %s AND state = 'streaming' AND sync_state = 'sync'
                     AND replay_lsn >= pg_catalog.pg_current_wal_flush_lsn())
"""
RECEIVERS_SQL = "SELECT count(*) FROM pg_catalog.pg_stat_wal_receiver"
CLIENT_BACKENDS_SQL = """
    SELECT count(*) FROM pg_catalog.pg_stat_activity
    WHERE usename = ANY(%s) AND pid <> pg_catalog.pg_backend_pid()
"""
RECEIPTS_SQL = "SELECT count(*) FROM txanchor.capture_receipts WHERE request_id = %s"
COMMIT_SQL = """
    SELECT start_lsn::text, end_lsn::text
    FROM public.pg_get_wal_records_info(%s, pg_catalog.pg_current_wal_flush_lsn())
    WHERE resource_manager = 'Transaction' AND record_type = 'COMMIT' AND xid = %s::xid
"""
LOCK_SQL = "LOCK TABLE txanchor.capture_receipts IN SHARE MODE"
# Only an ACCESS EXCLUSIVE lock is written to WAL, and so replayed on the standby.
EXCLUSIVE_SQL = "LOCK TABLE txanchor.capture_receipts IN ACCESS EXCLUSIVE MODE"
STANDBY_LOCK_SQL = """
    SELECT EXISTS (SELECT FROM pg_catalog.pg_locks
                   WHERE relation = 'txanchor.capture_receipts'::pg_catalog.regclass
                     AND mode = 'AccessExclusiveLock' AND granted)
"""


def stamp(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class CaseSession(TracedSession):
    """The traced session with the time of each phase, relative to the case's start.

    A hook named after a phase runs once, before that phase is traced: the relay is held
    before COMMIT is sent, and its mode change is earlier than the phase's time."""

    hooks = None

    def __init__(self, t0, *args, **kwargs):
        self.t0 = t0
        super().__init__(*args, **kwargs)

    def _phase(self, name, **details):
        if self.hooks and name in self.hooks:
            self.hooks.pop(name)()
        super()._phase(name, t=round(time.monotonic() - self.t0, 6), **details)

    def _wait(self, end, timeout):
        self._phase("wait_started", target=lsn_text(end), timeout_ms=timeout)
        super()._wait(end, timeout)


class CaseClient(TracedClient):
    t0 = 0.0

    def _new_session(self, connection, endpoint, declaration, writer):
        return CaseSession(self.t0, self.authority_file, connection, endpoint, declaration, writer,
                           diagnostics=self.diagnostics)


class WaitSampler(threading.Thread):
    """Keeps each change of one backend's wait, and acts once on the awaited one."""

    def __init__(self, sample, *, pid, waits, now, interval=SAMPLE_S, on_wait=None):
        super().__init__(name="txa57-sampler", daemon=True)
        self.sample = sample
        self.pid = pid
        self.waits = waits
        self.now = now
        self.interval = interval
        self.on_wait = on_wait
        self.stopped = threading.Event()
        self.failure = None

    def run(self):
        last, acted = object(), False
        try:
            while not self.stopped.is_set():
                state = tuple(self.sample() or (None, None))
                if state != last:
                    self.waits.append(dict(t=self.now(), pid=self.pid, wait_event_type=state[0],
                                           wait_event=state[1]))
                    last = state
                if self.on_wait is not None and not acted and state == tuple(self.on_wait[0]):
                    acted = True
                    self.on_wait[1]()
                self.stopped.wait(self.interval)
        except BaseException as error:  # the evidence keeps it; the run fails the audit
            self.failure = f"{type(error).__name__}: {error}"

    def stop(self):
        self.stopped.set()
        if self.is_alive():
            self.join(5)


def sync_conninfo(writer):
    return f"host=127.0.0.1 port={writer.port} application_name={SYNC_NAME}"


def topology(fixture):
    writer = fixture.init_writer("writer")
    # The diagnostic logins and grants come after the fixture's own VACUUM: settle the
    # catalogues again, so that reading them inside an armed transaction writes no WAL.
    with writer.connection() as conn:
        query(conn, "VACUUM (FREEZE, DISABLE_PAGE_SKIPPING)")
    configure(writer.data, **LOG_SETTINGS)
    fixture.programs.run("cluster.log", "pg_ctl", "-D", writer.data, "reload")
    fixture.wait(writer, lambda c: value(c, "SHOW log_statement") == "all", "statement logging")
    base = fixture.backup(writer, "base")
    sync = fixture.standby(base, "sync", upstream=writer, start=False)
    configure(sync.data, primary_conninfo=sync_conninfo(writer), **STANDBY_SETTINGS)
    fixture.start(sync)
    reader = fixture.standby(base, "reader", upstream=writer, start=False)
    configure(reader.data, **STANDBY_SETTINGS)
    fixture.start(reader)
    fixture.ready(sync)
    fixture.ready(reader)
    configure(writer.data, synchronous_standby_names=SYNC_NAME)
    fixture.programs.run("cluster.log", "pg_ctl", "-D", writer.data, "reload")
    fixture.wait(writer, lambda c: value(c, CAUGHT_UP_SQL, SYNC_NAME), "a synchronous standby")
    relay = Relay(fixture.allocate_port(), writer.port)
    authority = fixture.authority(writer, [reader])
    # The client's routes to the writer, the cancel's included, pass through the relay.
    fixture.declare(authority, writer, [reader], other={writer.name: dict(fixture.endpoint(writer), port=relay.port)})
    fixture.evidence.save("nodes", dict(role="client relay", port=relay.port, target=writer.port))
    # One capture without a deadline proves the route through the relay before the cases.
    token = fixture.capture("o1d-warmup")
    fixture.evidence.save("nodes", dict(role="warm-up capture", request="o1d-warmup", token=token))
    return writer, sync, reader, relay


class Lab:
    def __init__(self, fixture, writer, sync, reader, relay):
        self.fixture = fixture
        self.evidence = fixture.evidence
        self.writer, self.sync, self.reader, self.relay = writer, sync, reader, relay
        self.client = CaseClient(fixture.client.authority_file, user=PROBE_USER, passfile=fixture.passfile)
        self.records = (self.evidence.path / "records.jsonl").open("a", encoding="ascii")
        self.diagnostics = timeout_diagnostics.TimeoutDiagnostics(
            fixture.client.authority_file, user=DIAG_USER, passfile=fixture.diag_passfile,
            sink=timeout_record.JsonLinesSink(self.records), walsender_names={reader.name: STREAM})
        self.t0 = time.monotonic()

    def __enter__(self):
        self.stack = ExitStack()
        self.watch = self.stack.enter_context(self.writer.connection())
        self.sampling = self.stack.enter_context(self.writer.connection())
        self.locking = self.stack.enter_context(self.writer.connection())
        self.control = self.stack.enter_context(self.reader.connection())
        self.sync_control = self.stack.enter_context(self.sync.connection())
        return self

    def __exit__(self, *exc):
        self.diagnostics.close()
        self.records.close()
        self.stack.close()

    def now(self):
        return round(time.monotonic() - self.t0, 6)

    def settings(self):
        return {node: [list(row) for row in query(conn, SETTINGS_SQL, OBSERVED_SETTINGS)]
                for node, conn in (("writer", self.watch), ("sync", self.sync_control), ("reader", self.control))}

    def log_sizes(self):
        return {node: (self.evidence.path / f"{node}.log").stat().st_size for node in ("writer", "sync", "reader")}

    def await_state(self, predicate, description, limit=SETTLE_S):
        stop = time.monotonic() + limit
        while not predicate():
            require(time.monotonic() < stop, f"BLOCKED: the lab did not reach {description}")
            time.sleep(0.02)

    def quiet(self, limit=QUIET_S):
        """The client backends left on the writer and the standby, after waiting for them to end."""
        stop = time.monotonic() + limit
        while True:
            left = sum(value(conn, CLIENT_BACKENDS_SQL, [PROBE_USER, DIAG_USER]) for conn in (self.watch, self.control))
            if left == 0 or time.monotonic() >= stop:
                return left
            time.sleep(0.05)

    # --- the conditions, on the lab's own connections -----------------------------------------

    def set_relay(self, run, mode):
        self.relay.set_mode(mode)
        run["relay"].append(dict(t=self.now(), mode=mode))

    def stop_sync(self):
        configure(self.sync.data, primary_conninfo="")
        self.fixture.programs.run("cluster.log", "pg_ctl", "-D", self.sync.data, "reload")
        self.await_state(lambda: value(self.watch, SENDERS_SQL, SYNC_NAME) == 0 and
                         value(self.sync_control, RECEIVERS_SQL) == 0, "no synchronous walsender and no WAL receiver")
        return dict(sync_walsenders=value(self.watch, SENDERS_SQL, SYNC_NAME),
                    sync_receivers=value(self.sync_control, RECEIVERS_SQL))

    def start_sync(self):
        configure(self.sync.data, primary_conninfo=sync_conninfo(self.writer))
        self.fixture.programs.run("cluster.log", "pg_ctl", "-D", self.sync.data, "reload")
        self.await_state(lambda: value(self.watch, CAUGHT_UP_SQL, SYNC_NAME), "a synchronous standby that caught up")

    def pause_state(self):
        return value(self.control, "SELECT pg_catalog.pg_get_wal_replay_pause_state()")

    def pause(self):
        query(self.control, "SELECT pg_catalog.pg_wal_replay_pause()")
        self.await_state(lambda: self.pause_state() == "paused", "paused replay")

    def resume(self):
        query(self.control, "SELECT pg_catalog.pg_wal_replay_resume()")
        self.await_state(lambda: self.pause_state() == "not paused", "resumed replay")

    def flush_lsn(self):
        return value(self.watch, "SELECT pg_catalog.pg_current_wal_flush_lsn()::text")

    def settle(self):
        """Relay passing, the synchronous standby caught up, replay running and caught up, no client left."""
        self.relay.set_mode("pass")
        if value(self.watch, SENDERS_SQL, SYNC_NAME) == 0:
            self.start_sync()
        self.await_state(lambda: value(self.watch, CAUGHT_UP_SQL, SYNC_NAME), "a synchronous standby that caught up")
        if self.pause_state() != "not paused":
            self.resume()
        target = parse_lsn(self.flush_lsn())
        self.await_state(lambda: parse_lsn(value(self.control, "SELECT pg_catalog.pg_last_wal_replay_lsn()::text"))
                         >= target, "the writer's flushed WAL on the standby")
        require(self.quiet() == 0, "BLOCKED: client backends left before a case")

    # --- the request ------------------------------------------------------------------------------

    def capture(self, run, deadline, *, hooks=None, on_wait=None):
        entry = dict(started=self.now(), pid=None, trace=[])
        run["capture"] = entry
        sampler = None
        try:
            with self.client.open(writer=True, deadline=deadline) as session:
                entry["pid"] = session._identity[2]
                sampler = WaitSampler(lambda: (query(self.sampling, WAIT_EVENT_SQL, entry["pid"]) or [None])[0],
                                      pid=entry["pid"], waits=run["server"]["waits"], now=self.now,
                                      on_wait=on_wait)
                sampler.start()
                session.hooks = dict(hooks or {})
                try:
                    result = session.capture(run["request"], f"op-{run['request']}")
                finally:
                    entry["finished"] = self.now()
                    entry["trace"] = list(session.trace)
            entry.update(outcome=result.outcome, expired=result.expired, token=result.token)
        except Refusal as error:
            entry.update(outcome=error.outcome, expired=deadline.expired(), token=None)
            entry.setdefault("finished", self.now())
        finally:
            if sampler is not None:
                sampler.stop()
                if sampler.failure:
                    run["error"] = f"sampler: {sampler.failure}"
        entry["xid"] = next((p.get("xid") for p in entry["trace"] if p.get("phase") == "before_commit"), None)
        return entry

    def read(self, run, deadline, *, wait_ms, diagnostics=None):
        entry = dict(started=self.now(), deadline_at=round(deadline.at - self.t0, 6), pid=None, receipt=None,
                     trace=[], outcome=None)
        token = run["capture"].get("token")
        require(token is not None, "BLOCKED: no token to read with")
        self.client.diagnostics = diagnostics
        try:
            with self.client.open(self.reader.name, deadline=deadline) as session:
                entry["pid"] = session._identity[2]
                try:
                    result = session.protected_read(run["request"], token, wait_ms=wait_ms)
                    entry["finished"] = self.now()
                    entry.update(outcome=result.outcome,
                                 receipt=list(result.receipt) if result.receipt else None)
                finally:
                    entry["trace"] = list(session.trace)
        except Refusal as error:
            entry.update(outcome=error.outcome, finished=self.now())
        finally:
            self.client.diagnostics = None
        entry["closed"] = self.now()
        return entry

    # --- the cases ------------------------------------------------------------------------------

    def case_a(self, run, start):
        run["condition"] = self.stop_sync()
        deadline = start()
        self.capture(run, deadline)
        run["read"] = self.read(run, deadline, wait_ms=PLAN[run["case"]]["wait_ms"])
        self.start_sync()
        run["control"] = self.read(run, Deadline(CONTROL_BUDGET_S), wait_ms=PLAN[run["case"]]["wait_ms"])

    def case_b(self, run, start):
        with self.locking.cursor() as cursor:
            cursor.execute("BEGIN")
            cursor.execute(LOCK_SQL)
        run["condition"] = dict(lock="SHARE", table="txanchor.capture_receipts")
        try:
            self.capture(run, start())
        finally:
            with self.locking.cursor() as cursor:
                cursor.execute("ROLLBACK")

    def case_c(self, run, start):
        run["condition"] = self.stop_sync()
        self.capture(run, start(), on_wait=(("IPC", "SyncRep"), lambda: self.set_relay(run, "cut")))
        self.set_relay(run, "pass")
        self.start_sync()

    def case_d(self, run, start):
        run["condition"] = dict(relay="hold from COMMIT")
        self.capture(run, start(), hooks={"before_commit": lambda: self.set_relay(run, "hold")})
        self.set_relay(run, "pass")

    def case_wait(self, run, start):
        self.pause()
        run["condition"] = dict(pause_state=self.pause_state())
        deadline = start()
        capture = self.capture(run, deadline)
        if capture.get("token") is not None:
            end = parse_exact_token(capture["token"]).end
            self.await_state(lambda: parse_lsn(value(self.control, "SELECT pg_catalog.pg_last_wal_receive_lsn()::text"))
                             >= end, "the standby receiving the commit", 10)
        self.client.read_reserve_s = PLAN[run["case"]]["reserve_s"]
        try:
            run["read"] = self.read(run, deadline, wait_ms=PLAN[run["case"]]["wait_ms"],
                                    diagnostics=self.diagnostics)
        finally:
            self.client.read_reserve_s = 1.0
        require(self.diagnostics.drain(30), "BLOCKED: the diagnostics did not finish")
        self.resume()

    def case_blocked_read(self, run, start):
        deadline = start()
        capture = self.capture(run, deadline)
        require(capture.get("token") is not None, "BLOCKED: no token to read with")
        with self.locking.cursor() as cursor:
            cursor.execute("BEGIN")
            cursor.execute(EXCLUSIVE_SQL)
        try:
            # The WAL writer leaves a lone lock record in a partial page; a commit flushes it.
            value(self.watch, "SELECT pg_catalog.pg_current_xact_id()::text")
            self.await_state(lambda: value(self.control, STANDBY_LOCK_SQL), "the standby replaying the lock", 10)
            run["condition"] = dict(standby_lock=value(self.control, STANDBY_LOCK_SQL))
            run["read"] = self.read(run, deadline, wait_ms=PLAN[run["case"]]["wait_ms"],
                                    diagnostics=self.diagnostics)
            require(self.diagnostics.drain(30), "BLOCKED: the diagnostics did not finish")
        finally:
            with self.locking.cursor() as cursor:
                cursor.execute("ROLLBACK")

    def run(self, case, rep):
        plan = PLAN[case]
        request = f"o1d-{case[0]}-{rep}"
        self.settle()
        run = dict(case=case, rep=rep, request=request, budget_s=plan["budget_s"], reserve_s=plan["reserve_s"],
                   wait_ms=plan["wait_ms"], condition={}, read=None, control=None, relay=[],
                   capture=dict(outcome=None, trace=[]), server=dict(waits=[], commit=None, receipts=None,
                                                                    backends_after=None))
        logs = self.log_sizes()
        start_lsn = self.flush_lsn()

        def start():
            # The request starts now: the case's clock and its one deadline.
            self.t0 = self.client.t0 = time.monotonic()
            deadline = Deadline(plan["budget_s"])
            run.update(deadline_at=round(deadline.at - self.t0, 6),
                       started_at=stamp(datetime.now(timezone.utc)))
            return deadline

        try:
            PROCEDURES[case](self, run, start)
        except BaseException as error:  # a failed run is evidence too; the audit fails it
            run["error"] = f"{type(error).__name__}: {error}"
        finally:
            self.relay.set_mode("pass")
            try:
                if value(self.watch, SENDERS_SQL, SYNC_NAME) == 0:
                    self.start_sync()
                if self.pause_state() != "not paused":
                    self.resume()
            finally:
                run.setdefault("deadline_at", None)
                run["server"]["backends_after"] = self.quiet()
                xid = run["capture"].get("xid")
                rows = query(self.watch, COMMIT_SQL, start_lsn, str(xid & 0xFFFFFFFF)) if xid is not None else []
                run["server"]["commit"] = dict(start_lsn=rows[0][0], end_lsn=rows[0][1]) if rows else None
                run["server"]["receipts"] = value(self.watch, RECEIPTS_SQL, request)
                after = self.log_sizes()
                run["logs"] = {node: [logs[node], after[node]] for node in logs}
        return run


PROCEDURES = {
    "a-commit-cancelled": Lab.case_a,
    "b-write-blocked": Lab.case_b,
    "c-connection-lost": Lab.case_c,
    "d-network-held": Lab.case_d,
    "e-wait-timeout": Lab.case_wait,
    "f-closely-spaced": Lab.case_wait,
    "g-read-blocked": Lab.case_blocked_read,
}


def deadline_cases(fixture, *, repeat, cases=None):
    """Run the chosen cases repeat times and keep the evidence for audit_deadline.py."""
    cases = list(cases or PLAN)
    require(set(cases) <= set(PLAN), f"unknown cases {sorted(set(cases) - set(PLAN))}")
    writer, sync, reader, relay = topology(fixture)
    (fixture.evidence.path / "plan.json").write_text(json.dumps(dict(
        cases=cases, repeat=repeat, plan={case: PLAN[case] for case in cases}, hard_grace_s=CLIENT_GRACE_S,
        sync_name=SYNC_NAME, control_budget_s=CONTROL_BUDGET_S, sample_s=SAMPLE_S,
        libpq=psycopg2.extensions.libpq_version(), psycopg2=psycopg2.__version__), indent=2, sort_keys=True) + "\n")
    try:
        with Lab(fixture, writer, sync, reader, relay) as lab:
            fixture.evidence.save("settings", lab.settings())
            for rep in range(1, repeat + 1):
                for case in cases:
                    fixture.evidence.save("deadline-runs", lab.run(case, rep))
            lab.settle()
            fixture.evidence.save("settings", lab.settings())
    finally:
        relay.close()
    return [fixture.diag_password, fixture.basic_password, fixture.password]
