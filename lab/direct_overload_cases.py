"""TXA-27, scenario O2: protected reads under open-loop arrivals while replay on the
standby is paused or slowed.

The laboratory plays an application in front of the reference client.  One run sends every
request through one caller of the client, the receipt workload or the application profile
(callers.py).  Each arrival of a seeded Poisson schedule captures one write on the writer with a connection
of its own, closes it as soon as it has the token, and then asks for a protected read of
that write on the standby.  The read passes an admission gate first (lab/admission_gate.py):
at most `limit` reads hold a standby connection at a time, at most `queue_limit` wait in
first-in, first-out order, and the rest are rejected.  The read's budget starts when it
reaches the gate; time in the queue comes off the WAIT limit, and a reserve stays for the
steps around WAIT.  Each admitted read opens its own direct connection and keeps it until
the result is released: there is no pool (D3).

Arrivals do not wait for earlier requests to finish: a dispatcher starts each request at
its scheduled time.  A monitor samples both servers every MONITOR_S seconds with its own
privileged connections, and a bystander without privileges opens a fresh connection to
the standby every BYSTANDER_S seconds, as another application would.

Three arms are controls that must fail particular checks of the audit.  "unbounded" is
the comparison arm: it receives the arrivals of "paused" under the same stall and budget,
without the limits on active waits and the queue.  "no-gate" also reads without the gate,
with a longer budget, until the standby runs out of connections.  "writer-held" keeps the
writer connection until its read ends.

The client has limits of its own.  In these arms they are set so high (MAX_INFLIGHT) that no
request can reach them, and only the application's gate counts.

TXA-57 (O2-D) repeats "paused", "slow-over" and "unbounded" with the arrivals, stall and
budget of TXA-27 (plan_deadline()), but the limits are the reference client's own
(DirectClient read_limit and read_queue) and one Deadline per request starts when the
request starts, so the budget covers capture, the client's queue and the read.  The read
asks for the longest WAIT and the client takes the time left off it.  The client's gate
logs under each request's name through NamedGate, so the audit replays it as before.
"""

import hashlib
import json
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict
from datetime import datetime

import psycopg2
import psycopg2.extensions

from admission_gate import AdmissionGate
from audit_overload import audit
from callers import CALLERS
from capture_boundaries import configure
from capture_oracle import lsn_text, query, require, value
from contract_sql import MAX_WAIT_MS
from direct_authority import Refusal
from direct_fixture import TracedClient, TracedSession, decided, not_opened
from lineage import Observation, parse_lsn
from request_bounds import Deadline

BYSTANDER = "txa27_bystander"
MONITOR_S = 0.1
BYSTANDER_S = 0.5
MAX_INFLIGHT = 512
# Limits of the reference client that MAX_INFLIGHT requests cannot reach.
UNREACHED = dict(read_limit=MAX_INFLIGHT, read_queue=0, connection_limit=2 * MAX_INFLIGHT)
SETTLE_LIMIT_S = 60
STANDBY_SETTINGS = dict(max_standby_streaming_delay="120s", max_standby_archive_delay="30s",
                        wal_receiver_status_interval="1s", recovery_min_apply_delay="0")
OBSERVED_SETTINGS = ["max_connections", "superuser_reserved_connections", "reserved_connections",
                     "max_standby_streaming_delay", "max_standby_archive_delay", "recovery_min_apply_delay",
                     "hot_standby_feedback", "wal_receiver_status_interval", "synchronous_commit",
                     "synchronous_standby_names", "log_line_prefix", "log_timezone"]
SETTINGS_SQL = "SELECT name, setting, unit FROM pg_catalog.pg_settings WHERE name = ANY(%s) ORDER BY name"

READER_SAMPLE_SQL = """
    SELECT pg_catalog.clock_timestamp(), pg_catalog.pg_last_wal_replay_lsn()::text,
           pg_catalog.pg_last_wal_receive_lsn()::text, pg_catalog.pg_get_wal_replay_pause_state(),
           coalesce(pg_catalog.array_agg(a.pid ORDER BY a.pid) FILTER (WHERE a.usename = %s), '{}'),
           coalesce(pg_catalog.array_agg(a.pid ORDER BY a.pid)
                    FILTER (WHERE a.usename = %s AND a.wait_event = 'WaitForWalReplay'), '{}'),
           count(*) FILTER (WHERE a.backend_type = 'client backend')
    FROM pg_catalog.pg_stat_activity a
"""
WRITER_SAMPLE_SQL = """
    SELECT pg_catalog.clock_timestamp(), pg_catalog.pg_current_wal_flush_lsn()::text,
           coalesce(pg_catalog.array_agg(a.pid ORDER BY a.pid) FILTER (WHERE a.usename = %s), '{}'),
           count(*) FILTER (WHERE a.backend_type = 'client backend')
    FROM pg_catalog.pg_stat_activity a
"""
CLIENT_BACKENDS_SQL = "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE usename = ANY(%s)"
COMMITS_SQL = """
    SELECT xid::text, start_lsn::text, end_lsn::text
    FROM public.pg_get_wal_records_info(%s, pg_catalog.pg_current_wal_flush_lsn())
    WHERE resource_manager = 'Transaction' AND record_type = 'COMMIT'
"""


def plan():
    """The arms of one repetition.  Rates are arrivals per second, times are seconds."""
    paused = dict(stall="pause", rate=10.0, duration_s=60.0, stall_from_s=10.0, stall_to_s=40.0,
                  delay_ms=0, limit=8, queue_limit=16, budget_s=5.0, reserve_s=1.0, hold_writer=False)
    slowed = dict(paused, stall="delay", duration_s=40.0, stall_from_s=0.0, stall_to_s=40.0, delay_ms=2000)
    bounded = dict(paused, name="paused", seed=27001, role="bounded")
    return [
        bounded,
        # The standby applies each COMMIT about D after it whatever the gate does, so time in the
        # queue overlaps the delay and a request stays about D in the gate.  The gate holds
        # rate * D requests and turns requests away above (limit + queue_limit) / D per second.
        # slow-under keeps rate * D at half the limit, slow-over at twice limit + queue_limit.
        dict(slowed, name="slow-under", seed=27002, role="bounded", rate=2.0),
        dict(slowed, name="slow-over", seed=27003, role="bounded", rate=24.0),
        # The control without a gate keeps the 30 s WAIT limit of the TXA-8 waiting-read pair,
        # so that the waiting reads can reach the standby's connection limit.
        dict(paused, name="no-gate", seed=27004, role="control", limit=None, queue_limit=0, budget_s=30.0),
        dict(paused, name="writer-held", seed=27005, role="control", hold_writer=True),
        # The comparison of O2: the paused arm's arrivals (same seed), stall and budget, without
        # the limits on active waits and the queue.
        dict(bounded, name="unbounded", role="control", limit=None, queue_limit=0),
    ]


def plan_deadline():
    """The arms of TXA-57, O2-D: the arrivals, stall, budget and limits of TXA-27's arms,
    with the limits in the reference client and the budget from the start of the request."""
    arms = {arm["name"]: arm for arm in plan()}
    paused = dict(arms["paused"], name="deadline-paused", admission="client")
    return [
        paused,
        dict(arms["slow-over"], name="deadline-slow-over", admission="client"),
        # The comparison: the same arrivals, stall and deadline, without the client's limits.
        dict(paused, name="deadline-unbounded", role="control", limit=None, queue_limit=0),
    ]


def poisson_schedule(rate, duration, seed):
    """Arrival offsets of a Poisson process with the given rate inside [0, duration)."""
    rng = random.Random(seed)
    offsets, offset = [], 0.0
    while True:
        offset += rng.expovariate(rate)
        if offset >= duration:
            return offsets
        offsets.append(round(offset, 6))


def schedule_sha(schedule):
    return hashlib.sha256(json.dumps(schedule).encode("ascii")).hexdigest()


def request_id(repetition, arm, index):
    return f"o2-r{repetition}-{arm}-{index}"


def _compact(details):
    out = {}
    for key, item in details.items():
        if isinstance(item, Observation):
            out[key] = dict(completed=lsn_text(item.completed.end), completed_tli=item.completed.tli,
                            started=lsn_text(item.started.end), started_tli=item.started.tli,
                            backend=item.backend, incarnation=asdict(item.incarnation), recovery=item.recovery,
                            endpoint=item.endpoint)
        elif isinstance(item, datetime):
            out[key] = item.isoformat()
        elif key == "receipts" and isinstance(item, dict):
            out[key] = {name: list(row) for name, row in item.items()}
        elif key == "rows":
            out[key] = [list(row) for row in item]
        elif item is None or isinstance(item, (str, int, float, bool)):
            out[key] = item
        else:
            out[key] = repr(item)[:200]
    return out


class TimedSession(TracedSession):
    """The traced session with the monotonic time of every phase, relative to the arm's start."""

    def __init__(self, client, *args):
        self._t0 = client.t0
        super().__init__(client, *args)

    def _phase(self, name, **details):
        self.trace.append(dict(phase=name, t=round(time.monotonic() - self._t0, 6), **_compact(details)))


class TimedClient(TracedClient):
    session_class = TimedSession

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.t0 = time.monotonic()


class Runner:
    """One request of the application: capture, release the writer, pass the gate, read."""

    def __init__(self, caller, gate, *, reader, budget_s, reserve_s, hold_writer, t0, clock=time.monotonic):
        self.caller = caller
        self.client = caller.client
        self.gate = gate
        self.reader = reader
        self.budget_s = budget_s
        self.reserve_s = reserve_s
        self.hold_writer = hold_writer
        self.t0 = t0
        self._clock = clock

    def _now(self):
        return round(self._clock() - self.t0, 6)

    def run(self, index, request, scheduled):
        record = dict(index=index, request=request, scheduled=scheduled, started=self._now(), outcome=None)
        try:
            self._run(record)
        except BaseException as error:  # a harness failure stays in the evidence and fails the audit
            record["error"] = f"{type(error).__name__}: {error}"
            if record["outcome"] is None:
                record["outcome"] = "HARNESS_ERROR"
        return record

    def _capture(self, record, writer):
        """The write of the request.  Its result carries the dependency of the read, or there is no read."""
        record["writer_pid"] = writer._identity[2]
        captured = self.caller.capture(writer, record["request"])
        record["captured"] = self._now()
        record.update(capture=captured.outcome, write=decided(captured), token=self.caller.token(captured),
                      write_trace=list(writer.trace))
        record["xid"] = next((phase.get("xid") for phase in writer.trace
                              if phase.get("phase") == "before_commit"), None)
        if captured.outcome != "EXACT":
            record["outcome"] = "NO_TOKEN"
        return captured

    def _answer(self, record, session, captured, wait_ms):
        """The read in its open session, and what came back."""
        record["opened"] = self._now()
        record["reader_pid"] = session._identity[2]
        result = self.caller.read(session, record["request"], captured, wait_ms=wait_ms)
        record["released"] = record["finished"] = self._now()
        record.update(decided(result), outcome=result.outcome, value=self.caller.returned(result),
                      read_trace=list(session.trace))

    def _run(self, record):
        captured = None
        record["writer_opened"] = self._now()
        try:
            with self.client.open(writer=True) as writer:
                captured = self._capture(record, writer)
                if self.hold_writer and record["outcome"] is None:
                    self._read(record, captured)
        except Refusal as error:
            record["capture"] = error.outcome
            record["outcome"] = "NO_TOKEN"
        finally:
            record["writer_closed"] = self._now()
        if record["outcome"] is None:
            self._read(record, captured)

    def _read(self, record, captured):
        request = record["request"]
        submitted = self._clock()
        # No cycle has decided this read yet; the driver's own gate may refuse it.
        record.update(submitted=round(submitted - self.t0, 6), core=None)
        latest = submitted + self.budget_s - self.reserve_s
        admission = self.gate.enter(latest - 0.001, request)
        decided = self._clock()
        record["gate"] = admission.status
        record["queued_s"] = round(admission.queued_s, 6)
        record["decided"] = round(decided - self.t0, 6)
        if admission.status != "admitted":
            record["outcome"] = "REJECTED" if admission.status == "rejected" else "QUEUE_TIMEOUT"
            record["finished"] = record["decided"]
            return
        try:
            wait_ms = int((latest - decided) * 1000)
            if wait_ms < 1:
                record["outcome"] = "BUDGET_EXHAUSTED"
                record["finished"] = self._now()
                return
            record["wait_ms"] = wait_ms
            try:
                with self.client.open(self.reader) as session:
                    self._answer(record, session, captured, wait_ms)
                record["closed"] = self._now()
            except Refusal as error:
                record.update(not_opened(error), finished=self._now())
                cause = error.__cause__
                record["cause"] = " ".join(str(cause).split())[:400] if cause is not None else None
        finally:
            self.gate.leave(request)
            record["left"] = self._now()


class NamedGate:
    """The reference client's admission gate, logged under each request's name instead of
    the client's ticket, with the admission of each request (TXA-57, O2-D).  A request
    names itself in `current` before it opens its reader session."""

    def __init__(self, gate):
        self.gate = gate
        self.current = threading.local()
        self.admissions = {}
        self._names = {}
        self._lock = threading.Lock()

    @property
    def events(self):
        return self.gate.events

    def state(self):
        return self.gate.state()

    def enter(self, latest, ticket):
        name = self.current.request
        with self._lock:
            self._names[ticket] = name
        admission = self.gate.enter(latest, name)
        with self._lock:
            self.admissions[name] = admission
        return admission

    def leave(self, ticket):
        with self._lock:
            name = self._names.pop(ticket)
        self.gate.leave(name)


class DeadlineRunner(Runner):
    """One request under one deadline (TXA-57, O2-D): the deadline starts with the request
    and covers capture, the client's queue and the read."""

    def _run(self, record):
        request = record["request"]
        captured, deadline = None, Deadline(self.budget_s, clock=self._clock)
        record["deadline_at"] = round(deadline.at - self.t0, 6)
        record["writer_opened"] = self._now()
        try:
            with self.client.open(writer=True, deadline=deadline) as writer:
                captured = self._capture(record, writer)
                record["capture_expired"] = captured.expired
        except Refusal as error:
            record["capture"] = error.outcome
            record["outcome"] = "NO_TOKEN"
        finally:
            record["writer_closed"] = self._now()
        if record["outcome"] is None:
            self._read_by_deadline(record, captured, deadline)

    def _read_by_deadline(self, record, captured, deadline):
        request = record["request"]
        record["submitted"] = self._now()
        record["wait_ms"] = MAX_WAIT_MS
        if self.gate is not None:
            self.gate.current.request = request
        try:
            with self.client.open(self.reader, deadline=deadline) as session:
                self._answer(record, session, captured, MAX_WAIT_MS)
            record["closed"] = self._now()
        except Refusal as error:
            record.update(not_opened(error), finished=self._now())
            cause = error.__cause__
            record["cause"] = " ".join(str(cause).split())[:400] if cause is not None else None
        finally:
            record["left"] = self._now()
            admission = self.gate.admissions.pop(request, None) if self.gate is not None else None
            if admission is not None:
                record["gate"] = admission.status
                record["queued_s"] = round(admission.queued_s, 6)
                record["decided"] = round(record["submitted"] + admission.queued_s, 6)


class Sampler(threading.Thread):
    """Samples both servers, and the bystander's view of the standby, until stopped."""

    def __init__(self, lab, t0):
        super().__init__(daemon=True)
        self.lab = lab
        self.t0 = t0
        self.stop = threading.Event()
        self.samples = []
        self.bystander = []
        self.failure = None

    def run(self):
        try:
            last_bystander = -BYSTANDER_S
            while not self.stop.is_set():
                started = time.monotonic()
                self.sample()
                if started - self.t0 - last_bystander >= BYSTANDER_S:
                    last_bystander = started - self.t0
                    self.probe()
                self.stop.wait(max(0.0, MONITOR_S - (time.monotonic() - started)))
            # One last sample after the arm has settled, so that every read has one after it.
            self.sample()
        except BaseException as error:
            self.failure = f"{type(error).__name__}: {error}"

    def sample(self):
        stamp, replay, receive, pause, pids, waiting, clients = query(
            self.lab.monitor_reader, READER_SAMPLE_SQL, self.lab.caller.reader_user, self.lab.caller.reader_user)[0]
        self.samples.append(dict(node="reader", t=round(time.monotonic() - self.t0, 6), server=stamp.isoformat(),
                                 replay=replay, receive=receive, pause=pause, pids=list(pids),
                                 waiting=list(waiting), clients=clients))
        stamp, flush, pids, clients = query(self.lab.monitor_writer, WRITER_SAMPLE_SQL, self.lab.caller.user)[0]
        self.samples.append(dict(node="writer", t=round(time.monotonic() - self.t0, 6), server=stamp.isoformat(),
                                 flush=flush, pids=list(pids), clients=clients))

    def probe(self):
        started = time.monotonic()
        entry = dict(t=round(started - self.t0, 6))
        try:
            connection = psycopg2.connect(host="127.0.0.1", port=self.lab.reader.port, dbname=self.lab.reader.db,
                                          user=BYSTANDER, connect_timeout=2, application_name="txa27-bystander")
            try:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT 1")
                    entry["ok"] = cursor.fetchone() == (1,)
            finally:
                connection.close()
        except psycopg2.Error as error:
            entry.update(ok=False, error=" ".join(str(error).split())[:300])
        entry["seconds"] = round(time.monotonic() - started, 6)
        self.bystander.append(entry)


def topology(fixture):
    writer = fixture.init_writer("writer")
    with writer.connection() as conn:
        query(conn, f"CREATE ROLE {BYSTANDER} LOGIN")
    base = fixture.backup(writer, "base")
    reader = fixture.standby(base, "reader", upstream=writer, start=False)
    configure(reader.data, **STANDBY_SETTINGS)
    fixture.start(reader)
    fixture.ready(reader)
    authority = fixture.authority(writer, [reader])
    fixture.declare(authority, writer, [reader])
    return writer, reader


class O2:
    def __init__(self, fixture, writer, reader, caller="receipt"):
        self.fixture = fixture
        self.evidence = fixture.evidence
        self.writer = writer
        self.reader = reader
        self.caller = CALLERS[caller](fixture, TimedClient)

    def __enter__(self):
        self.stack = ExitStack()
        self.monitor_writer = self.stack.enter_context(self.writer.connection())
        self.monitor_reader = self.stack.enter_context(self.reader.connection())
        self.control = self.stack.enter_context(self.reader.connection())
        self.watch = self.stack.enter_context(self.writer.connection())
        return self

    def __exit__(self, *exc):
        self.stack.close()

    def settings(self):
        return {node: [list(row) for row in query(conn, SETTINGS_SQL, OBSERVED_SETTINGS)]
                for node, conn in (("writer", self.watch), ("reader", self.control))}

    def pause_state(self):
        return value(self.control, "SELECT pg_catalog.pg_get_wal_replay_pause_state()")

    def await_state(self, predicate, description, limit=SETTLE_LIMIT_S):
        stop = time.monotonic() + limit
        while not predicate():
            require(time.monotonic() < stop, f"BLOCKED: the standby did not reach {description}")
            time.sleep(0.05)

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

    def settle(self):
        """Replay running without delay, caught up with the writer, and no client connection left."""
        if self.pause_state() != "not paused":
            self.resume()
        target = parse_lsn(value(self.watch, "SELECT pg_catalog.pg_current_wal_flush_lsn()::text"))
        self.await_state(lambda: parse_lsn(value(self.control, "SELECT pg_catalog.pg_last_wal_replay_lsn()::text"))
                         >= target, "the writer's flushed WAL")
        logins = [self.caller.user, self.caller.reader_user]
        for conn in (self.watch, self.control):
            self.await_state(lambda: value(conn, CLIENT_BACKENDS_SQL, logins) == 0, "no client connections")

    def control_stall(self, arm, t0, marks, failures):
        """Pause replay at stall_from_s and resume it at stall_to_s, relative to t0."""
        try:
            for at, action in ((arm["stall_from_s"], self.pause), (arm["stall_to_s"], self.resume)):
                time.sleep(max(0.0, t0 + at - time.monotonic()))
                requested = time.monotonic()
                action()
                marks.append(dict(event=action.__name__, requested=round(requested - t0, 6),
                                  confirmed=round(time.monotonic() - t0, 6)))
        except BaseException as error:
            failures.append(f"{type(error).__name__}: {error}")

    def log_sizes(self):
        return {name: (self.evidence.path / f"{name}.log").stat().st_size for name in ("writer", "reader")}

    def run_arm(self, arm, repetition):
        tag = f"r{repetition}-{arm['name']}"
        schedule = poisson_schedule(arm["rate"], arm["duration_s"], arm["seed"] + 1000 * repetition)
        self.settle()
        if arm["stall"] == "delay":
            self.set_delay(arm["delay_ms"])
        before = self.settings()
        start_lsn = value(self.watch, "SELECT pg_catalog.pg_current_wal_flush_lsn()::text")
        logs_before = self.log_sizes()
        settings = dict(reader=self.reader.name, budget_s=arm["budget_s"], reserve_s=arm["reserve_s"],
                        hold_writer=arm["hold_writer"])
        if arm.get("admission") == "client":
            # TXA-57: the client's own limits.  The control has limits that no request can reach, and
            # no gate that the driver would log.
            limits = (UNREACHED if arm["limit"] is None else
                      dict(read_limit=arm["limit"], read_queue=arm["queue_limit"], admission_log=True))
            self.caller.renew(read_reserve_s=arm["reserve_s"], **limits)
            gate = None if arm["limit"] is None else NamedGate(self.caller.client.admission)
            if gate is not None:
                self.caller.client.admission = gate
            make_runner = DeadlineRunner
        else:
            self.caller.renew(**UNREACHED)
            gate, make_runner = AdmissionGate(limit=arm["limit"], queue_limit=arm["queue_limit"]), Runner
        t0 = time.monotonic()
        wall0 = time.time()
        self.caller.client.t0 = t0
        runner = make_runner(self.caller, gate, t0=t0, **settings)
        sampler = Sampler(self, t0)
        sampler.start()
        marks, failures = [], []
        controller = None
        if arm["stall"] == "pause":
            controller = threading.Thread(target=self.control_stall, args=(arm, t0, marks, failures), daemon=True)
            controller.start()
        submitted, records = [], []
        try:
            with ThreadPoolExecutor(max_workers=MAX_INFLIGHT) as pool:
                futures = []
                for index, offset in enumerate(schedule, 1):
                    time.sleep(max(0.0, t0 + offset - time.monotonic()))
                    submitted.append(round(time.monotonic() - t0, 6))
                    futures.append(pool.submit(runner.run, index, request_id(repetition, arm["name"], index), offset))
                records = [future.result() for future in futures]
            if controller is not None:
                controller.join(SETTLE_LIMIT_S)
                require(not controller.is_alive(), "the stall controller did not finish")
            ended = round(time.monotonic() - t0, 6)
            if arm["stall"] == "delay":
                self.set_delay(0)
            self.settle()
        finally:
            # Keep what the arm produced even when it fails: a failed run is evidence too.
            sampler.stop.set()
            sampler.join(10)
            # The gate keeps monotonic seconds; the evidence keeps them relative to the arm's start.
            self.evidence.save("o2-gate", dict(tag=tag, events=[dict(event, t=round(event["t"] - t0, 6))
                                                                for event in (gate.events if gate else [])]))
            self.evidence.save("o2-samples", dict(tag=tag, samples=sampler.samples, bystander=sampler.bystander))
            for record in records:
                # What the writer holds for each request, read apart from the client.
                self.evidence.save("o2-requests", dict(
                    record, tag=tag, effects=self.caller.effects(self.watch, record["request"])))
        after = self.settings()
        commits = [list(row) for row in query(self.watch, COMMITS_SQL, start_lsn)]
        self.evidence.save("o2-arms", dict(
            tag=tag, repetition=repetition, arm=arm, reader=self.reader.name, t0_wall=wall0, schedule_sha=schedule_sha(schedule),
            arrivals=len(schedule), dispatched=submitted, marks=marks, failures=failures,
            sampler_failure=sampler.failure, ended=ended, settings_before=before, settings_after=after,
            start_lsn=start_lsn, logs_before=logs_before, logs_after=self.log_sizes(),
            libpq=psycopg2.extensions.libpq_version(), psycopg2=psycopg2.__version__))
        self.evidence.save("o2-commits", dict(tag=tag, commits=commits))
        # Progress only; the audit decides the result.
        self.evidence.save("o2-progress", dict(tag=tag, arrivals=len(schedule), outcomes={
            name: sum(str(r["outcome"]) == name for r in records) for name in sorted({str(r["outcome"]) for r in records})}))


def o2(fixture, *, repeat, arms=None, deadline=False, caller="receipt"):
    """Run the chosen arms of the plan repeat times and return the audit of the evidence.
    With deadline, the plan is TXA-57's O2-D (plan_deadline())."""
    writer, reader = topology(fixture)
    chosen = [arm for arm in (plan_deadline() if deadline else plan()) if arms is None or arm["name"] in arms]
    require(chosen, "no arm chosen")
    settings = dict(repeat=repeat, plan=chosen, caller=caller, monitor_s=MONITOR_S, bystander_s=BYSTANDER_S,
                    max_inflight=MAX_INFLIGHT, standby_settings=STANDBY_SETTINGS,
                    libpq=psycopg2.extensions.libpq_version(), psycopg2=psycopg2.__version__)
    (fixture.evidence.path / "o2-plan.json").write_text(json.dumps(settings, indent=2, sort_keys=True) + "\n")
    with O2(fixture, writer, reader, caller) as lab:
        for repetition in range(1, repeat + 1):
            for arm in chosen:
                lab.run_arm(arm, repetition)
    return audit(fixture.evidence.path)
