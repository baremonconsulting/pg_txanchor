"""The shared-core suite on disposable servers.

Both callers of the protected cycle run every case: a session whose connection is replaced, a backend
that is exchanged below the connection, an endpoint that proves nothing, a library that was loaded in
another way, requests that share a session, and a cascading standby whose upstream is promoted.  Each
case keeps what the client answered, what the servers logged for it and what the data show once no
backend of the case is left."""

import ctypes
import os
import signal
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager, suppress
from dataclasses import asdict
from functools import partial
from threading import Timer
from types import SimpleNamespace

import psycopg2
from psycopg2 import _psycopg

import admission_gate
import application_profile
import contract_sql
import receipt_workload
import shared_core_plan as plan
import token_report
from application_fixture import APP_READER, APP_WRITER, ApplicationFixture
from callers import CALLERS, ReceiptCaller, write
from capture_boundaries import configure
from capture_oracle import query, require, settle_catalogs, value
from direct_fixture import PROBE_USER, READER_USER, TracedClient, not_opened, recorded
from direct_transport import DirectTransport
from issuing_lineage_cases import equal_histories, flushed, identity
from lineage import history_bytes, parse_exact_token
from lineage_lab import advance, observe
from outcomes import Refusal
from record_verification import record_verified
from request_bounds import Deadline
from statement_relay import SOURCE, Relay

RELAY_RULE = f"hostnossl all all {SOURCE}/32 scram-sha-256\n"
WAIT_MS = 10000
# When a process began, from the epoch and in the unit of txanchor.negotiate().
BACKEND_START_SQL = """
    SELECT (extract(epoch FROM backend_start - '2000-01-01 00:00:00+00'::timestamptz) * 1000000)::bigint
    FROM pg_stat_activity WHERE pid = %s
"""
# The sessions of a login besides one.
BESIDE_SQL = """
    SELECT coalesce(array_agg(pid ORDER BY pid), '{}') FROM pg_stat_activity WHERE usename = %s AND pid <> %s
"""
# How long the driver waits for what a correct client and a correct server do at once.
SOON_S = 10
LIBRARY = "pg_txanchor"
OTHER_USER = "txa61_other"


def opening(sql):
    """The text of a statement up to its first parameter, with single spaces."""
    return " ".join(sql.split()).partition("%s")[0]


def leased(session, observer):
    """The process that a session has leased, and when it began, as another connection sees it."""
    pid = session._identity[2]
    return dict(leased=pid, leased_since=value(observer, BACKEND_START_SQL, pid))


ROLE_SQL = {"receipt": receipt_workload.READER_ROLE_SQL, "application": application_profile.READER_ROLE_SQL}
READ_SQL = {"receipt": receipt_workload.RECEIPTS_SQL, "application": application_profile.APPLICATION_SQL}
WRITE_SQL = {"receipt": receipt_workload.WRITE_SQL, "application": application_profile.WRITE_SQL["insert"]}


def write_statements(caller):
    """How each statement of a write begins, as the relay recognises it."""
    return {name: opening(sql) for name, sql in dict(
        begin=contract_sql.BEGIN_SQL, arm=contract_sql.ARM_SQL, write=WRITE_SQL[caller.name],
        transaction_id=contract_sql.TRANSACTION_ID_SQL, commit=contract_sql.COMMIT_SQL,
        take=contract_sql.TAKE_SQL).items()}


def read_statements(caller):
    return {name: opening(sql) for name, sql in dict(
        role=ROLE_SQL[caller.name], observe=contract_sql.OBSERVE_SQL, wait=contract_sql.WAIT_SQL,
        begin=contract_sql.BEGIN_READ["read committed"], read=READ_SQL[caller.name],
        commit=contract_sql.COMMIT_SQL).items()}


class RelayedTransport(DirectTransport):
    """The direct transport without the authentication of the server, which a relay takes away."""

    @staticmethod
    def _authenticated(connection):
        return True


class RelayedClient(TracedClient):
    """The suites' client on connections without TLS that end in the relay."""

    transport_class = RelayedTransport

    def __init__(self, *args, ports, **options):
        super().__init__(*args, **options)
        self._ports = ports

    def _connect(self, endpoint, declaration, *, user=None, **_):
        self.dials.append(endpoint.label)
        return psycopg2.connect(
            host="127.0.0.1", port=self._ports[endpoint.label], dbname=declaration.database, user=user or self.user,
            passfile=str(self.passfile), sslmode="disable", gssencmode="disable", options="-c datestyle=ISO",
            application_name="txa4-direct")


class UnprovedClient(RelayedClient):
    """A client whose connections were made without TLS, with the transport that every client has."""

    transport_class = DirectTransport


TUPLES_OK = 2
CONVERT = {16: "t".__eq__, 20: int, 23: int}


def extended(connection, sql):
    """Send one statement without parameters in the extended query protocol, which psycopg2 never uses,
    and return its first row."""
    libpq = ctypes.CDLL(_psycopg.__file__)
    libpq.PQexecParams.restype = ctypes.c_void_p
    libpq.PQexecParams.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int, *[ctypes.c_void_p] * 4,
                                   ctypes.c_int]
    libpq.PQresultStatus.argtypes = libpq.PQclear.argtypes = libpq.PQnfields.argtypes = [ctypes.c_void_p]
    libpq.PQftype.argtypes = [ctypes.c_void_p, ctypes.c_int]
    libpq.PQgetvalue.restype = ctypes.c_char_p
    libpq.PQgetvalue.argtypes = libpq.PQgetisnull.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_int]
    result = libpq.PQexecParams(connection.pgconn_ptr, sql.encode(), 0, None, None, None, None, 0)
    try:
        status = libpq.PQresultStatus(result)
        require(status == TUPLES_OK, f"the statement in the extended protocol ended with status {status}")
        return tuple(None if libpq.PQgetisnull(result, 0, column) else
                     CONVERT.get(libpq.PQftype(result, column), str)(libpq.PQgetvalue(result, 0, column).decode())
                     for column in range(libpq.PQnfields(result)))
    finally:
        libpq.PQclear(result)


class ExtendedFirstClient(TracedClient):
    """A client whose driver reaches the library first, with a statement in the extended protocol."""

    def _connect(self, endpoint, declaration, **options):
        connection = super()._connect(endpoint, declaration, **options)
        if not options.get("cancel"):
            extended(connection, "SELECT txanchor.validate(NULL::pg_catalog.text)")
        return connection


class ExtendedOpening(DirectTransport):
    """The transport of a driver that sends its first statements in the extended protocol."""

    simple = False

    def send(self, sql, *params):
        if self.simple or sql not in (contract_sql.SESSION_SQL, contract_sql.NEGOTIATE_SQL):
            self.simple = True
            return super().send(sql, *params)
        return extended(self.check(), sql)


class ExtendedOpeningClient(TracedClient):
    transport_class = ExtendedOpening


# The clients whose sessions begin in the extended protocol.
EXTENDED = {"extended-protocol": ExtendedFirstClient, "shared-preload-extended": ExtendedFirstClient,
            "extended-negotiation": ExtendedOpeningClient}


class SharedCoreFixture(ApplicationFixture):
    """Servers that log every statement of the cases, and that accept connections without TLS from the
    relay only."""

    def __init__(self, *args, **options):
        super().__init__(*args, **options)
        self.relay = Relay()

    def start(self, node):
        rules = node.data / "pg_hba.conf"
        if RELAY_RULE not in rules.read_text():
            with rules.open("a") as stream:
                stream.write(RELAY_RULE)
        configure(node.data, log_connections="on")
        super().start(node)

    def init_writer(self, name):
        node = super().init_writer(name)
        # The statements that create the logins carry their passwords, so the log begins after them.
        # The standbys inherit the setting with the base backup.
        self.reload(node, log_statement="all")
        return node

    def close(self):
        try:
            self.relay.close()
        finally:
            super().close()

    @contextmanager
    def observer(self, node):
        """A privileged connection of the driver.  Its own statements are not logged."""
        with node.connection() as connection:
            query(connection, "SET log_statement = none")
            yield connection

    @contextmanager
    def logged(self, row, name):
        """Keep where in every server log the entries are that were written meanwhile."""
        def sizes():
            return {node: (self.evidence.path / f"{node}.log").stat().st_size for node in self.running}

        before = sizes()
        yield
        row[name] = {node: [before.get(node, 0), size] for node, size in sizes().items()}

    @contextmanager
    def recorded(self, kind, **row):
        """Keep one row, with the part of every server log that belongs to it."""
        with self.logged(row, "logs"):
            yield row
        self.evidence.save(kind, row)

    def reload(self, node, **options):
        configure(node.data, **options)
        self.programs.run("cluster.log", "pg_ctl", "-D", node.data, "reload")
        self.wait(node, lambda conn: all(value(conn, f"SHOW {name}") == setting
                                         for name, setting in options.items()), "the reload of the settings")


def compare(differences, row, expected, found):
    """A result that differs from the plan does not keep the other cases from running."""
    if found != expected:
        differences.append(f"{row['case']} of the {row['caller']} client: expected {expected}, got {found}")


def as_planned(differences):
    require(not differences, "\n".join(["results that differ from the plan:", *differences]))


class Sessions:
    """A writer with two standbys, both callers, and what every group of cases needs."""

    def __init__(self, fixture):
        self.fixture, self.relay = fixture, fixture.relay
        self.writer = fixture.init_writer("writer")
        base = fixture.backup(self.writer, "base")
        self.reader, self.second = (fixture.standby(base, name, upstream=self.writer) for name in ("reader", "second"))
        for node in (self.reader, self.second):
            fixture.ready(node)
        self.nodes = {node.name: node for node in (self.writer, self.reader, self.second)}
        self.declare()
        self.callers = [make(fixture) for make in CALLERS.values()]
        self.observers, self.differences = {}, []

    def declare(self, **endpoints):
        """Designate the writer and both standbys; `endpoints` replaces single ones."""
        fixture, readers = self.fixture, [self.reader, self.second]
        fixture.declare(fixture.authority(self.writer, readers), self.writer, readers, other=endpoints.items())

    @contextmanager
    def watched(self):
        """The driver's own connections, open while the cases run."""
        with ExitStack() as stack:
            self.observers = {name: stack.enter_context(self.fixture.observer(node))
                              for name, node in self.nodes.items()}
            yield

    # --- one case ------------------------------------------------------------------------------------

    def ended(self, backends):
        """Wait until no backend of a case is left: what is not committed then never will be."""
        stop = time.monotonic() + 30
        for observer in self.observers.values():
            while value(observer, "SELECT count(*) FROM pg_stat_activity WHERE pid = ANY(%s)", backends):
                require(time.monotonic() < stop, f"backends of the case are still there: {backends}")
                time.sleep(0.002)

    def beside(self, session, user):
        """The other sessions of a login on the reader.  The server ends one a little after its client has closed it."""
        observer, own, stop = self.observers[self.reader.name], session._identity[2], time.monotonic() + SOON_S
        while (others := value(observer, BESIDE_SQL, user, own)) and time.monotonic() < stop:
            time.sleep(0.002)
        return others

    def capture(self, caller, case, during=None, *, request=None, transport="direct", session=None, deadline=None,
                group, keep=None, **options):
        """One write of the plan and what the writer holds for it afterwards.

        `during(session, row, after)` disturbs the cycle; what it leaves in `after` is closed once the
        session has ended.  With `session` the write shares a session with others.  `keep` is kept with
        the result."""
        request = request or f"{case}-{caller.name}"
        with self.fixture.recorded("core-writes", group=group, case=case, caller=caller.name, request=request,
                                   key=caller.key(request), transport=transport, others=[], replaced=False,
                                   **keep or {}) as row:
            def cycle(session):
                row.update(leased(session, self.observers[self.writer.name]))
                if during is not None:
                    during(session, row, after)
                begun = time.monotonic()
                # The statements of the cycle, apart from those of the other client before and after it.
                with self.fixture.logged(row, "cycle"):
                    result = caller.capture(session, request, deadline=deadline, **options)
                row.update(looks(deadline), **recorded(result), token=caller.token(result),
                           seconds=time.monotonic() - begun, lineage=caller.lineage(result), trace=list(session.trace))

            with ExitStack() as after:
                if session is not None:
                    session.trace.clear()
                    cycle(session)
                else:
                    with caller.client.open(writer=True, deadline=deadline) as own:
                        cycle(own)
            self.ended([row["leased"], *row["others"]] if session is None else row["others"])
            self.examine(caller, row)
        planned = {**plan.write_cases(caller.name), **plan.witness_cases(caller.name)}
        compare(self.differences, row, planned[case], (row["outcome"], row["state"], row["reason"]))
        return result_of(row)

    def examine(self, caller, row):
        """The rows of the request, their transactions, and the COMMIT record that a token names."""
        observer = self.observers[self.writer.name]
        row["effects"] = caller.effects(observer, row["request"])
        if row["token"] is not None:
            anchor = parse_exact_token(row["token"])
            row["commit"] = dict(asdict(record_verified(observer, anchor)), xid=anchor.xid, request=anchor.request,
                                 status=value(observer, "SELECT pg_xact_status(%s::xid8)", str(anchor.xid)))

    def read(self, caller, case, dependency, during=None, *, node=None, transport="direct", session=None,
             deadline=None, group, keep=None, **options):
        """One read of the plan, and what the writer holds for the request that issued its dependency."""
        node, (request, captured) = node or self.reader, dependency
        with self.fixture.recorded("core-reads", group=group, case=case, caller=caller.name, request=request,
                                   key=caller.key(request), token=caller.token(captured), transport=transport,
                                   reader=node.name, others=[], replaced=False, **keep or {}) as row:
            def cycle(session):
                row.update(leased(session, self.observers[node.name]))
                if during is not None:
                    during(session, row, after)
                result = caller.read(session, request, captured, deadline=deadline, **options)
                row.update(looks(deadline), **recorded(result), value=caller.returned(result),
                           trace=list(session.trace))

            with ExitStack() as after:
                if session is not None:
                    session.trace.clear()
                    cycle(session)
                else:
                    with caller.client.open(node.name, deadline=deadline) as own:
                        cycle(own)
            row["effects"] = caller.effects(self.observers[self.writer.name], request)
            row["xid"] = parse_exact_token(caller.token(captured)).xid
        compare(self.differences, row, plan.read_cases()[case], (row["outcome"], row["reason"]))

    def dependency(self, caller, request):
        """A dependency that the reader has replayed."""
        captured = write(caller, request)
        self.fixture.await_replay(self.reader, parse_exact_token(caller.token(captured)).end)
        return request, captured

    # --- the other backend -----------------------------------------------------------------------------

    def other(self, session, row, after, *, label=None):
        """Another connection of the same login: a further client, or what a driver reconnects to."""
        client = session._client
        endpoint = session._endpoint if label is None else SimpleNamespace(label=label)
        connection = client._connect(endpoint, session._declaration,
                                     user=client.user if session._writer else client.reader_user)
        after.callback(connection.close)
        connection.autocommit = True
        row["others"].append(connection.get_backend_pid())
        return connection

    def replace(self, session, row, after, way):
        """Put another connection in the place of the one that the session was verified on."""
        other = self.other(session, row, after)
        if way == "same-object":
            os.dup2(other.fileno(), session._connection.fileno())
        else:
            if way == "reconnected":
                node = self.writer if session._writer else self.reader
                require(value(self.observers[node.name], "SELECT pg_terminate_backend(%s, 5000)", row["leased"]),
                        "the backend did not end")
                session._connection.close()
            session._connection = other
        row["replaced"] = True

    def prepare(self, caller, connection, state, request):
        """Leave the backend of another client in one of the states of the plan."""
        if state == "quiet":
            query(connection, "SET client_min_messages = error")
        if state in ("fresh", "quiet"):
            return
        # The library is loaded before the transaction starts, as in every client of the contract.
        query(connection, contract_sql.NEGOTIATE_SQL)
        if state == "idle":
            return
        query(connection, contract_sql.BEGIN_SQL)
        if state == "busy":
            query(connection, "SELECT pg_catalog.pg_current_xact_id()")
        if state == "aborted":
            with suppress(psycopg2.Error):
                query(connection, "SELECT 1/0")
        if state.startswith(("armed", "twin")):
            armed = request if state.startswith("twin") else f"{request}-other"
            answer = value(connection, token_report.ARM_SQL if state == "armed-report" else contract_sql.ARM_SQL, armed)
            require(answer.partition(":")[0] == "ARMED", "the other client did not arm")
            caller.write_as_other(connection, f"{request}-other")
        if state.endswith("result"):
            query(connection, contract_sql.COMMIT_SQL)

    def exchange(self, session, other, statement, *, back=False, lost=None, skip=0):
        """Exchange the backends of two relayed connections before a statement is delivered.  The answer
        to the statement `lost`, the same or a later one, does not arrive."""
        own, foreign = self.relay.link(session._connection), self.relay.link(other)

        def exchange(_):
            self.relay.exchange(own, foreign)
            if lost == statement:
                self.relay.lose_answer(own)

        self.relay.before(own, statement, exchange, skip=skip)
        if back:
            self.relay.before(own, "", lambda _: self.relay.exchange(own, foreign))
        if lost not in (None, statement):
            self.relay.before(own, lost, lambda _: self.relay.lose_answer(own))


def result_of(row):
    return SimpleNamespace(outcome=row["outcome"], token=row["token"], lineage=row["lineage"])


def at(session, phase, action, *, stage=None):
    """Run an action once, when the cycle reaches an observation point."""
    done = []

    def handler(session, name, details):
        if name == phase and not done and stage in (None, details.get("stage")):
            done.append(name)
            action()

    session.handler = handler


# --- the groups ------------------------------------------------------------------------------------------

def replaced(run):
    """The adapter notices every replacement before it sends the next statement."""
    for caller in run.callers:
        for way in plan.WAYS:
            for boundary, (phase, _) in plan.REPLACED_WRITES.items():
                def during(session, row, after):
                    def replace():
                        run.replace(session, row, after, way)
                    replace() if phase is None else at(session, phase, replace)

                run.capture(caller, f"{way}-{boundary}", during, group="replaced")
        dependency = run.dependency(caller, f"replaced-reads-{caller.name}")
        for way in plan.WAYS:
            for boundary, phase in plan.REPLACED_READS.items():
                def during(session, row, after):
                    def replace():
                        run.replace(session, row, after, way)
                    phase_of = caller.snapshot if phase == "snapshot" else phase
                    replace() if phase is None else at(session, phase_of, replace)

                run.read(caller, f"{way}-{boundary}", dependency, during, group="replaced")


def exchanged(run):
    """Nothing tells the adapter that it talks to another backend: the answers have to."""
    ports = {name: run.relay.listen(node.port) for name, node in run.nodes.items()}
    for caller in run.callers:
        caller.renew(make=RelayedClient, ports=ports)
        statements = write_statements(caller)
        for case, swap in {**plan.SWAPPED_WRITES, **plan.WITNESSES}.items():
            if getattr(swap, caller.name) is None:
                continue

            def during(session, row, after):
                other = run.other(session, row, after)
                run.prepare(caller, other, swap.other, row["request"])
                if swap.commits:
                    # Run before the connection is closed, once the session has ended.
                    after.callback(query, other, "COMMIT")
                if swap.redeclared:
                    def redeclare():
                        run.declare()
                        row["redeclared"] = True
                    at(session, "committed", redeclare)
                run.exchange(session, other, statements[swap.statement], back=swap.back,
                             lost=swap.lost and statements[swap.lost])
                row["exchanged"] = True

            run.capture(caller, case, during, transport="relay", **swap.options,
                        group="witness" if case in plan.WITNESSES else "exchanged")
        for case, (statement, _) in plan.LOST_WRITES.items():
            def during(session, row, after):
                link = run.relay.link(session._connection)
                run.relay.before(link, statements[statement], lambda _: run.relay.lose_answer(link))

            run.capture(caller, case, during, transport="relay", group="lost")
        exchanged_reads(run, caller, read_statements(caller))
        caller.renew()


def exchanged_reads(run, caller, statements):
    dependency = run.dependency(caller, f"moved-reads-{caller.name}")
    for name, (statement, skip, _) in plan.SWAPPED_READS.items():
        waits, options = name in plan.WAITING, {}
        if waits:
            # The reader is behind, so the cycle has to wait.
            run.fixture.pause(run.reader)
            request = f"moved-{name}-{caller.name}"
            dependency = request, write(caller, request)
            run.fixture.await_replay(run.second, parse_exact_token(caller.token(dependency[1])).end)
            options = dict(wait_ms=WAIT_MS)

        def during(session, row, after):
            other = run.other(session, row, after, label=run.second.name if name in plan.ELSEWHERE else None)
            run.exchange(session, other, statements[statement], back=True, skip=skip)
            if waits and name not in plan.ELSEWHERE:
                at(session, "wait_started", lambda: resume_soon(run, after))

        run.read(caller, f"moved-{name}", dependency, during, transport="relay", group="exchanged", **options)
        if waits:
            run.fixture.resume(run.reader)
            run.fixture.await_replay(run.reader, parse_exact_token(caller.token(dependency[1])).end)

    def during(session, row, after):
        link = run.relay.link(session._connection)
        run.relay.before(link, statements["read"], lambda _: run.relay.lose_answer(link))

    run.read(caller, "lost-read", dependency, during, transport="relay", group="lost")


def resume_soon(run, after):
    timer = Timer(0.2, run.fixture.resume, [run.reader])
    after.callback(timer.join)
    timer.start()


def unproved(run):
    """Without proof of the node there is no session, and the server sees no statement."""
    fixture, targets = run.fixture, (run.writer, run.reader)
    ports = {name: run.relay.listen(node.port) for name, node in run.nodes.items()}
    presented = {node.name: fixture.endpoint(node) for node in targets}
    foreign = fixture.endpoint(run.second)
    changes = {"other-certificate": dict(ca=foreign["ca"]), "other-name": dict(host=foreign["host"]),
               "moved-address": dict(port=foreign["port"])}
    for case, reason in plan.UNPROVED.items():
        run.declare(**{name: {**endpoint, **changes.get(case, {})} for name, endpoint in presented.items()})
        if case == "tls-off":
            for node in targets:
                fixture.reload(node, ssl="off")
        for caller in run.callers:
            if case == "tls-skipped":
                caller.renew(make=UnprovedClient, ports=ports)
            for node in targets:
                with fixture.recorded("core-unproved", case=case, caller=caller.name, target=node.name) as row:
                    try:
                        with caller.client.open(node.name, writer=node is run.writer):
                            raise RuntimeError(f"{case}: a session was opened without proof of its node")
                    except Refusal as refusal:
                        row.update(not_opened(refusal))
                require((row["outcome"], row["reason"]) == ("AUTHORITY_UNKNOWN", reason),
                        f"{case} on {node.name}: {row['outcome']} ({row['reason']})")
            if case == "tls-skipped":
                caller.renew()
        if case == "tls-off":
            for node in targets:
                fixture.reload(node, ssl="on")
    run.declare()


def at_once(ask):
    """What requests of another thread get on a session, and after how many seconds.

    They need no server and come while the first request holds the lease.  One that waited for the lease would
    wait for the thread that is here."""
    begun, pool = time.monotonic(), ThreadPoolExecutor(1)
    try:
        return pool.submit(ask).result(SOON_S), time.monotonic() - begun
    except TimeoutError:
        raise RuntimeError("another request waited for the session") from None
    finally:
        pool.shutdown(wait=False)


def another_read(caller, session, dependency):
    """What another read gets on a session, of the same workload and of the receipt workload."""
    request, captured = dependency
    answers = [caller.read(session, request, captured)]
    if not isinstance(caller, ReceiptCaller):
        answers.append(session.protected_read(request, caller.token(captured), lineage=caller.lineage(captured)))
    return [recorded(answer) for answer in answers]


def another_write(caller, session, request):
    """The same for a write."""
    answers = [caller.capture(session, request)]
    if not isinstance(caller, ReceiptCaller):
        answers.append(session.capture(request, "op-another"))
    return [recorded(answer) for answer in answers]


def second_request(run):
    """A session serves one request: another one is refused at once, whoever sends it."""
    for caller in run.callers:
        dependency = run.dependency(caller, f"second-request-{caller.name}")

        def during(session, row, after):
            def ask():
                row["second"], seconds = at_once(partial(another_read, caller, session, dependency))
                row["second_seconds"] = [seconds]

            at(session, "pre_snapshot", ask)

        run.read(caller, "second-request", dependency, during, group="kept")


class WatchedDeadline(Deadline):
    """A deadline that keeps when its request looked at it and what it saw there, from the start of the budget.

    `before` and `after` are run once, before the next look and after it.  Only the thread of the request asks
    whether the time has ended; the watchdog asks how much is left."""

    def __init__(self, seconds):
        super().__init__(seconds)
        self.looks, self.before, self.after = [], None, None
        self._began = self.at - seconds

    def since(self):
        return time.monotonic() - self._began

    def expired(self):
        self._run("before")
        looked, ended = self.since(), super().expired()
        self.looks.append([looked, ended])
        self._run("after")
        return ended

    def _run(self, moment):
        action = getattr(self, moment)
        setattr(self, moment, None)
        if action is not None:
            action()


def looks(deadline):
    """What the driver keeps of a watched deadline once the caller has its result."""
    return dict(looks=deadline.looks, returned=deadline.since()) if isinstance(deadline, WatchedDeadline) else {}


def at_check(session, action):
    """Run an action in the workload's own check of the next read, when its cycle has decided."""
    run_read = session.run_read

    def checked(prepare, request, **options):
        # The requests after this one find the session as it was.
        del session.run_read

        def prepared():
            read = prepare()
            check = read.operation.check

            def acting(held):
                action()
                return check(held)

            read.operation.check = acting
            return read

        return run_read(prepared, request, **options)

    session.run_read = checked


def stop(session, deadline, action, *, fixed):
    """Run an action when the cycle of the next request has decided: before its last look at the deadline, or with
    `fixed` right after it."""
    def after_the_look():
        deadline.after = action

    def before_the_look():
        deadline.before = action

    if session._writer:
        at(session, "captured", after_the_look if fixed else before_the_look)
    else:
        at_check(session, after_the_look if fixed else action)


def stopped(run):
    """A request owns its session until its result is fixed, and its deadline counts until then."""
    for caller in run.callers:
        dependency = run.dependency(caller, f"stopped-reads-{caller.name}")
        with caller.client.open(writer=True) as writer, caller.client.open(run.reader.name) as reader:
            for case, planned in plan.STOPPED.items():
                for session, send in ((writer, partial(run.capture, caller, case)),
                                      (reader, partial(run.read, caller, case, dependency))):
                    # The time counts from here, and a stop that lets it end waits for that.
                    deadline = WatchedDeadline(plan.STOP_BUDGET)

                    def during(session, row, after):
                        def ask():
                            row["asked"].append(deadline.since())
                            answers, seconds = at_once(
                                partial(another_write, caller, session, row["another"]) if session._writer else
                                partial(another_read, caller, session, dependency))
                            row["second"] += answers
                            row["second_seconds"].append(seconds)

                        def act():
                            begun, row["steps"] = deadline.since(), len(session.trace)
                            ask()
                            if planned.ends:
                                time.sleep(max(0.0, deadline.remaining()) + 0.01)
                                # The time of the first request is over, and its result still is not out.
                                ask()
                            row["stopped"] = begun, deadline.since()

                        if session._writer:
                            row["another"] = f"{row['request']}-another"
                            after.callback(lambda: row.update(another_effects=caller.effects(
                                run.observers[run.writer.name], row["another"])))
                        stop(session, deadline, act, fixed=planned.fixed)

                    send(during, session=session, deadline=deadline, group="stopped",
                         keep=dict(stopped=None, steps=None, asked=[], second=[], second_seconds=[]))
            run.capture(caller, "after-stops", session=writer, group="stopped")
            run.read(caller, "after-stops", dependency, session=reader, group="stopped")


class Interrupted(Exception):
    """The caller of a request does not wait for its result any longer."""


@contextmanager
def interruptible():
    """The main thread can be interrupted, also while it waits for a lock.  Yields the function that does it."""
    def interrupt(signum, frame):
        raise Interrupted

    previous = signal.signal(signal.SIGUSR1, interrupt)
    try:
        yield partial(signal.pthread_kill, threading.get_ident(), signal.SIGUSR1)
    finally:
        signal.signal(signal.SIGUSR1, previous)


@contextmanager
def only_when_woken():
    """A read that waits does not look for a free slot by itself.  That would hide that nobody told it of one."""
    seconds, admission_gate.LOOK_S = admission_gate.LOOK_S, 3600.0
    try:
        yield
    finally:
        admission_gate.LOOK_S = seconds


def queued_reads(client, label, case, read):
    """Send the reads of a queue case to a client with one slot, one after another, and give the slot back at the
    moment at which the request at the head of the queue ends.  The last ones find the slot free.

    Nothing passes the gate meanwhile, as when the process of the client stands still.  `read` runs one read on its
    session and returns what the evidence keeps of it."""
    gate, began, answers = client.admission, time.monotonic(), {}
    holding, go = threading.Event(), threading.Event()

    def since():
        return time.monotonic() - began

    def send(name, hold=False):
        """One read, from its arrival at the client to its result."""
        deadline = Deadline(max(0.001, client.read_reserve_s + plan.queue(case)[name][0]))
        # A request whose time is over arrives when it is over.
        while plan.queue(case)[name][1] == ("TIMEOUT", "DEADLINE") and not deadline.expired():
            time.sleep(0.001)
        row = answers[name] = dict(request=name, latest=deadline.at - client.read_reserve_s - began, arrived=since())
        try:
            with client.open(label, deadline=deadline) as session:
                if hold:
                    at(session, "pre_snapshot", lambda: (holding.set(), require(go.wait(60), "nobody let the read go")))
                row.update(read(session))
        except Refusal as refusal:
            row.update(not_opened(refusal), value=None, trace=[])
        except Interrupted:
            row.update(outcome=None)
        row["returned"] = since()

    def reached(waiting):
        require(gate.wait_until(lambda active, queued: queued == waiting, 30), f"{case}: {waiting} reads never waited")

    def rest(pool, interrupt):
        """Everything after the arrival of the request in the main thread."""
        reached(1)
        sent = []
        for waiting, name in enumerate(plan.QUEUE_BEHIND, 2):
            if waiting <= gate.queue_limit:
                sent.append(pool.submit(send, name))
                reached(waiting)
            else:
                send(name)
        with gate._lock:
            go.set()
            limit = time.monotonic() + SOON_S
            while client.connections.open(label):
                require(time.monotonic() < limit, f"{case}: the first read kept its connection")
                time.sleep(0.001)
            if plan.QUEUED[case][1] is None:
                interrupt()
            else:
                time.sleep(max(0.0, answers[case]["latest"] - since()))
            # The first read, and the one that ends in the queue, reach the gate.
            time.sleep(0.05)
        return sent

    with ThreadPoolExecutor(len(plan.QUEUE_BEHIND) + 2) as pool, interruptible() as interrupt:
        first = pool.submit(send, "first", hold=True)
        first.add_done_callback(lambda _: holding.set())
        require(holding.wait(30) and not first.done(), f"{case}: the first read did not wait: {answers.get('first')}, "
                                                       f"{first.done() and first.exception()}")
        others = pool.submit(rest, pool, interrupt)
        send(case)
        for item in (first, *others.result()):
            item.result()
    # Nobody holds the slot or waits for it.
    for name in plan.QUEUE_AFTER:
        send(name)
    return dict(
        reads=[answers[name] for name in plan.queue(case)],
        events=[dict(event, t=event["t"] - began) for event in gate.events],
        left=dict(zip(("active", "queued"), gate.state()), connections=client.connections.open(label)),
        counted={labels[1]: count for labels, count in client.counters.snapshot().items() if labels[0] == "admission"})


def queued(run):
    """The slot of a reader comes back while the next one in the queue runs out of time or is interrupted."""
    observer = run.observers[run.writer.name]
    for caller in run.callers:
        for case in plan.QUEUED:
            # A client of its own: its counters and the log of its gate begin with the case, and it reads
            # what it wrote itself.
            caller.renew(**plan.QUEUE_LIMITS, admission_log=True)
            request, captured = run.dependency(caller, f"{case}-{caller.name}")

            def read(session):
                begun = time.monotonic()
                others, alone_after = run.beside(session, caller.reader_user), time.monotonic() - begun
                result = caller.read(session, request, captured)
                return dict(recorded(result), value=caller.returned(result), trace=list(session.trace),
                            others=others, alone_after=alone_after)

            with run.fixture.recorded("core-queues", case=case, caller=caller.name, request=request,
                                      key=caller.key(request), token=caller.token(captured), user=caller.reader_user,
                                      xid=parse_exact_token(caller.token(captured)).xid,
                                      effects=caller.effects(observer, request)) as row, only_when_woken():
                row.update(queued_reads(caller.client, run.reader.name, case, read))
        caller.renew()


def loaded(run, *cases):
    """The first write of a session gets its token however the library came into the backend."""
    observer = run.observers[run.writer.name]
    for caller in run.callers:
        for case in cases:
            if case == "session-preload":
                query(observer, f"ALTER ROLE {caller.user} SET session_preload_libraries = '{LIBRARY}'")
            # Whether the library is there before the first statement of this login: a backend that
            # has to load it inside the transaction refuses to arm.
            declaration = caller.client.authority_file.load()
            with closing(caller.client._connect(declaration.endpoint(declaration.writer, writer=True), declaration,
                                                user=caller.user)) as first:
                first.autocommit = True
                query(first, "BEGIN")
                answer = value(first, "SELECT txanchor.arm('first-block')")
            require(answer == ("ARMED" if "preload" in case else "UNSUPPORTED:LATE_LOAD"),
                    f"{case}: arm in a first block answered {answer}")
            if case in EXTENDED:
                caller.renew(make=EXTENDED[case])
            run.capture(caller, f"load-{case}", group="loaded", keep=dict(first_block=answer))
            if case == "session-preload":
                query(observer, f"ALTER ROLE {caller.user} RESET session_preload_libraries")
            if case in EXTENDED:
                caller.renew()


def kept(run):
    """Requests that share a session share its negotiation, and nothing else."""
    fixture, observer = run.fixture, run.observers[run.writer.name]
    for caller in run.callers:
        with fixture.recorded("core-sessions", case="kept-writes", caller=caller.name, requests=plan.REQUESTS) as row:
            with caller.client.open(writer=True) as session:
                row["leased"] = session._identity[2]
                for number in range(plan.REQUESTS):
                    run.capture(caller, f"kept-{number}", session=session, group="kept")
        dependency = run.dependency(caller, f"kept-reads-{caller.name}")
        with fixture.recorded("core-sessions", case="kept-reads", caller=caller.name, requests=plan.REQUESTS) as row:
            with caller.client.open(run.reader.name) as session:
                row["leased"] = session._identity[2]
                for number in range(plan.REQUESTS):
                    run.read(caller, f"kept-{number}", dependency, session=session, group="kept")
        # The same request again, after its first row is gone: the token of the second transaction.
        request = f"without-transaction-id-{caller.name}"
        run.capture(caller, "with-transaction-id", request=request, group="kept")
        caller.forget(observer, request)
        run.capture(caller, "without-transaction-id", request=request, group="kept", read_transaction_id=False)
        for number in range(plan.AFTER_CHECKPOINT):
            query(observer, "CHECKPOINT")
            run.capture(caller, f"after-checkpoint-{number}", group="kept")


def changed_users(run):
    """A session that runs as another user: a read refuses it, and for a write the server refuses what
    that user may not do."""
    observer = run.observers[run.writer.name]
    query(observer, f"CREATE ROLE {OTHER_USER} NOLOGIN")
    query(observer, f"GRANT {OTHER_USER} TO {PROBE_USER}, {READER_USER}, {APP_WRITER}, {APP_READER}")
    query(observer, f"GRANT USAGE ON SCHEMA txanchor TO {OTHER_USER}")
    query(observer, f"GRANT EXECUTE ON FUNCTION txanchor.negotiate() TO {OTHER_USER}")
    # This one may do everything that either workload writes with.
    query(observer, f"CREATE ROLE {plan.ABLE_USER} NOLOGIN IN ROLE txanchor_client")
    query(observer, f"GRANT USAGE ON SCHEMA txa23 TO {plan.ABLE_USER}")
    query(observer, f"GRANT SELECT, INSERT ON txa23.orders TO {plan.ABLE_USER}")
    query(observer, f"GRANT {plan.ABLE_USER} TO {PROBE_USER}, {APP_WRITER} WITH INHERIT FALSE")
    settle_catalogs(observer)
    for caller in run.callers:
        for case, user in (("writer-user-able", plan.ABLE_USER), ("writer-user", OTHER_USER)):
            with caller.client.open(writer=True) as session:
                # From this write the session keeps what the backend said about the login itself.
                run.capture(caller, f"{case}-before", session=session, group="roles")
                query(session._connection, f"SET ROLE {user}")
                run.capture(caller, case, session=session, group="roles",
                            keep=dict(user=value(session._connection, "SELECT current_user")))
        dependency = run.dependency(caller, f"reader-user-{caller.name}")
        with caller.client.open(run.reader.name) as session:
            run.read(caller, "reader-user-before", dependency, session=session, group="roles")
            query(session._connection, f"SET ROLE {OTHER_USER}")
            run.read(caller, "reader-user", dependency, session=session, group="roles")


def changed_privileges(run):
    """The role of a reader is checked in every cycle: an earlier read of the session proves nothing."""
    fixture, observer = run.fixture, run.observers[run.writer.name]

    def change(statement):
        query(observer, statement)
        fixture.await_replay(run.reader, flushed(run.writer))

    for caller in run.callers:
        receipt = isinstance(caller, ReceiptCaller)
        role, column = ("txanchor_reader", "payload") if receipt else (APP_READER, "value")
        needed = "SELECT (op_id)" if receipt else "SELECT"
        grants = {"truncate": f"TRUNCATE ON {caller.table}", "insert-column": f"INSERT ({column}) ON {caller.table}",
                  "update-column": f"UPDATE ({column}) ON {caller.table}",
                  "arm": "EXECUTE ON FUNCTION txanchor.arm(text)",
                  "take": "EXECUTE ON FUNCTION txanchor.take_commit_token(text)"}
        changes = {case: (f"GRANT {grant} TO {role}", f"REVOKE {grant} FROM {role}") for case, grant in grants.items()}
        changes["no-select"] = (f"REVOKE {needed} ON {caller.table} FROM {role}",
                                f"GRANT {needed} ON {caller.table} TO {role}")
        changes[plan.SWITCH] = (f"GRANT {plan.ABLE_USER} TO {caller.reader_user} WITH INHERIT FALSE",
                                f"REVOKE {plan.ABLE_USER} FROM {caller.reader_user}")
        dependency = run.dependency(caller, f"roles-{caller.name}")
        with caller.client.open(run.reader.name) as session:
            for case in plan.ROLES:
                run.read(caller, f"before-{case}", dependency, session=session, group="roles")
                granted, revoked = changes[case]
                change(granted)
                switch, inherit = query(run.observers[run.reader.name], MEMBERSHIP_SQL, caller.reader_user,
                                        plan.ABLE_USER, caller.reader_user, plan.ABLE_USER)[0]
                run.read(caller, f"role-{case}", dependency, session=session, group="roles",
                         keep=dict(membership=dict(switch=switch, inherit=inherit)))
                change(revoked)
    settle_catalogs(observer)


MEMBERSHIP_SQL = "SELECT pg_has_role(%s, %s, 'SET'), pg_has_role(%s, %s, 'USAGE')"


@contextmanager
def environment(variables):
    """The environment of the client's process, in which libpq finds defaults of its own."""
    before = {name: os.environ.get(name) for name in variables}
    os.environ.update(variables)
    try:
        yield
    finally:
        for name, setting in before.items():
            os.environ.pop(name) if setting is None else os.environ.update({name: setting})


def login_settings(observer, user):
    return value(observer, "SELECT rolconfig FROM pg_roles WHERE rolname = %s", user)


def other_settings(run):
    """What a login or the environment sets for a session changes neither a cycle nor its statements."""
    observer = run.observers[run.writer.name]
    for caller in run.callers:
        settings = {caller.user: plan.LOGIN_SETTINGS,
                    caller.reader_user: {**plan.LOGIN_SETTINGS, **plan.READER_SETTINGS}}
        for user, changes in settings.items():
            for name, setting in changes.items():
                query(observer, f"ALTER ROLE {user} SET {name} = '{setting}'")
        for case, variables in plan.ENVIRONMENTS.items():
            with environment(variables):
                run.capture(caller, case, group="settings", keep=dict(
                    login=login_settings(observer, caller.user), environment=variables))
                run.read(caller, case, run.dependency(caller, f"read-{case}-{caller.name}"), group="settings",
                         keep=dict(login=login_settings(observer, caller.reader_user), environment=variables))
        for user in settings:
            query(observer, f"ALTER ROLE {user} RESET ALL")


def write_until(caller, request, at):
    """One write whose deadline passes at a given time, and how long after that time its result came."""
    result = caller.capture_once(request, Deadline(at - time.monotonic()))
    return dict(recorded(result), request=request, token=caller.token(result), late=time.monotonic() - at)


def deadline_actions(client):
    """How often each action of a deadline took place in this client so far, by its name."""
    return Counter({labels[1]: count for labels, count in client.counters.snapshot().items()
                    if labels[0] == "deadline"})


BACKENDS_SQL = """
    SELECT count(*), count(*) FILTER (WHERE wait_event_type = 'Lock') FROM pg_stat_activity WHERE usename = %s
"""


def expired(run):
    """Many writes wait for one lock when their deadline passes.  The lock stays until the server has
    ended all of their backends: with a cancel, or because it no longer finds the client."""
    fixture = run.fixture
    for caller in run.callers:
        for case, relation in {"expired-writes": caller.table, "expired-openings": "pg_catalog.pg_proc"}.items():
            requests = [f"{case}-{number}-{caller.name}" for number in range(plan.EXPIRED)]
            with fixture.recorded("core-expired", case=case, caller=caller.name, requests=requests) as row, \
                    fixture.observer(run.writer) as blocker, ThreadPoolExecutor(plan.EXPIRED) as pool:
                query(blocker, "BEGIN")
                query(blocker, f"LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE")

                def backends():
                    # Only the holder of the lock can look: the view needs functions.
                    query(blocker, "SELECT pg_stat_clear_snapshot()")
                    return query(blocker, BACKENDS_SQL, caller.user)[0]

                before = deadline_actions(caller.client)
                at = time.monotonic() + plan.EXPIRED_BUDGET
                pending = [pool.submit(write_until, caller, request, at) for request in requests]
                row["waiting"] = 0
                while not all(item.done() for item in pending):
                    row["waiting"] = max(row["waiting"], backends()[1])
                    time.sleep(0.02)
                row["results"] = [item.result() for item in pending]
                returned = time.monotonic()
                while backends()[0]:
                    require(time.monotonic() < returned + 30, f"{case}: backends of the client are still there")
                    time.sleep(0.02)
                row["left"] = time.monotonic() - returned
                require(caller.client.cancels.join(5), f"{case}: a cancel request is still running")
                row["actions"] = dict(deadline_actions(caller.client) - before)
                query(blocker, "COMMIT")
                row["effects"] = [effect for request in requests
                                  for effect in caller.effects(run.observers[run.writer.name], request)]
            outcomes = {(result["outcome"], result["state"]) for result in row["results"]}
            compare(run.differences, row, {("TIMEOUT", plan.EXPIRED_WRITES[case][0])}, outcomes)


HOSTILE_PATH = """
    CREATE SCHEMA hostile;
    CREATE DOMAIN hostile.timestamptz AS pg_catalog.int4;
    CREATE DOMAIN hostile.text AS pg_catalog.int4;
    CREATE FUNCTION hostile.pg_cancel_backend(pg_catalog.int4) RETURNS pg_catalog.bool
        LANGUAGE sql AS 'SELECT false';
    CREATE FUNCTION hostile.never(pg_catalog.int4, pg_catalog.int4) RETURNS pg_catalog.bool
        LANGUAGE sql AS 'SELECT false';
    CREATE FUNCTION hostile.never(pg_catalog.timestamptz, pg_catalog.timestamptz) RETURNS pg_catalog.bool
        LANGUAGE sql AS 'SELECT false';
    CREATE OPERATOR hostile.= (LEFTARG = pg_catalog.int4, RIGHTARG = pg_catalog.int4, FUNCTION = hostile.never);
    CREATE OPERATOR hostile.= (LEFTARG = pg_catalog.timestamptz, RIGHTARG = pg_catalog.timestamptz,
                               FUNCTION = hostile.never);
    CREATE VIEW hostile.pg_stat_activity AS SELECT 0 AS pid, now() AS backend_start WHERE false
"""


def hostile_path(run):
    """The deadline ends a write that waits for a lock, on a login whose search path starts with
    other functions, types and operators of the same names."""
    observer = run.observers[run.writer.name]
    query(observer, HOSTILE_PATH)
    query(observer, "GRANT USAGE ON SCHEMA hostile TO PUBLIC")
    settle_catalogs(observer)
    for caller in run.callers:
        query(observer, f"ALTER ROLE {caller.user} SET search_path = hostile, pg_catalog")

        def during(session, row, after):
            blocker = after.enter_context(run.fixture.observer(run.writer))
            query(blocker, "BEGIN")
            query(blocker, f"LOCK TABLE {caller.table} IN SHARE MODE")

        run.capture(caller, "hostile-path", during, deadline=Deadline(plan.HOSTILE_BUDGET), group="hostile",
                    keep=dict(login=login_settings(observer, caller.user)))
        query(observer, f"ALTER ROLE {caller.user} RESET search_path")


def sessions(fixture):
    run = Sessions(fixture)
    with run.watched():
        replaced(run)
        exchanged(run)
        second_request(run)
        stopped(run)
        queued(run)
        kept(run)
        loaded(run, "by-negotiation", "extended-protocol", "extended-negotiation", "session-preload")
        unproved(run)
        changed_users(run)
        changed_privileges(run)
        other_settings(run)
        hostile_path(run)
        expired(run)
    fixture.stop(run.writer)
    configure(run.writer.data, shared_preload_libraries=LIBRARY)
    fixture.start(run.writer)
    with run.watched():
        loaded(run, "shared-preload-extended")
    as_planned(run.differences)


# --- a cascading standby --------------------------------------------------------------------------------

class Cascades:
    """One writer and pairs of an upstream standby with a cascading one."""

    PAIRS = ("designated", "during", "before", "equal")

    def __init__(self, fixture):
        self.fixture = fixture
        self.writer = fixture.init_writer("writer")
        base = fixture.backup(self.writer, "base")
        self.nodes, self.upstream, self.written, self.differences = {"writer": self.writer}, {}, {}, []
        for name in self.PAIRS:
            first = fixture.standby(base, name, upstream=self.writer)
            fixture.ready(first)
            second = fixture.standby(base, f"{name}-cascade", upstream=first)
            self.nodes.update({first.name: first, second.name: second})
            self.upstream.update({first.name: "writer", second.name: first.name})
        # A second one behind the standby that the operator is going to designate.
        late = fixture.standby(base, "designated-late", upstream=self.nodes["designated"])
        self.nodes[late.name], self.upstream[late.name] = late, "designated"
        for node in self.nodes.values():
            if node is not self.writer:
                fixture.ready(node)
        self.declare(self.writer)
        self.callers = [make(fixture) for make in CALLERS.values()]

    def declare(self, writer):
        """Designate a writer with every standby that follows it, as far as the operator knows."""
        fixture = self.fixture
        readers = [node for node in self.nodes.values() if node is not writer and node.name != "writer"
                   and node.name in fixture.running]
        self.designated = writer
        fixture.declare(fixture.authority(writer, readers), writer, readers)

    def history(self, node):
        """The timeline history file that a node replays or writes."""
        with node.connection() as conn:
            timeline = (observe(node, conn).completed.tli if value(conn, "SELECT pg_is_in_recovery()") else
                        self.fixture.authority(node, []).history.tli)
        return history_bytes(node.data / "pg_wal", timeline).decode("ascii")

    def issue(self, caller, request):
        """A dependency of the designated writer."""
        captured = write(caller, request)
        with self.designated.connection() as conn:
            self.written[request] = caller.effects(conn, request)
        return request, captured

    def replay(self, name, end, timeline=None):
        self.fixture.await_replay(self.nodes[name], end, timeline)

    def read(self, caller, case, dependency, name, *, moment=None, action=None, **options):
        """One read of the plan on a standby, and what that standby holds for the dependency afterwards."""
        node, (request, captured) = self.nodes[name], dependency
        anchor = parse_exact_token(caller.token(captured))
        with self.fixture.recorded("core-topology", case=case, caller=caller.name, request=request,
                                   key=caller.key(request), token=caller.token(captured), reader=name, others=[],
                                   upstream=self.upstream[name]) as row:
            with caller.client.open(name) as session:
                with node.connection() as conn:
                    row.update(leased(session, conn))
                if moment is not None:
                    at(session, moment, action)
                result = caller.read(session, request, captured, **options)
                row.update(recorded(result), value=caller.returned(result), trace=list(session.trace))
            with node.connection() as conn:
                row["held"] = dict(effects=caller.effects(conn, request), record=asdict(record_verified(conn, anchor)),
                                   completed=asdict(observe(node, conn).completed), end=anchor.end)
            row.update(xid=anchor.xid, effects=self.written[request])
            row["designated"] = self.designated.name
            row["histories"] = dict(reader=self.history(node), designated=self.history(self.designated))
        compare(self.differences, row, plan.topology_cases(caller.name)[case], (row["outcome"], row["reason"]))

    def promoted(self, name):
        """Promote an upstream and wait until its cascading standby replays the new timeline."""
        self.fixture.promote(self.nodes[name])
        advance(self.nodes[name], flushed(self.nodes[name]))
        self.replay(f"{name}-cascade", flushed(self.nodes[name]), 2)

    def awaited(self, name):
        """A read of each caller waits on a standby that replays the promotion of its upstream only then."""
        waiting = [(caller, self.issue(caller, f"awaited-{caller.name}")) for caller in self.callers]
        follow = Timer(0.2, self.fixture.resume, [self.nodes[name]])

        def start():
            """Start the next read, which starts the one after it when it is about to wait."""
            if not waiting:
                follow.start()
                return
            caller, dependency = waiting.pop(0)
            self.read(caller, "designated-awaited", dependency, name, moment="wait_started", action=start,
                      wait_ms=WAIT_MS)

        start()
        follow.join()

    def while_reading(self, kind, name, action):
        """Run an action once while two reads of each caller stand at the two moments of the plan."""
        waiting = []
        for moment in plan.MOMENTS:
            for caller in self.callers:
                dependency = self.issue(caller, f"{kind}-{moment}-{caller.name}")
                self.replay(name, parse_exact_token(caller.token(dependency[1])).end)
                waiting.append((caller, moment, dependency))

        def start():
            """Start the next read, which starts the one after it at its moment; the last one acts."""
            if not waiting:
                action()
                return
            caller, moment, dependency = waiting.pop(0)
            self.read(caller, f"{kind}-{moment}", dependency, name, moment=plan.MOMENTS[moment], action=start)

        start()


def topology(fixture):
    run = Cascades(fixture)
    shared = {}
    for caller in run.callers:
        shared[caller.name] = dependency = run.issue(caller, f"shared-{caller.name}")
        end = parse_exact_token(caller.token(dependency[1])).end
        for name in run.upstream:
            run.replay(name, end)
        run.read(caller, "cascade", dependency, "designated-cascade")
        for name in run.upstream:
            run.read(caller, "several-standbys", dependency, name)

    # A promotion that the operator did not order, while the designated writer goes on.
    run.promoted("before")
    for caller in run.callers:
        later = run.issue(caller, f"later-{caller.name}")
        end = parse_exact_token(caller.token(later[1])).end
        advance(run.nodes["before"], end)
        run.replay("before-cascade", end, 2)
        for dependency in (shared[caller.name], later):
            run.read(caller, "undesignated-before", dependency, "before-cascade")
    run.while_reading("undesignated", "during-cascade", lambda: run.promoted("during"))

    # A planned switchover: the writer stops once its standbys have everything, and one of them follows it.
    def switchover():
        fixture.stop(run.writer)
        run.promoted("designated")
        run.declare(run.nodes["designated"])

    fixture.pause(run.nodes["designated-late"])
    run.while_reading("designated", "designated-cascade", switchover)
    run.awaited("designated-late")
    # Another standby of the old writer is promoted at the same position.
    run.promoted("equal")
    equal_histories(fixture, *(identity(fixture, run.nodes[name]) for name in ("designated", "equal")))
    for caller in run.callers:
        run.read(caller, "designated-before", shared[caller.name], "designated-cascade")
        later = run.issue(caller, f"after-switchover-{caller.name}")
        end = parse_exact_token(caller.token(later[1])).end
        run.replay("designated-cascade", end)
        run.read(caller, "designated-after", later, "designated-cascade")
        run.read(caller, "equal-history-shared", shared[caller.name], "equal-cascade")
        advance(run.nodes["equal"], end)
        run.replay("equal-cascade", end)
        run.read(caller, plan.EQUAL_HISTORY, later, "equal-cascade")
    as_planned(run.differences)


PARTS = {"sessions": sessions, "topology": topology}
