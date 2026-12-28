"""Disposable PostgreSQL, TLS, authority and PgBouncer fixtures for TXA-04."""

import json
import os
import secrets
import shutil
import subprocess
import time
from contextlib import contextmanager, closing
from dataclasses import asdict, is_dataclass
from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

import psycopg2

from capture_boundaries import configure
from capture_oracle import query, require, value
from direct_authority import AuthorityFile
from direct_client import Deadline, DirectClient, DirectSession
from lineage import history_bytes, parse_exact_token
from lineage_lab import Fixture

# The login of writer sessions and the one of reader sessions, which holds no call of the write protocol.
PROBE_USER = "txa4_probe"
READER_USER = "txa4_reader"
# The deadline of a request for which a suite sets none.  No suite relies on it.
REQUEST_BUDGET_S = 3600
REPLAY_BARRIER = "txa4-before-replay-completion"
COMMIT_RECORD_SQL = """
    SELECT start_lsn::text, end_lsn::text
    FROM public.pg_get_wal_records_info(%s, pg_catalog.pg_current_wal_flush_lsn())
    WHERE resource_manager = 'Transaction' AND record_type = 'COMMIT' AND xid = %s::xid
"""


def _jsonable(item):
    if is_dataclass(item):
        return asdict(item)
    if isinstance(item, datetime):
        return item.isoformat()
    return item


def commit_record(connection, since, xid):
    """Where the COMMIT record of the transaction starts and ends in the log of the writer, or None.
    The log is read from the position `since`, taken before the write."""
    rows = query(connection, COMMIT_RECORD_SQL, since, str(xid & 0xFFFFFFFF))
    return dict(start_lsn=rows[0][0], end_lsn=rows[0][1]) if rows else None


def decided(result):
    """What every audit keeps of a result besides its outcome: the reason, the outcome of the cycle
    before the workload looked at its rows, the whole incarnation of the backend that the cycle had
    leased, and what the result says about its deadline and its write."""
    envelope = result.envelope
    return dict(reason=envelope.reason, core=envelope.core, in_time=envelope.in_time, binding=envelope.binding,
                state=envelope.state, warnings=list(envelope.warnings), incarnation=_jsonable(envelope.incarnation))


def recorded(result, *fields):
    """A result as evidence keeps it: its outcome, the named fields that its caller got, and what
    `decided` says about it."""
    return dict(decided(result), outcome=result.outcome, **{name: getattr(result, name) for name in fields})


def served(session, result, *fields, since=0):
    """A result with the steps of its own request, which began after the first `since` steps of the
    session, and with the process ID of the session's backend."""
    return dict(recorded(result, *fields), trace=session.trace[since:], backend=session._identity[2])


def not_opened(refusal):
    """The same for a request whose session was refused: no cycle ran for it."""
    return dict(outcome=refusal.outcome, reason=refusal.reason, core=None, in_time=None, binding=None, state=None,
                warnings=[], incarnation=None)


class TracedSession(DirectSession):
    def __init__(self, *args):
        self.trace = []
        self.handler = None
        self.witnesses = []
        super().__init__(*args)
        self._shared = self._opening

    def _phase(self, name, **details):
        self.trace.append(dict(phase=name, **{key: _jsonable(value) for key, value in details.items()}))
        if self.handler is not None:
            self.handler(self, name, details)

    def _snapshot_requests(self, request):
        return [request, *self.witnesses]

    def _budget(self, deadline):
        """A suite that sends several requests in one session gives them one deadline."""
        return deadline or self._shared

    def capture(self, *args, **options):
        captured = super().capture(*args, **options)
        if captured.token is not None:
            self._client.issued[captured.token] = captured.lineage
        return captured

    def protected_read(self, request, token, **options):
        """The suites hand tokens on as strings.  A token that this client captured is read with the
        lineage that its capture named."""
        if isinstance(token, str):
            options.setdefault("lineage", self._client.issued.get(token))
        return super().protected_read(request, token, **options)


class TracedClient(DirectClient):
    """The client of the conformance suites, with a trace of every cycle."""

    session_class = TracedSession

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.dials = []
        # The lineage that each capture of this client named, by token.
        self.issued = {}

    def open(self, label=None, *, writer=False, deadline=None):
        return super().open(label, writer=writer, deadline=deadline or Deadline(REQUEST_BUDGET_S))

    def _connect(self, endpoint, declaration, **options):
        self.dials.append(endpoint.label)
        return super()._connect(endpoint, declaration, **options)


class ProtocolFixture(Fixture):
    # Whether the suite reads tokens that another driver captured.  Those have no lineage, and the suite
    # checks the content of what it reads against evidence that the client does not use.
    unbound_tokens = False

    def __init__(self, path, evidence, port, *, barrier=False):
        super().__init__(path, evidence, port)
        self.barrier = barrier
        self.openssl = shutil.which("openssl")
        require(self.openssl is not None, "openssl is required for the TLS fixtures")
        self.tls = self.path / "tls"
        self.tls.mkdir()
        self.operator = self.path / "operator"
        self.operator.mkdir(mode=0o700)
        self.document = self.operator / "authority.json"
        self.passwords = {user: secrets.token_hex(24) for user in (PROBE_USER, READER_USER)}
        self.passfile = self.path / "probe.passfile"
        with os.fdopen(os.open(self.passfile, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600),
                       "w", encoding="ascii") as stream:
            for user, password in self.passwords.items():
                stream.write(f"*:*:*:{user}:{password}\n")
        self.client = TracedClient(AuthorityFile(self.document, operator_uid=os.getuid()),
                                   user=PROBE_USER, reader_user=READER_USER, passfile=self.passfile,
                                   unbound_tokens=self.unbound_tokens)
        # The operator's lineage incarnations, by writer and timeline.
        self.incarnations = {}

    def secrets(self):
        """The passwords of this run, which no evidence may contain."""
        return list(self.passwords.values())

    def init_writer(self, name):
        node = super().init_writer(name)
        with node.connection() as conn:
            for user, password in self.passwords.items():
                query(conn, f"CREATE ROLE {user} LOGIN PASSWORD %s", password)
            query(conn, "CREATE ROLE txanchor_client NOLOGIN")
            query(conn, "CREATE ROLE txanchor_reader NOLOGIN")
            query(conn, "CREATE ROLE txanchor_diagnostics NOLOGIN")
            query(conn, "GRANT USAGE ON SCHEMA txanchor TO txanchor_client, txanchor_reader, txanchor_diagnostics")
            query(conn, "GRANT SELECT (request_id, op_id, full_xid) ON txanchor.capture_receipts TO txanchor_reader")
            query(conn, "GRANT EXECUTE ON FUNCTION txanchor.negotiate(), txanchor.validate(text) TO txanchor_reader")
            query(conn, """
                GRANT EXECUTE ON FUNCTION txanchor.probe_version(), txanchor.capabilities(),
                    txanchor.negotiate(), txanchor.validate(text), txanchor.arm(text), txanchor.arm(text, text),
                    txanchor.capture_write(text, text, text), txanchor.take_commit_token(text)
                TO txanchor_client
            """)
            query(conn, "GRANT EXECUTE ON FUNCTION txanchor.history() TO txanchor_diagnostics")
            # Prove the client can operate when this PostgreSQL diagnostic is restricted.
            query(conn, "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM PUBLIC")
            query(conn, f"GRANT txanchor_client TO {PROBE_USER}")
            query(conn, f"GRANT txanchor_reader TO {READER_USER}")
            if self.barrier:
                query(conn, "CREATE EXTENSION injection_points")
            query(conn, "VACUUM (FREEZE, DISABLE_PAGE_SKIPPING)")
        return node

    def start(self, node):
        tls = self.tls / node.name
        if not tls.exists():
            tls.mkdir(mode=0o700)
            name = self.host(node)
            self.programs.run("tls.log", self.openssl, "req", "-new", "-x509", "-nodes", "-days", "2",
                              "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
                              "-subj", f"/CN={name}", "-addext", f"subjectAltName=DNS:{name}",
                              "-keyout", tls / "key.pem", "-out", tls / "cert.pem")
            (tls / "key.pem").chmod(0o600)
            auth = node.data / "pg_hba.conf"
            previous = auth.read_text()
            rules = "".join(f"hostssl all {user} 127.0.0.1/32 scram-sha-256\n"
                            f"hostnossl all {user} 127.0.0.1/32 reject\n" for user in self.passwords)
            if not previous.startswith(rules):
                auth.write_text(rules + previous)
        configure(node.data, ssl="on", ssl_cert_file=str(tls / "cert.pem"),
                  ssl_key_file=str(tls / "key.pem"), password_encryption="scram-sha-256")
        if self.barrier:
            configure(node.data, shared_preload_libraries="injection_points")
        super().start(node)

    @staticmethod
    def host(node):
        return f"{node.name}.txa4.invalid"

    def endpoint(self, node):
        return dict(route="direct", host=self.host(node), address="127.0.0.1", port=node.port,
                    ca=str(self.tls / node.name / "cert.pem"))

    def declare(self, authority, writer, readers, *, other=()):
        """Declare a writer, its readers, and one lineage incarnation for every timeline of its history."""
        endpoints = {node.name: self.endpoint(node) for node in (writer, *readers)}
        endpoints.update(other)
        history = history_bytes(writer.data / "pg_wal", authority.history.tli).decode("ascii")
        declaration = dict(format=1, system=authority.system, database=writer.db,
                           database_oid=authority.database, timeline=authority.history.tli, history=history,
                           writer=writer.name, readers=[node.name for node in readers], endpoints=endpoints,
                           lineage=self._lineages(writer.name, authority.history))
        self.replace_declaration(declaration)
        return declaration

    def _lineages(self, writer, history):
        """The operator's lineage incarnations for the history of a writer.

        The fixture is the operator.  A branch receives a generated incarnation
        when its writer is first designated and keeps it in every later
        declaration.  For the timelines that the writer inherited it keeps the
        incarnations of the declaration that it replaces: in these fixtures a
        newly designated writer continues the history that was designated before
        it.  A writer restored on its own timeline is another writer and so
        another branch.
        """
        try:
            replaced = json.loads(self.document.read_text(encoding="utf-8")).get("lineage", {})
        except FileNotFoundError:
            replaced = {}
        for timeline in (*(parent for parent, _ in history.forks), history.tli):
            if (writer, timeline) not in self.incarnations:
                inherited = replaced.get(str(timeline)) if timeline != history.tli else None
                self.incarnations[writer, timeline] = inherited or secrets.token_hex(16)
        return {str(timeline): incarnation for (name, timeline), incarnation in self.incarnations.items()
                if name == writer}

    def replace_declaration(self, document):
        with NamedTemporaryFile(dir=self.operator, delete=False, mode="w", encoding="utf-8") as file:
            json.dump(document, file, sort_keys=True)
            file.write("\n")
        os.replace(file.name, self.document)

    def capture(self, request, *, operation=None, delivery="take"):
        with self.client.open(writer=True) as session:
            result = session.capture(request, operation or f"op-{request}", delivery=delivery)
            require(result.outcome == "EXACT", f"capture {request} refused: {result.outcome}")
            return result.token

    @staticmethod
    def resume(node):
        with node.connection() as conn:
            query(conn, "SELECT pg_catalog.pg_wal_replay_resume()")

    def detach_replayed_standby(self, writer, node, request):
        # A newly readable standby may still be replaying WAL from an old
        # base backup. Establish a covering replay point before disconnecting
        # it, then observe the startup process waiting for unavailable WAL.
        self.wait(node, lambda conn: value(conn, """
            SELECT EXISTS (SELECT FROM pg_stat_wal_receiver
                           WHERE status = 'streaming' AND sender_port = %s)
        """, writer.port), "streaming from the intended writer")
        anchor = parse_exact_token(self.capture(f"{request}-before-detach"))
        self.await_replay(node, anchor.end, anchor.timeline)
        self.reconfigure_standby(node)
        self.wait(node, lambda conn: value(conn, """
            SELECT NOT EXISTS (SELECT FROM pg_stat_wal_receiver)
                AND NOT EXISTS (SELECT FROM pg_stat_activity WHERE backend_type = 'walreceiver')
                AND EXISTS (SELECT FROM pg_stat_activity WHERE backend_type = 'startup'
                            AND wait_event_type = 'Timeout'
                            AND wait_event = 'RecoveryRetrieveRetryInterval')
                AND EXISTS (SELECT FROM pg_stat_recovery WHERE NOT promote_triggered
                            AND pause_state = 'not paused'
                            AND last_replayed_end_lsn = replay_end_lsn
                            AND last_replayed_tli = replay_end_tli)
        """), "disconnected standby waiting for WAL after completed replay")
        self.evidence.save("promotion-detach", dict(node=node.name, anchor_end=anchor.end,
                                                    timeline=anchor.timeline, streaming=True,
                                                    quiescent_recovery=True))

    def request_promotion(self, node):
        with node.connection() as conn:
            require(value(conn, "SELECT pg_catalog.pg_promote(false, 20)"), "promotion request failed")

    def await_promotion(self, node, observer=None):
        def completed(conn):
            query(conn, "SET statement_timeout = '1s'")
            (recovery, triggered), = query(conn, """
                SELECT pg_is_in_recovery(), (SELECT promote_triggered FROM pg_stat_recovery)
            """)
            if observer is not None:
                observer(recovery, triggered)
            return not recovery

        # pg_promote(true) can hold a snapshot that blocks recovery of a
        # pending VACUUM record. Poll with short, independent transactions.
        try:
            self.wait(node, completed, "promotion completion", timeout=20)
        except RuntimeError as error:
            if isinstance(error.__cause__, psycopg2.OperationalError):
                raise RuntimeError("promotion observation failed") from error
            raise

    def promote(self, node):
        self.request_promotion(node)
        self.await_promotion(node)

    def trace(self, case, session):
        self.evidence.save("traces", dict(case=case, endpoint=session._endpoint.label,
                                         backend=session._identity[2], events=session.trace))


@contextmanager
def pooler(fixture, node, executable):
    root = fixture.path / "pooler"
    root.mkdir(mode=0o700)
    port = fixture.allocate_port()
    with node.connection() as control:
        user = value(control, "SELECT current_user")
    users = root / "users.txt"
    users.write_text(f'"{user}" ""\n')
    config = root / "pgbouncer.ini"
    config.write_text(f"""
[databases]
session_lab = host=127.0.0.1 port={node.port} dbname={node.db} pool_mode=session
transaction_lab = host=127.0.0.1 port={node.port} dbname={node.db} pool_mode=transaction

[pgbouncer]
listen_addr = 127.0.0.1
listen_port = {port}
unix_socket_dir =
auth_type = trust
auth_file = {users}
client_tls_sslmode = disable
server_tls_sslmode = disable
default_pool_size = 3
""")
    with (root / "process.log").open("w") as log:
        proc = subprocess.Popen([executable, str(config)], stdout=log, stderr=subprocess.STDOUT)
        try:
            def connect(database):
                return closing(psycopg2.connect(host="127.0.0.1", port=port, dbname=database, user=user,
                                                sslmode="disable", connect_timeout=2))

            for _ in range(50):
                require(proc.poll() is None, f"PgBouncer exited, see {root / 'process.log'}")
                try:
                    with connect("session_lab") as connection:
                        value(connection, "SELECT 1")
                    break
                except psycopg2.OperationalError:
                    time.sleep(0.1)
            else:
                raise RuntimeError("PgBouncer did not open its isolated lab port")
            yield port, connect
        finally:
            proc.terminate()
            proc.wait(timeout=15)

