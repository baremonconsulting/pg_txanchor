"""TXA-28, scenario O3: sample the writer and the standby after a protected read timed out.

The reference client hands the context of a TIMEOUT to an instance of TimeoutDiagnostics
after the outcome is fixed.  One worker thread opens its own connections to the writer
and to the standby of the read, samples the writer first and the standby second, and
writes one timeout record (timeout_record.py).  The client is never touched: no
statement runs on a protected read session or on a capture session.

Diagnostics are off unless the client is given an instance.  Their cost is bounded:
one worker, a bounded queue, a connect timeout, a statement timeout, and keepalives with
a TCP user timeout so that a lost peer ends a sample.  A timeout that finds the queue full
is counted as skipped and gets no record.  A timeout of another authority generation than
the declared one is not sampled: the declared nodes need not be those the read used.

The diagnostic login is configured separately from the client login and needs
EXECUTE on txanchor.validate(text), which reads the node identity.  With the
privileges of pg_read_all_stats (for example through pg_monitor) a sample has the
walsender positions and the standby's written and flushed positions.  Without them it
has the writer's flushed position, the standby's received and replayed positions, the
pause state, and whether a WAL receiver and a walsender exist.
"""

import queue
import re
import threading
import time
from datetime import datetime, timezone

import psycopg2

import timeout_record
from direct_authority import Refusal

APPLICATION_NAME = "txa28-diagnostics"
SQLSTATE = re.compile(r"[0-9A-Z]{5}")

# The identity comes from txanchor.validate(NULL), the same source the client uses.
# WAL control functions fail during recovery, hence the CASE guards.
WRITER_SQL = """
    SELECT v.system_identifier::pg_catalog.text, v.database_oid, v.in_recovery,
           pg_catalog.pg_has_role('pg_read_all_stats', 'USAGE'),
           CASE WHEN NOT v.in_recovery THEN pg_catalog.pg_current_wal_flush_lsn()::pg_catalog.text END,
           CASE WHEN NOT v.in_recovery
                THEN pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_flush_lsn()) END
    FROM txanchor.validate(NULL::pg_catalog.text) v
"""
# Without pg_read_all_stats the row of a walsender is visible but its fields are null.
WALSENDER_SQL = """
    SELECT state, sent_lsn::pg_catalog.text, write_lsn::pg_catalog.text, flush_lsn::pg_catalog.text,
           replay_lsn::pg_catalog.text
    FROM pg_catalog.pg_stat_replication
    WHERE application_name = %s
"""
# pg_last_wal_receive_lsn() is the position received and flushed by the WAL receiver;
# completed_timeline is the timeline of the last replayed record.
STANDBY_SQL = """
    SELECT v.system_identifier::pg_catalog.text, v.database_oid, v.in_recovery,
           pg_catalog.pg_has_role('pg_read_all_stats', 'USAGE'),
           pg_catalog.pg_last_wal_receive_lsn()::pg_catalog.text,
           pg_catalog.pg_last_wal_replay_lsn()::pg_catalog.text,
           CASE WHEN v.in_recovery THEN pg_catalog.pg_get_wal_replay_pause_state() END,
           w.pid IS NOT NULL, w.status, w.written_lsn::pg_catalog.text, w.flushed_lsn::pg_catalog.text,
           v.completed_timeline
    FROM txanchor.validate(NULL::pg_catalog.text) v
         LEFT JOIN pg_catalog.pg_stat_wal_receiver w ON true
"""
SENDER_FIELDS = ("state", "sent_lsn", "write_lsn", "flush_lsn", "replay_lsn")


def _now():
    return datetime.now(timezone.utc)


def _lsn(text):
    return None if text is None else timeout_record.parse_lsn(text)


def _reason(error):
    code = getattr(error, "pgcode", None)
    if code == "57014":
        return "timeout"
    if isinstance(code, str) and SQLSTATE.fullmatch(code):
        return f"error:{code}"
    return "connect-failed"


def _fetch(connection, sql, *params):
    with connection.cursor() as cursor:
        cursor.execute(sql, params or None)
        return cursor.fetchall()


def _identity(row):
    return dict(system=int(row[0]), database=int(row[1]), in_recovery=bool(row[2]))


def failed_sample(endpoint, reason, started, ended, *, standby=False):
    sample = dict(endpoint=endpoint, privileges=None, started_at=started, ended_at=ended, identity=None,
                  unavailable=dict(identity=reason))
    if standby:
        sample.update(receive_lsn=None, written_lsn=None, flushed_lsn=None, receiver=None, replay_lsn=None,
                      timeline=None, pause_state=None)
    else:
        sample.update(flush_lsn=None, timeline=None, walsender=None)
    return sample


def sample_writer(connection, endpoint, walsender_name):
    """The writer's flushed position and, if named, the walsender that serves the standby."""
    started = _now()
    try:
        row, = _fetch(connection, WRITER_SQL)
        senders = None if walsender_name is None else _fetch(connection, WALSENDER_SQL, walsender_name)
    except psycopg2.Error as error:
        return failed_sample(endpoint, _reason(error), started, _now())
    ended = _now()
    monitor = bool(row[3])
    unavailable = {}
    sender = None
    if senders is None:
        unavailable["walsender"] = "not-applicable"
    elif not senders:
        unavailable["walsender"] = "absent"
    elif len(senders) > 1:
        unavailable["walsender"] = "ambiguous"
    elif monitor:
        sender = dict(state=senders[0][0], **{name: _lsn(item) for name, item in zip(SENDER_FIELDS[1:], senders[0][1:])})
    else:
        sender = dict.fromkeys(SENDER_FIELDS)
        unavailable["walsender"] = "privilege"
    return dict(endpoint=endpoint, privileges="monitor" if monitor else "basic", started_at=started,
                ended_at=ended, identity=_identity(row), flush_lsn=_lsn(row[4]),
                timeline=int(row[5][:8], 16) if row[5] else None, walsender=sender, unavailable=unavailable)


def sample_standby(connection, endpoint):
    """The standby's received, written, flushed and replayed positions and its WAL receiver."""
    started = _now()
    try:
        row, = _fetch(connection, STANDBY_SQL)
    except psycopg2.Error as error:
        return failed_sample(endpoint, _reason(error), started, _now(), standby=True)
    ended = _now()
    monitor, present = bool(row[3]), bool(row[7])
    unavailable = {}
    if not present:
        receiver = "absent"
        unavailable.update(written_lsn="absent", flushed_lsn="absent")
    elif monitor:
        receiver = row[8]
    else:
        receiver = "present"
        unavailable.update(written_lsn="privilege", flushed_lsn="privilege")
    return dict(endpoint=endpoint, privileges="monitor" if monitor else "basic", started_at=started,
                ended_at=ended, identity=_identity(row), receive_lsn=_lsn(row[4]),
                written_lsn=_lsn(row[9]) if present and monitor else None,
                flushed_lsn=_lsn(row[10]) if present and monitor else None, receiver=receiver,
                replay_lsn=_lsn(row[5]), timeline=None if row[11] is None else int(row[11]),
                pause_state=row[6], unavailable=unavailable)


_STOP = object()


class TimeoutDiagnostics:
    """Bounded sampling after a protected-read TIMEOUT, on separate connections."""

    def __init__(self, authority_file, *, user, passfile, sink, walsender_names=None, queue_limit=8,
                 connect_timeout=2, statement_timeout_ms=1000, connect=None):
        self._authority_file = authority_file
        self._user = user
        self._passfile = str(passfile)
        self._sink = sink
        self._walsender_names = dict(walsender_names or {})
        self._connect_timeout = connect_timeout
        self._statement_timeout_ms = statement_timeout_ms
        self._connect = connect or self._dial
        self._queue = queue.Queue(maxsize=queue_limit)
        self._lock = threading.Lock()
        self._idle = threading.Condition(self._lock)
        self._counts = dict(submitted=0, written=0, skipped=0, failed=0)
        self._pending = 0
        self._closed = False
        self._worker = threading.Thread(target=self._run, name="txa28-diagnostics", daemon=True)
        self._worker.start()

    def submit(self, context):
        """Queue one timeout for sampling without blocking; False if it was skipped."""
        with self._lock:
            self._counts["submitted"] += 1
            if self._closed:
                self._counts["skipped"] += 1
                return False
            try:
                self._queue.put_nowait(context)
            except queue.Full:
                self._counts["skipped"] += 1
                return False
            self._pending += 1
            return True

    def drain(self, timeout):
        """Wait until every queued timeout has been sampled."""
        with self._idle:
            return self._idle.wait_for(lambda: self._pending == 0, timeout)

    def close(self, timeout=10):
        """Refuse new work and stop the worker, waiting at most the timeout.

        Timeouts already queued may still be sampled after an expired wait; the worker
        is a daemon thread."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
        deadline = time.monotonic() + timeout
        try:
            self._queue.put(_STOP, timeout=timeout)
        except queue.Full:
            return
        self._worker.join(max(0.0, deadline - time.monotonic()))

    def stats(self):
        with self._lock:
            return dict(self._counts)

    def _dial(self, declaration, endpoint):
        connection = psycopg2.connect(
            host=endpoint.host, hostaddr=endpoint.address, port=endpoint.port, dbname=declaration.database,
            user=self._user, passfile=self._passfile, sslmode="verify-full", sslrootcert=str(endpoint.ca),
            gssencmode="disable", channel_binding="require", connect_timeout=self._connect_timeout,
            keepalives=1, keepalives_idle=1, keepalives_interval=1, keepalives_count=2,
            tcp_user_timeout=self._statement_timeout_ms + 1000, application_name=APPLICATION_NAME,
            options=f"-c search_path=pg_catalog -c statement_timeout={self._statement_timeout_ms}")
        if not connection.info.ssl_in_use:
            connection.close()
            raise psycopg2.Error("diagnostic connection without TLS")
        connection.autocommit = True
        return connection

    def _open(self, declaration, label, *, writer):
        started = _now()
        try:
            endpoint = declaration.endpoint(label, writer=writer)
        except Refusal:
            return None, failed_sample(label, "not-applicable", started, _now(), standby=not writer)
        try:
            return self._connect(declaration, endpoint), None
        except psycopg2.Error as error:
            return None, failed_sample(label, _reason(error), started, _now(), standby=not writer)

    def _record(self, context):
        declaration = self._authority_file.load()
        reader = context["node"]["endpoint"]
        if declaration.revision[-1][:16] != context["authority_generation"]:
            moment = _now()
            standby = failed_sample(reader, "authority-changed", moment, moment, standby=True)
            self._sink.write(timeout_record.build_record(context, None, standby))
            return
        connections = []
        try:
            # Connect to both nodes first so that the two samples follow each other closely.
            writer_connection, writer = self._open(declaration, declaration.writer, writer=True)
            standby_connection, standby = self._open(declaration, reader, writer=False)
            connections = [connection for connection in (writer_connection, standby_connection) if connection]
            if writer_connection is not None:
                writer = sample_writer(writer_connection, declaration.writer, self._walsender_names.get(reader))
            if standby_connection is not None:
                standby = sample_standby(standby_connection, reader)
        finally:
            for connection in connections:
                connection.close()
        self._sink.write(timeout_record.build_record(context, writer, standby))

    def _run(self):
        while True:
            context = self._queue.get()
            if context is _STOP:
                return
            outcome = "written"
            try:
                self._record(context)
            except Exception:  # A diagnostic failure is counted; it never reaches the client.
                outcome = "failed"
            with self._idle:
                self._counts[outcome] += 1
                self._pending -= 1
                self._idle.notify_all()
