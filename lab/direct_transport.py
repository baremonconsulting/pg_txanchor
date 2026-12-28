"""The direct transport adapter: one TLS connection of psycopg2 that ends in one backend process.

It carries the statements of a lease and answers for what only the transport can know: which server
the connection authenticated, whether it is still the same connection, what the backend said about
its transaction, and which warnings came with COMMIT.  It places the WAIT outside a transaction and
the registered read in a read-only transaction of its own.  It decides nothing about coverage.

After an error, a fired deadline or an unexpected transaction state the connection is closed.  An
error never leaves a connection that a later request could use."""

import ctypes
import os
import re
import select
import socket
import time
from datetime import datetime, timezone

import psycopg2
from psycopg2 import _psycopg
from psycopg2.extensions import POLL_OK, POLL_READ, TRANSACTION_STATUS_IDLE, TRANSACTION_STATUS_INTRANS

import contract_sql
import token_report
from outcomes import Refusal
from protected_cycle import Acknowledgement, StatementFailed
from request_bounds import wait_budget

DRIVER_ERRORS = (psycopg2.Error, OSError)
# libpq prints a warning as its severity, which the server may translate, and here only the SQLSTATE.
WARNING_CODE = re.compile(r":  ([0-9A-Z]{5})\n?\Z")
PQERRORS_SQLSTATE = 3


def _verbosity():
    """PQsetErrorVerbosity of the libpq that psycopg2 itself uses, or None.

    psycopg2 keeps only the text of a warning, and the server may translate it.  libpq can print the
    SQLSTATE instead.  The function comes from psycopg2's own library handle: another copy of libpq in
    the process must not touch this connection."""
    try:
        function = ctypes.CDLL(_psycopg.__file__).PQsetErrorVerbosity
    except (AttributeError, OSError, TypeError):
        return None
    function.argtypes, function.restype = (ctypes.c_void_p, ctypes.c_int), ctypes.c_int
    return function


_SET_VERBOSITY = _verbosity()


def _send(connection, sql, *params):
    with connection.cursor() as cursor:
        cursor.execute(sql, params or None)
        return cursor.fetchone() if cursor.description else None


def _socket_identity(connection):
    info = os.fstat(connection.fileno())
    return info.st_dev, info.st_ino


def _duplicate(connection):
    """A socket object on a duplicate of the connection's descriptor."""
    try:
        descriptor = os.dup(connection.fileno())
        try:
            return socket.socket(fileno=descriptor)
        except OSError:
            os.close(descriptor)
            raise
    except (OSError, ValueError, psycopg2.Error) as error:
        # Without it nothing could end a statement that does not return.
        raise Refusal("REJECTED", "NOT_WATCHED") from error


def finish(connection, limit):
    """Drive an asynchronous connection until its current step is done, up to `limit` (monotonic
    seconds).  libpq's own connect_timeout counts whole seconds and does not cover a statement."""
    while (state := connection.poll()) != POLL_OK:
        left = limit - time.monotonic()
        if left <= 0:
            raise TimeoutError("the connection did not finish in time")
        ready = select.poll()
        ready.register(connection.fileno(), select.POLLIN if state == POLL_READ else select.POLLOUT)
        ready.poll(left * 1000)


class DirectTransport:
    adapter = "direct"
    # The connection authenticates the server, ends in one backend process, and is the one on which
    # the incarnation was read.  A connection that is not that one any more ends the lease.
    write_evidence = "authenticated-session"
    # libpq delivers a reported parameter of the backend at the other end of the connection.
    carries_report = True

    def __init__(self, connection, *, phase, reserve_s, record_waits=False):
        self.connection = self._original = connection
        self._phase, self._reserve = phase, reserve_s
        self._record_waits = record_waits
        self._deadline, self._late = None, False
        self._process = os.getpid()
        # Why the connection was closed before its client was done with it.
        self.cause = None
        # The last WAIT of this lease, for the timeout record.
        self.waited = None
        connection.autocommit = True
        self.pid = connection.get_backend_pid()
        self._socket = _socket_identity(connection)
        self._codes = self._report_codes()
        # The watchdog shuts this duplicate down, never a descriptor number that the process may have
        # reused since.
        self._spare = _duplicate(connection)

    def _report_codes(self):
        try:
            _SET_VERBOSITY(self._original.pgconn_ptr, PQERRORS_SQLSTATE)
        except (AttributeError, TypeError, ctypes.ArgumentError):
            return False
        return True

    @staticmethod
    def _authenticated(connection):
        """Whether the connection has checked who is at its other end."""
        return connection.info.ssl_in_use

    def node_evidence(self):
        """The target is authenticated: by TLS with the certificate authority and the name that the
        provider declares for it.  libpq has checked both already."""
        if not self._authenticated(self._original):
            raise Refusal("AUTHORITY_UNKNOWN", "NODE_EVIDENCE")
        return "authenticated-target"

    def start(self, deadline):
        """Begin the statements of one request."""
        self._deadline, self._late, self.waited = deadline, False, None

    def check(self):
        """The connection, still the one that the lease was verified on, with time left."""
        if not self._late and self._deadline.expired():
            raise Refusal("TIMEOUT", "DEADLINE")
        connection = self.connection
        try:
            same = (connection is self._original and not connection.closed and self._authenticated(connection) and
                    _socket_identity(connection) == self._socket and connection.get_backend_pid() == self.pid)
        except DRIVER_ERRORS:
            # Other code of this process has closed the descriptor, and libpq does not know it.
            same = False
        if not same:
            self.discard("CONNECTION")
            raise Refusal("TOPOLOGY_CHANGED", "CONNECTION")
        return connection

    def idle(self, *, starting=False):
        """The backend waits for a statement and has no transaction open.

        A session that is busy when a lease starts is refused as it is.  Inside a cycle nobody of this
        client can have opened the transaction, and nothing may use the connection again."""
        connection = self.check()
        if not connection.autocommit or connection.info.transaction_status != TRANSACTION_STATUS_IDLE:
            if not starting:
                self.discard("TRANSACTION_STATE")
            raise Refusal("UNSUPPORTED", "SESSION_BUSY")

    def failed(self, error):
        """The end of a statement as the cycle knows it: with the SQLSTATE of the server, or with none when
        the connection is gone.

        Any other error of the driver is about a value that it could not send or read.  The server has
        not said so, and it goes on as the defect that it is."""
        code = getattr(error, "pgcode", None)
        lost = self._original.closed or isinstance(error, (psycopg2.OperationalError, OSError))
        self.discard("ERROR")
        if code is None and not lost:
            raise error
        return StatementFailed(code)

    def send(self, sql, *params):
        """Send one statement and return its first row, or None when it returns none."""
        connection = self.check()
        try:
            return _send(connection, sql, *params)
        except DRIVER_ERRORS as error:
            raise self.failed(error) from error

    def one(self, sql, *params):
        """Send one statement that must return exactly one row."""
        connection = self.check()
        try:
            with connection.cursor() as cursor:
                cursor.execute(sql, params or None)
                rows = cursor.fetchmany(2)
        except DRIVER_ERRORS as error:
            raise self.failed(error) from error
        if len(rows) != 1:
            self.discard("ERROR")
            raise Refusal("HISTORY_UNKNOWN", "UNEXPECTED_ANSWER")
        return rows[0]

    def begin(self, sql):
        """Open a transaction.  A warning says that the backend had one open already.  It is not ours,
        and neither are its snapshot, its locks and its end."""
        connection = self.check()
        del connection.notices[:]
        self.send(sql)
        if self._warnings():
            self.discard("TRANSACTION_STATE")
            raise Refusal("TOPOLOGY_CHANGED", "FOREIGN_TRANSACTION")

    def wait(self, position, wait_ms):
        self.idle()
        budget = wait_budget(self._deadline, self._reserve, wait_ms)
        if budget is None:
            raise Refusal("TIMEOUT", "RESERVE")
        target = f"{position >> 32:X}/{position & 0xFFFFFFFF:X}"
        self._phase("wait_started", target=target, timeout_ms=budget)
        started = datetime.now(timezone.utc) if self._record_waits else None
        status, = self.send(contract_sql.WAIT_SQL, target, f"{budget}ms")
        if self._record_waits:
            self.waited = dict(started=started, ended=datetime.now(timezone.utc), status=status)
        return status

    def read(self, statement, parameters, isolation, accept):
        """One read-only transaction with one statement.  Its row stays in this process until the
        cycle has decided."""
        self.idle()
        self.begin(contract_sql.BEGIN_READ[isolation])
        try:
            self._phase("transaction_open", isolation=isolation)
            document, *columns = self.one(statement, *parameters)
            held = accept(document, columns)
            # A connection that is gone or another one has no transaction either.
            self.check()
            if not self.transaction_open():
                # The statement ran on its own, and nothing kept it from writing.
                raise Refusal("TOPOLOGY_CHANGED", "OUTSIDE_TRANSACTION")
            self.send(contract_sql.COMMIT_SQL)
        except Refusal:
            self.discard("TRANSACTION_STATE")
            raise
        self.idle()
        return held

    def transaction_open(self):
        """What the backend said in the message that ended its last answer."""
        return self._original.info.transaction_status == TRANSACTION_STATUS_INTRANS

    def commit(self):
        """Send COMMIT.  The caller has checked the connection just before."""
        connection = self._original
        try:
            del connection.notices[:]
            with connection.cursor() as cursor:
                cursor.execute(contract_sql.COMMIT_SQL)
                tag = cursor.statusmessage
        except DRIVER_ERRORS as error:
            raise self.failed(error) from error
        if tag == "COMMIT":
            # The deadline may end COMMIT's wait for a synchronous standby.  The transaction stays
            # committed, and its token is still taken within the grace.
            self._late = True
        return Acknowledgement(tag, self._warnings())

    def _warnings(self):
        """The SQLSTATE of each warning that came with the last statement, None for one without a
        readable code.  INFO arrives at every level of client_min_messages, with the code of a success."""
        matches = [WARNING_CODE.search(text) if self._codes else None for text in self._original.notices]
        codes = [match[1] if match else None for match in matches]
        return tuple(code for code in codes if code != "00000")

    @property
    def cancellable(self):
        """Whether a cancel at the deadline can still help: not once COMMIT is acknowledged."""
        return not self._late

    def reported(self):
        """libpq has read the reported parameter with COMMIT's ReadyForQuery.  It keeps the value until the
        connection is closed."""
        try:
            return self._original.get_parameter_status(token_report.PARAMETER)
        except DRIVER_ERRORS as error:
            raise Refusal("TOPOLOGY_CHANGED", "CONNECTION") from error

    def abandon(self):
        """Shut the socket down under a statement that does not return, whatever the server does."""
        self._spare.shutdown(socket.SHUT_RDWR)

    def discard(self, cause):
        """Close the connection for good.  Safe under a running watchdog: the duplicate stays open."""
        if self.cause is None:
            self.cause = cause
        self._close()

    def _close(self):
        """Close the connection in the process that opened it.  Closing it in a forked process would end
        the session of the other one."""
        if os.getpid() == self._process:
            self._original.close()

    def dispose(self):
        """The client is done with this connection and no watchdog looks at it any more."""
        try:
            self._close()
        finally:
            self._spare.close()
