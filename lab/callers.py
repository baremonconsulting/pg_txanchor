"""The two callers of the protected cycle, for the suites that run one case through both.

A caller writes one row for a request and reads it back under the dependency that the write
returned.  It also says what the writer holds for the request, in the form in which a read returns
it, so that an audit can compare the two without knowing the caller.  The session, its trace and the
cycle are the same for both callers."""

from threading import Lock

from application_fixture import APP_READER, APP_WRITER
from application_profile import ApplicationClient
from capture_oracle import query, require
from direct_fixture import PROBE_USER, READER_USER, TracedClient
from receipt_workload import WRITE_SQL


class _Caller:
    client = None

    def __init__(self, fixture, make=TracedClient, **options):
        self._fixture, self._make = fixture, make
        self.renew(**options)

    def renew(self, *, make=None, **options):
        """Take a new client with these options, after the threads of the old one have ended.  `make`
        is another class for this client alone."""
        require(self.client is None or self.client.close(), "the client's threads did not end")
        self.client = (make or self._make)(
            self._fixture.client.authority_file, user=self.user, reader_user=self.reader_user,
            passfile=self._passfile(), **options)


class ReceiptCaller(_Caller):
    """The controlled write into the extension's receipt table, and the read of the receipt."""

    name, table = "receipt", "txanchor.capture_receipts"
    user, reader_user = PROBE_USER, READER_USER

    def _passfile(self):
        return self._fixture.passfile

    # The observation point at which a read has its rows.
    snapshot = "snapshot"

    @staticmethod
    def key(request):
        """The name of the request's own row."""
        return request

    def capture(self, session, request, **options):
        return session.capture(request, f"op-{request}", **options)

    def capture_once(self, request, deadline):
        return self.client.capture_once(request, f"op-{request}", deadline=deadline)

    def write_as_other(self, connection, request):
        """What another client with the same login writes on a plain connection."""
        require(query(connection, WRITE_SQL, request, f"op-{request}", "other") == [("CAPTURED",)],
                "the other client did not write")

    @staticmethod
    def token(captured):
        return captured.token

    @staticmethod
    def lineage(captured):
        return captured.lineage

    def read(self, session, request, captured, **options):
        return session.protected_read(request, captured.token, lineage=captured.lineage, **options)

    @staticmethod
    def returned(result):
        """The value of a read as JSON keeps it."""
        return None if result.receipt is None else list(result.receipt)

    @staticmethod
    def forget(connection, request):
        """Remove the row of a request, as a privileged user."""
        query(connection, "DELETE FROM txanchor.capture_receipts WHERE request_id = %s", request)

    def effects(self, connection, request):
        """Each row that a node holds for the request, with the transaction that wrote it."""
        return [dict(value=[name, operation, int(xid)], xid=xid) for name, operation, xid in query(
            connection, "SELECT request_id, op_id, full_xid::text FROM txanchor.capture_receipts "
                        "WHERE request_id = %s", request)]


class ApplicationCaller(_Caller):
    """One inserted row of the application table, and the read of that row."""

    name, table = "application", "txa23.orders"
    user, reader_user = APP_WRITER, APP_READER
    snapshot = "application_snapshot"

    def __init__(self, *args, **options):
        self._keys, self._lock = {}, Lock()
        super().__init__(*args, **options)

    def _passfile(self):
        return self._fixture.app_passfile

    def renew(self, **options):
        super().renew(**options)
        self._application = ApplicationClient(self.client, self.client)

    def key(self, request):
        """The request's own row: no other request writes it, so its presence is the write's."""
        with self._lock:
            return self._keys.setdefault(request, len(self._keys) + 1)

    def _facade(self, session):
        return self._application.on(session)

    def capture(self, session, request, **options):
        key = self.key(request)
        return self._facade(session).capture(request, "insert", key, 1000 + key, **options)

    def capture_once(self, request, deadline):
        key = self.key(request)
        return self._application.capture_once(request, "insert", key, 1000 + key, deadline=deadline)

    def write_as_other(self, connection, request):
        key = self.key(request)
        query(connection, "INSERT INTO txa23.orders (id, value) VALUES (%s, %s)", key, 1000 + key)

    @staticmethod
    def token(captured):
        return captured.dependency and captured.dependency.token

    @staticmethod
    def lineage(captured):
        return captured.dependency and captured.dependency.lineage

    def read(self, session, request, captured, **options):
        return self._facade(session).read(captured.dependency, self.key(request), **options)

    @staticmethod
    def returned(result):
        return None if result.rows is None else [list(row) for row in result.rows]

    def forget(self, connection, request):
        query(connection, "DELETE FROM txa23.orders WHERE id = %s", self.key(request))

    def effects(self, connection, request):
        return [dict(value=[[key, value]], xid=xid) for key, value, xid in query(
            connection, "SELECT id, value, xmin::text FROM txa23.orders WHERE id = %s", self.key(request))]


CALLERS = {caller.name: caller for caller in (ReceiptCaller, ApplicationCaller)}


def write(caller, request, **options):
    """One write in a session of its own, which must return a dependency."""
    with caller.client.open(writer=True) as session:
        captured = caller.capture(session, request, **options)
    require(captured.outcome == "EXACT", f"capture {request} refused: {captured.outcome}")
    return captured
