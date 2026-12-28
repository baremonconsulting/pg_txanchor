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


def decided(result):
    """What every audit keeps of a result besides its outcome: the reason, the outcome of the cycle
    before the workload looked at its rows, and what the result says about its deadline and its
    write."""
    envelope = result.envelope
    return dict(reason=envelope.reason, core=envelope.core, in_time=envelope.in_time, binding=envelope.binding,
                state=envelope.state, warnings=list(envelope.warnings))


class _Caller:
    client = None

    def __init__(self, fixture, make=TracedClient, **options):
        self._fixture, self._make = fixture, make
        self.renew(**options)

    def renew(self, **options):
        """Take a new client with these options, after the threads of the old one have ended."""
        require(self.client is None or self.client.close(), "the client's threads did not end")
        self.client = self._make(self._fixture.client.authority_file, user=self.user, reader_user=self.reader_user,
                                 passfile=self._passfile(), **options)


class ReceiptCaller(_Caller):
    """The controlled write into the extension's receipt table, and the read of the receipt."""

    name, table = "receipt", "txanchor.capture_receipts"
    user, reader_user = PROBE_USER, READER_USER

    def _passfile(self):
        return self._fixture.passfile

    def capture(self, session, request, **options):
        return session.capture(request, f"op-{request}", **options)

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

    def effects(self, connection, request):
        """Each row that a node holds for the request, with the transaction that wrote it."""
        return [dict(value=[name, operation, int(xid)], xid=xid) for name, operation, xid in query(
            connection, "SELECT request_id, op_id, full_xid::text FROM txanchor.capture_receipts "
                        "WHERE request_id = %s", request)]


class ApplicationCaller(_Caller):
    """One inserted row of the application table, and the read of that row."""

    name, table = "application", "txa23.orders"
    user, reader_user = APP_WRITER, APP_READER

    def __init__(self, *args, **options):
        self._keys, self._lock = {}, Lock()
        super().__init__(*args, **options)

    def _passfile(self):
        return self._fixture.app_passfile

    def renew(self, **options):
        super().renew(unbound_tokens=False, **options)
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
