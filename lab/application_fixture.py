"""Private direct TLS fixture and independent write observations for TXA-23, for either caller."""

import os
import re
import secrets
import time
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from threading import Lock

from application_profile import ApplicationCapture, ApplicationClient, ApplicationRead, _Dependency
from capture_dml import HEAP_EFFECTS, TUPLE_ID, wal_blocks
from capture_oracle import INSERT_SQL, LOW_XID, lsn, lsn_text, need_oracle, query, require, settle_catalogs, value
from direct_authority import AuthorityFile
from direct_fixture import ProtocolFixture, TracedClient, recorded
from lineage import parse_exact_token
from record_verification import VERIFIED, record_verified

APP_WRITER = "txa23_writer"
APP_READER = "txa23_reader"


class ApplicationFixture(ProtocolFixture):
    # The relation that a write of this fixture's client changes.
    relation = "txa23.orders"

    def __init__(self, path, evidence, port, *, barrier=False):
        super().__init__(path, evidence, port, barrier=barrier)
        self.app_passwords = {APP_WRITER: secrets.token_hex(24), APP_READER: secrets.token_hex(24)}
        self.app_passfile = self.path / "application.passfile"
        with os.fdopen(os.open(self.app_passfile, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600),
                       "w", encoding="ascii") as stream:
            for role, password in self.app_passwords.items():
                stream.write(f"*:*:*:{role}:{password}\n")
        authority = AuthorityFile(self.document, operator_uid=os.getuid())
        clients = [TracedClient(authority, user=role, passfile=self.app_passfile)
                   for role in (APP_WRITER, APP_READER)]
        self.app_client = ApplicationClient(*clients)
        self.writes = []
        self.writes_lock = Lock()

    def secrets(self):
        return [*super().secrets(), *self.app_passwords.values()]

    def start(self, node):
        auth = node.data / "pg_hba.conf"
        previous = auth.read_text()
        rules = "".join(f"hostssl all {role} 127.0.0.1/32 scram-sha-256\n"
                        f"hostnossl all {role} 127.0.0.1/32 reject\n"
                        for role in (APP_WRITER, APP_READER))
        if rules not in previous:
            auth.write_text(rules + previous)
        super().start(node)

    def init_writer(self, name):
        node = super().init_writer(name)
        with node.connection() as conn:
            for role, password in self.app_passwords.items():
                query(conn, f"CREATE ROLE {role} LOGIN PASSWORD %s", password)
            query(conn, "CREATE SCHEMA txa23")
            query(conn, "CREATE TABLE txa23.orders (id integer PRIMARY KEY, value integer NOT NULL)")
            query(conn, f"GRANT USAGE ON SCHEMA txa23, txanchor TO {APP_WRITER}, {APP_READER}")
            query(conn, f"GRANT SELECT, INSERT, UPDATE, DELETE ON txa23.orders TO {APP_WRITER}")
            query(conn, f"GRANT SELECT ON txa23.orders TO {APP_READER}")
            query(conn, f"""
                GRANT EXECUTE ON FUNCTION txanchor.capabilities(), txanchor.negotiate(), txanchor.validate(text)
                TO {APP_WRITER}, {APP_READER}
            """)
            query(conn, f"""
                GRANT EXECUTE ON FUNCTION txanchor.probe_version(), txanchor.arm(text),
                    txanchor.take_commit_token(text) TO {APP_WRITER}
            """)
            rows = query(conn, """
                SELECT rolname, rolsuper, pg_catalog.pg_has_role(oid, 'pg_read_all_stats', 'MEMBER'),
                       pg_catalog.has_any_column_privilege(oid, 'txanchor.capture_receipts', 'SELECT'),
                       pg_catalog.has_function_privilege(oid, 'txanchor.capture_write(text,text,text)', 'EXECUTE'),
                       pg_catalog.has_function_privilege(oid, 'txanchor.validate(text)', 'EXECUTE'),
                       pg_catalog.has_function_privilege(oid, 'txanchor.capabilities()', 'EXECUTE'),
                       pg_catalog.has_function_privilege(oid, 'txanchor.arm(text)', 'EXECUTE'),
                       pg_catalog.has_function_privilege(oid, 'txanchor.take_commit_token(text)', 'EXECUTE'),
                       pg_catalog.has_table_privilege(oid, 'txa23.orders', 'SELECT'),
                       pg_catalog.has_table_privilege(oid, 'txa23.orders', 'INSERT'),
                       pg_catalog.has_table_privilege(oid, 'txa23.orders', 'UPDATE'),
                       pg_catalog.has_table_privilege(oid, 'txa23.orders', 'DELETE')
                FROM pg_catalog.pg_roles WHERE rolname IN (%s, %s) ORDER BY rolname
            """, APP_WRITER, APP_READER)
            need_oracle(rows == [
                (APP_READER, False, False, False, False, True, True, False, False, True, False, False, False),
                (APP_WRITER, False, False, False, False, True, True, True, True, True, True, True, True),
            ],
                        "application roles must be isolated from receipt and privileged observations")
            self.evidence.save("app-roles", dict(roles=rows))
            settle_catalogs(conn)
        return node

    @staticmethod
    def row(connection, key):
        return query(connection, "SELECT id, value FROM txa23.orders WHERE id = %s", key)

    @staticmethod
    def returned(observer, request, events):
        """The row that the write returned to its client, with its place in the heap."""
        found = [event["row"] for event in events if event["phase"] == "application_write"]
        require(len(found) == 1, f"BLOCKED: {request}: missing application write observation")
        return found[0]

    def capture_app(self, writer, request, operation, key, amount=None, *, handler=None):
        # The privileged observer is independent of the client that holds the
        # write lease. It records the actual committed application effect and
        # decodes the transaction and heap WAL from the isolated writer.
        begun_ns = time.monotonic_ns()
        with writer.connection() as observer:
            before = self.row(observer, key)
            start = value(observer, INSERT_SQL)
            relation = value(observer, "SELECT pg_relation_filenode(%s)", self.relation)
            with self.app_client.open(writer=True) as session:
                require(session._session._endpoint.label == writer.name, "application write opened the wrong writer")
                session._session.handler = handler
                result = session.capture(request, operation, key, amount)
                events = session._session.trace
                backend = session._session._identity[2]
            captured_ns = time.monotonic_ns()
            require(result.outcome == "EXACT", f"application capture {request}: {result.outcome}")
            anchor = parse_exact_token(result.dependency.token)
            after = self.row(observer, key)
            record = record_verified(observer, anchor)
            need_oracle(record.outcome == VERIFIED, f"{request}: genuine COMMIT record not verified")
            returned = self.returned(observer, request, events)
            require(TUPLE_ID.fullmatch(returned[2]) is not None, f"{request}: malformed heap tuple identity")
            heap = []
            for begin, end, owner, kind, block, description in wal_blocks(
                    observer, start, lsn_text(anchor.end), relation):
                if owner != (anchor.xid & LOW_XID):
                    continue
                effect = HEAP_EFFECTS.get(kind.split("+")[0])
                if effect is None:
                    continue
                marker = "new_off" if effect == "update" else "off"
                offset = re.search(rf"\b{marker}: ([0-9]+)", description)
                need_oracle(offset is not None, f"{request}: missing heap tuple offset")
                heap.append(dict(operation=effect, ctid=f"({block},{offset[1]})", start=lsn(begin),
                                 end=lsn(end), xid=owner))
            need_oracle(len(heap) == 1 and heap[0]["operation"] == operation and
                        heap[0]["ctid"] == returned[2] and heap[0]["end"] <= anchor.start,
                        f"{request}: independent heap WAL evidence disagrees")
            origin = self.authority(writer, [])
            item = dict(request=request, token=result.dependency.token, key=key, operation=operation,
                        value=amount, before=before, after=after, returned=returned,
                        relation=relation, writer=writer.name, backend=backend, origin=asdict(origin.history),
                        system=origin.system, database=origin.database, commit=asdict(record), heap=heap,
                        begun_ns=begun_ns, captured_ns=captured_ns, trace=events, **recorded(result))
        with self.writes_lock:
            item["observed_ns"] = time.monotonic_ns()
            self.writes.append(item)
            self.evidence.save("app-writes", item)
        return result.dependency

    def prior_writes(self, key, token):
        with self.writes_lock:
            return (time.monotonic_ns(),
                    [row.copy() for row in self.writes if row["key"] == key or row["token"] == token])


class ReceiptRows:
    """The receipt client behind the operations of the application client.

    The row of a request is its receipt: the key is the request identifier and the value the operation
    identifier.  A suite can then run one plan through either client and keep the same evidence."""

    def __init__(self, client):
        self._reader, self._issuer = client, object()

    @contextmanager
    def open(self, label=None, *, writer=False):
        with self._reader.open(label, writer=writer) as session:
            yield _ReceiptSession(session, self._issuer)


class _ReceiptSession:
    def __init__(self, session, issuer):
        self._session, self._issuer = session, issuer

    def capture(self, request, operation, key, value=None):
        require(operation == "insert" and key == request, "the receipt client writes the receipt of its request")
        done = self._session.capture(request, value)
        dependency = _Dependency(done.token, self._issuer, done.lineage) if done.outcome == "EXACT" else None
        return ApplicationCapture(done.outcome, dependency, done.reason, done.state, done.expired, done.envelope)

    def read(self, dependency, key, *, isolation, wait_ms):
        done = self._session.protected_read(key, dependency.token, lineage=dependency.lineage, isolation=isolation,
                                            wait_ms=wait_ms)
        return ApplicationRead(done.outcome, None if done.receipt is None else (tuple(done.receipt),),
                               done.envelope.authority, done.envelope.validity, done.reason, done.envelope)


class ReceiptFixture(ApplicationFixture):
    relation = "txanchor.capture_receipts"

    def __init__(self, *args, **options):
        super().__init__(*args, **options)
        self.app_client = ReceiptRows(self.client)

    @staticmethod
    def row(connection, key):
        """The receipt of a request, with the transaction that wrote it."""
        return [(request, operation, int(xid)) for request, operation, xid in query(
            connection, "SELECT request_id, op_id, full_xid::text FROM txanchor.capture_receipts "
                        "WHERE request_id = %s", key)]

    @staticmethod
    def returned(observer, request, events):
        """The call that writes a receipt returns no row: the observer names its place in the heap."""
        return query(observer, "SELECT request_id, op_id, ctid::text FROM txanchor.capture_receipts "
                               "WHERE request_id = %s", request)[0]
