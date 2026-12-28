"""Shared driver and independent WAL oracle for the disposable TXA-2 lab."""

import json
import os
import re
import threading
from contextlib import closing
from dataclasses import asdict, dataclass
from pathlib import Path

import psycopg2

import negotiation
import token_report
from lineage import (
    HistoryError, TokenError, ancestry_digest, history_bytes, parse_exact_token, parse_history,
    parse_lsn as lsn, wal_commit_time_us,
)


EXACT = "EXACT"
NO_TOKEN = "UNAVAILABLE:NO_TOKEN"
XID_SQL = "SELECT pg_catalog.pg_current_xact_id_if_assigned()"
FLUSH_SQL = "SELECT pg_catalog.pg_current_wal_flush_lsn()"
INSERT_SQL = "SELECT pg_catalog.pg_current_wal_insert_lsn()"
LOW_XID = (1 << 32) - 1
WAL_SHORT_HEADER = 24
WAL_LONG_HEADER = 40


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def need_oracle(condition, detail):
    require(condition, f"BLOCKED: {detail}")


def query(conn, sql, *params):
    with conn.cursor() as cursor:
        cursor.execute(sql, params or None)
        return cursor.fetchall() if cursor.description else cursor.rowcount


def settle_catalogs(conn):
    # Fixture DDL leaves dead catalogue tuples and unset visibility hints.
    # Settle the catalogues used during admission before isolated writes.
    query(conn, """
        VACUUM (DISABLE_PAGE_SKIPPING) pg_catalog.pg_depend, pg_catalog.pg_proc,
            pg_catalog.pg_extension, pg_catalog.pg_index, pg_catalog.pg_class,
            pg_catalog.pg_attribute, pg_catalog.pg_constraint, pg_catalog.pg_trigger,
            pg_catalog.pg_inherits
    """)


def value(conn, sql, *params):
    [(result,)] = query(conn, sql, *params)
    return result


def xid(conn):
    top = value(conn, XID_SQL)
    return int(top) if top is not None else None


def lsn_text(number):
    return f"{number >> 32:X}/{number & LOW_XID:X}"


def insert_record_end(insert_lsn, page_size, segment_size):
    """Convert an observed insert pointer to the corresponding record end."""
    pointer = lsn(insert_lsn)
    offset = pointer % page_size
    header = WAL_LONG_HEADER if pointer % segment_size < page_size else WAL_SHORT_HEADER
    # On the qualified PG19 x86-64 layout, XLogBytePosToRecPtr skips
    # the next page header at a record boundary.  XLogBytePosToEndRecPtr
    # leaves the end before that header.  Both denote the same record boundary.
    if offset == header:
        return lsn_text(pointer - offset)
    return insert_lsn


def connect(port, database, app="txa2-oracle", **options):
    conn = psycopg2.connect(host="127.0.0.1", port=port, dbname=database,
                            connect_timeout=5, application_name=app,
                            options="-c statement_timeout=60s", **options)
    conn.autocommit = True
    return closing(conn)


@dataclass
class Attempt:
    case: str
    request: str
    operation: str
    pid: int
    want: str
    receipt: bool | None
    record: str | None
    top: int | None = None
    arm: str | None = None
    write: str | None = None
    flush: str | None = None
    token: str | None = None
    second: str | None = None
    note: str | None = None


@dataclass
class ReportAttempt(Attempt):
    """An attempt armed with report delivery, with the reported value."""
    reported: str | None = None


class Evidence:
    def __init__(self, path):
        self.path = Path(path)
        self.lock = threading.Lock()

    def save(self, name, data):
        with self.lock, (self.path / f"{name}.jsonl").open("a") as out:
            out.write(json.dumps(data, sort_keys=True) + "\n")

    def status(self, case, **fields):
        self.save("cases", dict(case=case, result="PASS", **fields))


class Lab:
    def __init__(self, evidence, data_dir, port, database, fsync=True):
        self.evidence = evidence
        self.port = port
        self.database = database
        self.run_id = evidence.path.name
        self.data_dir = Path(data_dir).resolve()
        with self.connect() as control:
            settings, = query(control, """
                SELECT current_setting('data_directory'), version(),
                       current_setting('server_version_num')::int,
                       current_setting('port')::int, pg_is_in_recovery(),
                       current_setting('fsync'), current_setting('wal_level'),
                       current_setting('synchronous_commit'),
                       pg_size_bytes(current_setting('wal_segment_size')),
                       current_setting('wal_block_size')::int,
                       (pg_control_system()).system_identifier,
                       (SELECT oid FROM pg_database WHERE datname=current_database()),
                       (SELECT extversion FROM pg_extension WHERE extname='pg_txanchor'),
                       current_setting('max_prepared_transactions')::int
                """)
            (actual_dir, self.version, version_number, actual_port, recovery, actual_fsync,
             wal_level, sync, self.segment_size, self.page_size, system, self.db_oid,
             extension, prepared) = settings
            require(Path(actual_dir).resolve() == self.data_dir and actual_port == self.port,
                    f"wrong lab server: {settings}")
            require(not recovery and version_number == 190000 and
                    extension in {"0.4.0", "0.5.0", "0.6.0", "0.7.0"} and
                    actual_fsync == ("on" if fsync else "off") and wal_level == "replica",
                    f"unexpected lab settings: {settings}")
            query(control, "CREATE EXTENSION IF NOT EXISTS pg_walinspect WITH SCHEMA public")
        with self.connect("txa2-identify-system", replication="database") as replication:
            repl_system, tli, repl_lsn, repl_db = query(replication, "IDENTIFY_SYSTEM")[0]
        require(int(repl_system) == system and repl_db == self.database, "IDENTIFY_SYSTEM mismatch")
        self.system = system
        self.timeline = tli
        self.evidence.save("writer", dict(
            version=self.version, system=system, timeline=tli, identify_lsn=repl_lsn,
            database=self.database, database_oid=self.db_oid, data_dir=str(self.data_dir),
            port=self.port, fsync=actual_fsync, synchronous_commit=sync, wal_level=wal_level,
            wal_page_size=self.page_size, wal_segment_size=self.segment_size,
            max_prepared_transactions=prepared, extension=extension))

    def connect(self, app="txa2-oracle", **options):
        return connect(self.port, self.database, app, **options)

    @staticmethod
    def warm(conn):
        result = value(conn, "SELECT txanchor.probe_version()")
        require(result == "pg_txanchor/0.4.0 pg19-exact-capture-probe", result)

    def attempt(self, conn, case, suffix, want=EXACT, receipt=True, record="COMMIT"):
        request = f"{self.run_id}-{suffix}"
        require(len(request) <= 64, f"request ID exceeds probe limit: {request}")
        return Attempt(case, request, f"op-{request}", conn.get_backend_pid(), want, receipt, record)

    def check_step(self, attempt, actual, expected):
        if actual != expected:
            self.evidence.save("failed-attempts", asdict(attempt))
            raise RuntimeError(f"{attempt.case} {attempt.request}: expected {expected}, saw {actual}")

    def begin(self, conn, attempt, sql="BEGIN", expect="ARMED"):
        query(conn, sql)
        attempt.arm = value(conn, "SELECT txanchor.arm(%s)", attempt.request)
        self.check_step(attempt, attempt.arm, expect)

    def write(self, conn, attempt, payload="logged-dml", expect="CAPTURED"):
        attempt.write = value(conn, "SELECT txanchor.capture_write(%s, %s, %s)",
                              attempt.request, attempt.operation, payload)
        self.check_step(attempt, attempt.write, expect)

    def take(self, conn, observer, attempt, request=None):
        # The independent session samples local flush after COMMIT and before
        # this connection sends the token retrieval statement.
        attempt.flush = value(observer, FLUSH_SQL)
        attempt.token = value(conn, "SELECT txanchor.take_commit_token(%s)",
                              request or attempt.request)
        attempt.second = value(conn, "SELECT txanchor.take_commit_token(%s)", attempt.request)
        self.evidence.save("attempts", asdict(attempt))

    def negotiate(self, conn):
        """Rule 1 of report delivery, before the first use on a connection."""
        result = negotiation.parse(query(conn, negotiation.NEGOTIATE_SQL)[0])
        require(token_report.report_supported(result.capabilities, "report" in result.privileges),
                f"report delivery not offered: {sorted(result.capabilities)} {sorted(result.privileges)}")

    def positive_report(self, conn, observer, case, suffix, savepoints=0, payload="logged-dml"):
        """One eligible transaction armed with report delivery.  The outcome
        arrives as the reported parameter with COMMIT's ReadyForQuery; the
        client accepts it only for its own sequence number and request ID,
        compared as strings.  take afterwards finds nothing."""
        a = ReportAttempt(**asdict(self.attempt(conn, case, suffix)))
        query(conn, "BEGIN")
        a.arm = value(conn, token_report.ARM_SQL, a.request)
        sequence = token_report.armed_sequence(a.arm)
        if sequence is None:
            self.check_step(a, a.arm, "ARMED:<seq>")
        for i in range(savepoints):
            query(conn, f"SAVEPOINT txa_{i}")
        self.write(conn, a, payload)
        a.top = xid(conn)
        for i in reversed(range(savepoints)):
            query(conn, f"RELEASE SAVEPOINT txa_{i}")
        query(conn, "COMMIT")
        # The independent session samples local flush after COMMIT's
        # ReadyForQuery, which carried the value.
        a.flush = value(observer, FLUSH_SQL)
        a.reported = conn.get_parameter_status(token_report.PARAMETER)
        a.token = token_report.reported_outcome(a.reported, sequence, a.request)
        a.second = value(conn, "SELECT txanchor.take_commit_token(%s)", a.request)
        self.evidence.save("attempts", asdict(a))
        if a.token is None:
            self.check_step(a, a.reported, f"R1:{sequence}:{a.request}:<outcome>")
        return a

    def positive(self, conn, observer, case, suffix, savepoints=0, payload="logged-dml"):
        a = self.attempt(conn, case, suffix)
        self.begin(conn, a)
        for i in range(savepoints):
            query(conn, f"SAVEPOINT txa_{i}")
        self.write(conn, a, payload)
        a.top = xid(conn)
        for i in reversed(range(savepoints)):
            query(conn, f"RELEASE SAVEPOINT txa_{i}")
        query(conn, "COMMIT")
        self.take(conn, observer, a)
        return a

    @staticmethod
    def records(control, start, end):
        try:
            return query(control, """
                SELECT start_lsn, end_lsn, xid::text::bigint, resource_manager,
                       record_type, record_length, description, block_ref
                FROM public.pg_get_wal_records_info(%s, %s)
                WHERE resource_manager IN ('Transaction', 'Heap2')
                """, start, end)
        except psycopg2.Error as error:
            raise RuntimeError(f"BLOCKED: pg_walinspect failed for {start} through {end}") from error

    def verify(self, control, attempts, start, end, extra_no_xid_records=None, *, insert_bounds=None):
        need_oracle(lsn(end) >= lsn(start), f"flush before WAL interval: {start} through {end}")
        wal = self.records(control, start, end) if lsn(end) > lsn(start) else []
        xact = {}
        for record in wal:
            if record[3] == "Transaction":
                # COMMIT PREPARED is emitted by a separate transaction. Its
                # header XID is 0 and xact_desc prints the prepared XID first.
                record_xid = record[2]
                if record[4] == "COMMIT_PREPARED":
                    match = re.match(r"^([0-9]+): ", record[6])
                    need_oracle(match is not None, f"unreadable prepared XID in {record}")
                    record_xid = int(match[1])
                xact.setdefault(record_xid, []).append(record)

        receipts = {
            req: (op, int(top)) for req, op, top in query(control, """
                SELECT request_id, op_id, full_xid
                FROM txanchor.capture_receipts WHERE request_id = ANY(%s)
                """, list({a.request for a in attempts if a.receipt is not None}))
        }
        history = None
        if any(a.want == EXACT for a in attempts):
            try:
                raw = history_bytes(self.data_dir / "pg_wal", self.timeline)
                history = parse_history(self.timeline, raw)
            except HistoryError as error:
                raise RuntimeError(f"BLOCKED: writer history for timeline {self.timeline}") from error
        digest = ancestry_digest(history.forks) if history is not None else None
        seen_ends = set()
        for a in attempts:
            records = xact.get(a.top & LOW_XID, []) if a.top is not None else []
            matches = [r for r in records if r[4] in ("COMMIT", "COMMIT_PREPARED", "ABORT")]
            rec, = matches if len(matches) == 1 else [None]
            receipt = receipts.get(a.request)
            observed = dict(case=a.case, request=a.request, system=self.system,
                            database_oid=self.db_oid, timeline=self.timeline,
                            top=a.top, commit=rec, transaction_records=records,
                            observed_receipt=receipt, scan_start=start, scan_end=end,
                            flush_before_take=a.flush, token=a.token, expected=a.want)
            if insert_bounds is not None:
                observed["insert_bounds"] = insert_bounds
            if a.want == EXACT:
                need_oracle(rec is not None and rec[4] == "COMMIT" and a.top is not None and
                            isinstance(rec[6], str),
                            f"{a.case} {a.request} is missing the top-level COMMIT")
                try:
                    commit_time = wal_commit_time_us(rec[6])
                except ValueError as error:
                    raise RuntimeError(f"BLOCKED: unreadable WAL COMMIT time for {a.request}") from error
                observed.update(writer_history=history.forks, ancestry_digest=digest,
                                commit_time_us=commit_time)
            self.evidence.save("oracle", observed)
            self.check_step(a, a.second, NO_TOKEN)
            if a.want != EXACT:
                self.check_step(a, a.token, a.want)
            if a.record is not None:
                need_oracle(rec is not None,
                            f"{a.case} {a.request} has {len(matches)} transaction records for XID {a.top}")
                self.check_step(a, rec[4], a.record)
            else:
                require(not matches, f"{a.case}: unexpected XID records {matches}")
            if a.receipt is True:
                self.check_step(a, receipt, (a.operation, a.top))
            elif a.receipt is False:
                self.check_step(a, receipt, None)
            if a.want != EXACT:
                continue
            try:
                anchor = parse_exact_token(a.token)
            except TokenError as error:
                raise RuntimeError(f"BLOCKED: {a.case} {a.request} expected a v2 anchor") from error
            self.check_step(a, (anchor.system, anchor.database, anchor.timeline, anchor.xid, anchor.request),
                            (self.system, self.db_oid, self.timeline, a.top, a.request))
            actual = (anchor.start, anchor.end, anchor.commit_time_us, anchor.ancestry)
            independent = (lsn(rec[0]), lsn(rec[1]), commit_time, digest)
            need_oracle(actual == independent,
                        f"{a.case} {a.request} v2 fields {actual} differ from WAL and history {independent}")
            require(lsn(a.flush) >= lsn(rec[1]), f"{a.case}: COMMIT not independently flushed: {a}")
            require(lsn(rec[1]) not in seen_ends, f"{a.case}: duplicate COMMIT end {rec[1]}")
            seen_ends.add(lsn(rec[1]))

        if extra_no_xid_records is not None:
            extra_no_xid_records(wal)
        return wal


def main_lab(evidence):
    return Lab(evidence, Path(os.environ["LAB_ROOT"]) / "primary",
               int(os.environ["PRIMARY_PORT"]), "txanchor_lab")
