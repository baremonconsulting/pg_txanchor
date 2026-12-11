#!/usr/bin/env python3
"""libpq-level protocol cases for test/sql/pg_txanchor_pipeline.sql.

psql cannot declare parameter types in a Parse message, so these cases call
libpq through ctypes.  PQprepare declares a parameter type for an empty or
comment-only statement.  PostgreSQL 19.0 stores that declaration without parse
analysis, so no parser hook sees the Parse, and a Bind of the statement still
runs the input function of the declared type.

Usage: libpq_protocol_client.py DBNAME CASE.  The connection uses the usual
libpq environment (PGHOST, PGPORT, PGUSER).  The script prints one result line
and exits 0; an unexpected server response is printed as an ERROR line.
"""
import ctypes
import ctypes.util
import os
import shutil
import subprocess
import sys

INETOID = 869
OK_STATUSES = {"PGRES_COMMAND_OK", "PGRES_TUPLES_OK", "PGRES_EMPTY_QUERY"}


def load_libpq():
    """Prefer the libpq of the server build under test (PG_CONFIG, then pg_config on PATH)."""
    candidates = []
    pg_config = os.environ.get("PG_CONFIG") or shutil.which("pg_config")
    if pg_config:
        try:
            libdir = subprocess.run([pg_config, "--libdir"], capture_output=True, text=True,
                                    check=True).stdout.strip()
            candidates += [os.path.join(libdir, "libpq.so.5"), os.path.join(libdir, "libpq.so")]
        except (OSError, subprocess.CalledProcessError):
            pass
    candidates.append("libpq.so.5")
    found = ctypes.util.find_library("pq")
    if found:
        candidates.append(found)
    for candidate in candidates:
        try:
            return ctypes.CDLL(candidate)
        except OSError:
            continue
    print("ERROR libpq not found")
    sys.exit(0)


pq = load_libpq()
Oid = ctypes.c_uint
CharPP = ctypes.POINTER(ctypes.c_char_p)
pq.PQconnectdb.restype = ctypes.c_void_p
pq.PQconnectdb.argtypes = [ctypes.c_char_p]
pq.PQstatus.restype = ctypes.c_int
pq.PQstatus.argtypes = [ctypes.c_void_p]
pq.PQerrorMessage.restype = ctypes.c_char_p
pq.PQerrorMessage.argtypes = [ctypes.c_void_p]
pq.PQfinish.argtypes = [ctypes.c_void_p]
pq.PQexec.restype = ctypes.c_void_p
pq.PQexec.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
pq.PQprepare.restype = ctypes.c_void_p
pq.PQprepare.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_int,
                         ctypes.POINTER(Oid)]
pq.PQexecPrepared.restype = ctypes.c_void_p
pq.PQexecPrepared.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int, CharPP,
                              ctypes.POINTER(ctypes.c_int), ctypes.POINTER(ctypes.c_int),
                              ctypes.c_int]
pq.PQexecParams.restype = ctypes.c_void_p
pq.PQexecParams.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int, ctypes.POINTER(Oid),
                            CharPP, ctypes.POINTER(ctypes.c_int), ctypes.POINTER(ctypes.c_int),
                            ctypes.c_int]
pq.PQresultStatus.restype = ctypes.c_int
pq.PQresultStatus.argtypes = [ctypes.c_void_p]
pq.PQresStatus.restype = ctypes.c_char_p
pq.PQresStatus.argtypes = [ctypes.c_int]
pq.PQresultErrorMessage.restype = ctypes.c_char_p
pq.PQresultErrorMessage.argtypes = [ctypes.c_void_p]
pq.PQntuples.restype = ctypes.c_int
pq.PQntuples.argtypes = [ctypes.c_void_p]
pq.PQgetvalue.restype = ctypes.c_char_p
pq.PQgetvalue.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_int]
pq.PQclear.argtypes = [ctypes.c_void_p]
pq.PQenterPipelineMode.restype = ctypes.c_int
pq.PQenterPipelineMode.argtypes = [ctypes.c_void_p]
pq.PQexitPipelineMode.restype = ctypes.c_int
pq.PQexitPipelineMode.argtypes = [ctypes.c_void_p]
pq.PQpipelineSync.restype = ctypes.c_int
pq.PQpipelineSync.argtypes = [ctypes.c_void_p]
pq.PQsendPrepare.restype = ctypes.c_int
pq.PQsendPrepare.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_int,
                             ctypes.POINTER(Oid)]
pq.PQsendQueryPrepared.restype = ctypes.c_int
pq.PQsendQueryPrepared.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int, CharPP,
                                   ctypes.POINTER(ctypes.c_int), ctypes.POINTER(ctypes.c_int),
                                   ctypes.c_int]
pq.PQsendQueryParams.restype = ctypes.c_int
pq.PQsendQueryParams.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int, ctypes.POINTER(Oid),
                                 CharPP, ctypes.POINTER(ctypes.c_int), ctypes.POINTER(ctypes.c_int),
                                 ctypes.c_int]
pq.PQgetResult.restype = ctypes.c_void_p
pq.PQgetResult.argtypes = [ctypes.c_void_p]
pq.PQsendFlushRequest.restype = ctypes.c_int
pq.PQsendFlushRequest.argtypes = [ctypes.c_void_p]
pq.PQflush.restype = ctypes.c_int
pq.PQflush.argtypes = [ctypes.c_void_p]


def conninfo_value(value):
    return "'%s'" % value.replace("\\", "\\\\").replace("'", "\\'")


class Session:
    def __init__(self, dbname):
        self.conn = pq.PQconnectdb(("dbname=%s" % conninfo_value(dbname)).encode())
        if not self.conn or pq.PQstatus(self.conn) != 0:
            fail("connect", pq.PQerrorMessage(self.conn).decode(errors="replace"))

    def finish(self):
        pq.PQfinish(self.conn)

    def check(self, step, res):
        status = pq.PQresStatus(pq.PQresultStatus(res)).decode()
        if status not in OK_STATUSES:
            message = pq.PQresultErrorMessage(res).decode(errors="replace").strip()
            pq.PQclear(res)
            fail(step, "%s %s" % (status, message))
        value = None
        if status == "PGRES_TUPLES_OK" and pq.PQntuples(res) == 1:
            value = pq.PQgetvalue(res, 0, 0).decode()
        pq.PQclear(res)
        return value

    def simple(self, step, sql):
        return self.check(step, pq.PQexec(self.conn, sql.encode()))

    def parse(self, step, name, sql, types):
        array = (Oid * len(types))(*types) if types else None
        return self.check(step, pq.PQprepare(self.conn, name.encode(), sql.encode(),
                                             len(types), array))

    def execute_prepared(self, step, name, values):
        array = (ctypes.c_char_p * len(values))(*[v.encode() for v in values]) if values else None
        return self.check(step, pq.PQexecPrepared(self.conn, name.encode(), len(values), array,
                                                  None, None, 0))

    def extended(self, step, sql, values):
        array = (ctypes.c_char_p * len(values))(*[v.encode() for v in values]) if values else None
        return self.check(step, pq.PQexecParams(self.conn, sql.encode(), len(values), None, array,
                                                None, None, 0))

    def pipeline(self, step, sends):
        """Send the calls in one pipeline segment with a single Sync at the end and
        return the value of each result in order."""
        if pq.PQenterPipelineMode(self.conn) != 1:
            fail(step, "cannot enter pipeline mode")
        for send in sends:
            if send(self.conn) != 1:
                fail(step, pq.PQerrorMessage(self.conn).decode(errors="replace").strip())
        if pq.PQpipelineSync(self.conn) != 1:
            fail(step, "pipeline sync failed")
        values, separators = [], 0
        while True:
            res = pq.PQgetResult(self.conn)
            if not res:
                # A NULL ends the results of one query; more than one per query means trouble.
                separators += 1
                if separators > len(sends) + 1:
                    fail(step, "pipeline ended without a sync result")
                continue
            if pq.PQresStatus(pq.PQresultStatus(res)).decode() == "PGRES_PIPELINE_SYNC":
                pq.PQclear(res)
                break
            values.append(self.check(step, res))
        if pq.PQexitPipelineMode(self.conn) != 1:
            fail(step, "cannot exit pipeline mode")
        return values

    def unsynced(self, step, sends):
        """Send the calls in pipeline mode with a flush request instead of a Sync,
        read their results and leave pipeline mode.  The server keeps the implicit
        transaction of these messages open, so the next message joins it."""
        if pq.PQenterPipelineMode(self.conn) != 1:
            fail(step, "cannot enter pipeline mode")
        for send in sends:
            if send(self.conn) != 1:
                fail(step, pq.PQerrorMessage(self.conn).decode(errors="replace").strip())
        if pq.PQsendFlushRequest(self.conn) != 1 or pq.PQflush(self.conn) != 0:
            fail(step, "flush request failed")
        values = []
        for _ in sends:
            res = pq.PQgetResult(self.conn)
            if not res:
                fail(step, "a query returned no result")
            values.append(self.check(step, res))
            extra = pq.PQgetResult(self.conn)
            if extra:
                fail(step, "more than one result for a query: " + self.check(step, extra))
        if pq.PQexitPipelineMode(self.conn) != 1:
            fail(step, "cannot exit pipeline mode: " +
                 pq.PQerrorMessage(self.conn).decode(errors="replace").strip())
        return values


def send_parse(name, sql, types):
    array = (Oid * len(types))(*types) if types else None
    return lambda conn: pq.PQsendPrepare(conn, name.encode(), sql.encode(), len(types), array)


def send_prepared(name, values=()):
    array = (ctypes.c_char_p * len(values))(*[v.encode() for v in values]) if values else None
    return lambda conn: pq.PQsendQueryPrepared(conn, name.encode(), len(values), array, None,
                                               None, 0)


def send_params(sql, values):
    array = (ctypes.c_char_p * len(values))(*[v.encode() for v in values])
    return lambda conn: pq.PQsendQueryParams(conn, sql.encode(), len(values), None, array, None,
                                             None, 0)


def fail(step, message):
    print("ERROR %s: %s" % (step, message))
    sys.exit(0)


def load(session):
    """Load the library with a simple-protocol statement, as lab/README.md requires."""
    session.simple("load", "SELECT txanchor.probe_version()")


def before_begin(session, text, types, clear=False, first=None):
    """An empty or comment-only unnamed statement is still present when an extended
    BEGIN from a named statement runs.  first replaces the simple-protocol load: None
    loads first, "parse" makes the empty Parse the connection's first message (for a
    server with pg_txanchor in shared_preload_libraries), "simple" runs SELECT 1 first."""
    if first is None:
        load(session)
    elif first == "simple":
        session.simple("first statement", "SELECT 1")
    if first != "simple":
        session.parse("parse unnamed", "", text, types)
    if clear:
        session.simple("simple statement", "SELECT 1")
    session.parse("parse begin", "pl_named_begin", "BEGIN", [])
    session.execute_prepared("begin", "pl_named_begin", [])
    armed = session.extended("arm", "SELECT txanchor.arm($1)", ["pl-libpq-before-begin"])
    session.simple("rollback", "ROLLBACK")
    session.simple("deallocate", "DEALLOCATE pl_named_begin")
    return "arm=%s" % armed


def in_pipeline(session):
    """The empty Parse, the named BEGIN and arm in one pipeline segment without a Sync
    between them: the check runs after every message, not at a Sync."""
    load(session)
    values = session.pipeline("pipeline", [
        send_parse("", "", [INETOID]),
        send_parse("pl_pipeline_begin", "BEGIN", []),
        send_prepared("pl_pipeline_begin"),
        send_params("SELECT txanchor.arm($1)", ["pl-libpq-pipeline"]),
    ])
    session.simple("rollback", "ROLLBACK")
    session.simple("deallocate", "DEALLOCATE pl_pipeline_begin")
    return "arm=%s" % values[-1]


def in_transaction(session, row, statement):
    """Inside an armed transaction: Parse an empty statement with a declared inet
    parameter and Bind it with a value, which runs inet_in, then commit.  With
    statement None the transaction has no such Parse; this control must stay exact."""
    load(session)
    # Warm this new backend's caches first.  A cold catalogue lookup inside the
    # armed transaction can write WAL (page pruning, hint bits with checksums),
    # which would invalidate the capture for another reason and hide the gap
    # this case checks.
    session.simple("warm inet", "SELECT '192.0.2.1'::pg_catalog.inet")
    session.simple("warm table", "SELECT count(*) FROM txa_pl_libpq")
    request = "pl-libpq-in-transaction-%d" % row
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("insert", "INSERT INTO txa_pl_libpq VALUES (%d, '%s')" % (row, request))
    if statement is not None:
        session.parse("parse empty", statement, "", [INETOID])
        session.execute_prepared("bind empty", statement, ["192.0.2.1"])
    session.simple("commit", "COMMIT")
    token = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    if token is not None and token.split(":")[2:3] == ["exact"]:
        token = "EXACT"
    return "arm=%s take=%s" % (armed, token)


NEXTVAL = "SELECT pg_catalog.nextval('txa_pl_seq')"
EMPTY_BOUND = [send_parse("", "", [INETOID]), send_prepared("", ["192.0.2.1"])]


def before_simple_begin(session, sends, warm, sync=False, first=None):
    """TXA-30: extended-protocol messages read with a flush request leave their
    transaction open, and a simple-protocol BEGIN that follows joins it.  With sync
    the messages end with a Sync instead (control).  first="parse" skips the load
    and the warm-up, so that these messages are the connection's first (for a
    server with pg_txanchor in shared_preload_libraries)."""
    request = "pl-libpq-before-simple-begin"
    if first is None:
        load(session)
        # Warm this new backend's caches, so that no cold catalogue lookup writes
        # WAL before arm and refuses it for another reason.
        session.simple("warm", warm)
    if sync:
        session.pipeline("before begin", sends)
    else:
        session.unsynced("before begin", sends)
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "arm=%s take=%s" % (armed, taken)


def before_named_begin(session):
    """TXA-30: nextval, a BEGIN from a named statement and arm in one pipeline
    segment without a Sync between them."""
    request = "pl-libpq-before-named-begin"
    load(session)
    session.simple("warm", NEXTVAL)
    session.parse("parse begin", "pl_named_begin", "BEGIN", [])
    values = session.pipeline("pipeline", [
        send_params(NEXTVAL, []),
        send_prepared("pl_named_begin"),
        send_params("SELECT txanchor.arm($1)", [request]),
    ])
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    session.simple("deallocate", "DEALLOCATE pl_named_begin")
    return "arm=%s take=%s" % (values[-1], taken)


def take_then_begin(session):
    """TXA-30: COMMIT and take of one armed transaction, then BEGIN and arm of the
    next, in one pipeline segment.  take runs before BEGIN in the transaction that
    BEGIN turns into a block, so the second arm must refuse."""
    first, second = "pl-libpq-take-first", "pl-libpq-after-take"
    load(session)
    # Warm this new backend's caches first, as in in_transaction.
    session.simple("warm table", "SELECT count(*) FROM txa_pl_libpq")
    armed = session.pipeline("first begin", [
        send_params("BEGIN", []),
        send_params("SELECT txanchor.arm($1)", [first]),
    ])[-1]
    session.pipeline("first insert", [
        send_params("INSERT INTO txa_pl_libpq VALUES ($1, $2)", ["20", first]),
    ])
    values = session.pipeline("take and begin", [
        send_params("COMMIT", []),
        send_params("SELECT txanchor.take_commit_token($1)", [first]),
        send_params("BEGIN", []),
        send_params("SELECT txanchor.arm($1)", [second]),
    ])
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % second)
    token = values[1]
    if token is not None and token.split(":")[2:3] == ["exact"]:
        token = "EXACT"
    return "first=%s,%s next=%s,%s" % (armed, token, values[-1], taken)


def parse_before_named_begin(session):
    """TXA-30: a Parse of a later statement, without its Bind, ahead of a BEGIN from
    a named statement in one pipeline segment.  Parse analysis runs in the
    transaction that BEGIN turns into a block."""
    request = "pl-libpq-parse-before-begin"
    load(session)
    session.parse("parse begin", "pl_named_begin", "BEGIN", [])
    values = session.pipeline("pipeline", [
        send_parse("pl_later", "SELECT 1", []),
        send_prepared("pl_named_begin"),
        send_params("SELECT txanchor.arm($1)", [request]),
    ])
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    session.simple("deallocate later", "DEALLOCATE pl_later")
    session.simple("deallocate begin", "DEALLOCATE pl_named_begin")
    return "arm=%s take=%s" % (values[-1], taken)


CASES = {
    "empty-before-begin": lambda s: before_begin(s, "", [INETOID]),
    "comment-before-begin": lambda s: before_begin(s, "/* only a comment */", [INETOID]),
    "empty-no-parameter-before-begin": lambda s: before_begin(s, "", []),
    "empty-then-simple": lambda s: before_begin(s, "", [INETOID], clear=True),
    "empty-in-pipeline": in_pipeline,
    "control-in-transaction": lambda s: in_transaction(s, 10, None),
    "empty-in-transaction": lambda s: in_transaction(s, 11, ""),
    "named-empty-in-transaction": lambda s: in_transaction(s, 12, "pl_named_empty"),
    # For a one-off check on a server with pg_txanchor in shared_preload_libraries.
    "preload-empty-first": lambda s: before_begin(s, "", [INETOID], first="parse"),
    "preload-simple-first": lambda s: before_begin(s, "", [INETOID], first="simple"),
    "nextval-before-simple-begin": lambda s: before_simple_begin(s, [send_params(NEXTVAL, [])],
                                                                 NEXTVAL),
    "empty-before-simple-begin": lambda s: before_simple_begin(
        s, EMPTY_BOUND, "SELECT '192.0.2.1'::pg_catalog.inet"),
    "synced-before-simple-begin": lambda s: before_simple_begin(s, [send_params(NEXTVAL, [])],
                                                                NEXTVAL, sync=True),
    "nextval-before-named-begin": before_named_begin,
    "take-then-begin": take_then_begin,
    "parse-before-named-begin": parse_before_named_begin,
    # For a one-off check on a server with pg_txanchor in shared_preload_libraries.
    "preload-empty-before-simple-begin": lambda s: before_simple_begin(s, EMPTY_BOUND, None,
                                                                       first="parse"),
}


def main():
    if len(sys.argv) != 3 or sys.argv[2] not in CASES:
        raise SystemExit("usage: libpq_protocol_client.py DBNAME {%s}" % ",".join(CASES))
    session = Session(sys.argv[1])
    try:
        print(CASES[sys.argv[2]](session))
    finally:
        session.finish()


if __name__ == "__main__":
    main()
