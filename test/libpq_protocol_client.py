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
    candidates = []
    pg_config = os.environ.get("PG_CONFIG") or shutil.which("pg_config")
    if pg_config:
        libdir = subprocess.run([pg_config, "--libdir"], capture_output=True, text=True,
                                check=True).stdout.strip()
        candidates.append(os.path.join(libdir, "libpq.so.5"))
    candidates.append("libpq.so.5")
    found = ctypes.util.find_library("pq")
    if found:
        candidates.append(found)
    for candidate in candidates:
        try:
            return ctypes.CDLL(candidate)
        except OSError:
            continue
    raise SystemExit("ERROR libpq not found")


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


class Session:
    def __init__(self, dbname):
        self.conn = pq.PQconnectdb(("dbname=%s" % dbname).encode())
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


def fail(step, message):
    print("ERROR %s: %s" % (step, message))
    sys.exit(0)


def load(session):
    """Load the library with a simple-protocol statement, as lab/README.md requires."""
    session.simple("load", "SELECT txanchor.probe_version()")


def before_begin(session, text, clear):
    """An empty or comment-only unnamed statement with a declared inet parameter is
    still present when an extended BEGIN from a named statement runs."""
    load(session)
    session.parse("parse unnamed", "", text, [INETOID])
    if clear:
        session.simple("simple statement", "SELECT 1")
    session.parse("parse begin", "pl_named_begin", "BEGIN", [])
    session.execute_prepared("begin", "pl_named_begin", [])
    armed = session.extended("arm", "SELECT txanchor.arm($1)", ["pl-libpq-before-begin"])
    session.simple("rollback", "ROLLBACK")
    session.simple("deallocate", "DEALLOCATE pl_named_begin")
    return "arm=%s" % armed


def in_transaction(session):
    """Inside an armed transaction: Parse an empty statement with a declared inet
    parameter and Bind it with a value, which runs inet_in, then commit."""
    load(session)
    # Warm this new backend's caches first.  A cold catalogue lookup inside the
    # armed transaction can write WAL (page pruning, hint bits with checksums),
    # which would invalidate the capture for another reason and hide the gap
    # this case checks.
    session.simple("warm inet", "SELECT '192.0.2.1'::pg_catalog.inet")
    session.simple("warm table", "SELECT count(*) FROM txa_pl_libpq")
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('pl-libpq-in-transaction')")
    session.simple("insert", "INSERT INTO txa_pl_libpq VALUES (11, 'libpq-in-transaction')")
    session.parse("parse unnamed", "", "", [INETOID])
    session.execute_prepared("bind unnamed", "", ["192.0.2.1"])
    session.simple("commit", "COMMIT")
    token = session.simple("take", "SELECT txanchor.take_commit_token('pl-libpq-in-transaction')")
    if token is not None and token.split(":")[2:3] == ["exact"]:
        token = "EXACT"
    return "arm=%s take=%s" % (armed, token)


CASES = {
    "empty-before-begin": lambda s: before_begin(s, "", False),
    "comment-before-begin": lambda s: before_begin(s, "/* only a comment */", False),
    "empty-then-simple": lambda s: before_begin(s, "", True),
    "empty-in-transaction": in_transaction,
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
