#!/usr/bin/env python3
"""libpq-level protocol cases for test/sql/pg_txanchor_pipeline.sql.

psql cannot declare parameter types in a Parse message, so these cases call
libpq through ctypes.  PQprepare declares a parameter type for an empty or
comment-only statement.  PostgreSQL 19.0 stores that declaration without parse
analysis, so no parser hook sees the Parse, and a Bind of the statement still
runs the input function of the declared type.

The fastpath cases call functions with FunctionCall messages through PQfn and
the large-object functions.  libpq refuses PQfn in pipeline mode and cannot
execute a named portal, so the one sequence it cannot express writes protocol
messages to the connection's own socket between libpq calls.

Usage: libpq_protocol_client.py DBNAME CASE.  The connection uses the usual
libpq environment (PGHOST, PGPORT, PGUSER).  The script prints one result line
and exits 0; an unexpected server response is printed as an ERROR line.
"""
import ctypes
import ctypes.util
import json
import os
import select
import shutil
import struct
import subprocess
import sys
import time

INETOID = 869
INT4OID = 23
TEXTOID = 25
VARCHAROID = 1043
INV_READ = 0x00040000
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
pq.PQresultErrorField.restype = ctypes.c_char_p
pq.PQresultErrorField.argtypes = [ctypes.c_void_p, ctypes.c_int]
pq.PQtransactionStatus.restype = ctypes.c_int
pq.PQtransactionStatus.argtypes = [ctypes.c_void_p]
pq.PQntuples.restype = ctypes.c_int
pq.PQntuples.argtypes = [ctypes.c_void_p]
pq.PQnfields.restype = ctypes.c_int
pq.PQnfields.argtypes = [ctypes.c_void_p]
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
pq.PQsendClosePrepared.restype = ctypes.c_int
pq.PQsendClosePrepared.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
pq.PQsendQueryParams.restype = ctypes.c_int
pq.PQsendQueryParams.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int, ctypes.POINTER(Oid),
                                 CharPP, ctypes.POINTER(ctypes.c_int), ctypes.POINTER(ctypes.c_int),
                                 ctypes.c_int]
pq.PQgetResult.restype = ctypes.c_void_p
pq.PQgetResult.argtypes = [ctypes.c_void_p]
pq.PQsendQuery.restype = ctypes.c_int
pq.PQsendQuery.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
pq.PQsendFlushRequest.restype = ctypes.c_int
pq.PQsendFlushRequest.argtypes = [ctypes.c_void_p]
pq.PQflush.restype = ctypes.c_int
pq.PQflush.argtypes = [ctypes.c_void_p]
pq.PQsocket.restype = ctypes.c_int
pq.PQsocket.argtypes = [ctypes.c_void_p]


class PQArgValue(ctypes.Union):
    _fields_ = [("ptr", ctypes.POINTER(ctypes.c_int)), ("integer", ctypes.c_int)]


class PQArgBlock(ctypes.Structure):
    _fields_ = [("len", ctypes.c_int), ("isint", ctypes.c_int), ("u", PQArgValue)]


pq.PQfn.restype = ctypes.c_void_p
pq.PQfn.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.POINTER(ctypes.c_int),
                    ctypes.POINTER(ctypes.c_int), ctypes.c_int, ctypes.POINTER(PQArgBlock),
                    ctypes.c_int]
pq.lo_open.restype = ctypes.c_int
pq.lo_open.argtypes = [ctypes.c_void_p, Oid, ctypes.c_int]
pq.lo_read.restype = ctypes.c_int
pq.lo_read.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_size_t]
pq.lo_close.restype = ctypes.c_int
pq.lo_close.argtypes = [ctypes.c_void_p, ctypes.c_int]
pq.PQparameterStatus.restype = ctypes.c_char_p
pq.PQparameterStatus.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
PQnoticeProcessor = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_char_p)
pq.PQsetNoticeProcessor.restype = ctypes.c_void_p
pq.PQsetNoticeProcessor.argtypes = [ctypes.c_void_p, PQnoticeProcessor, ctypes.c_void_p]


def conninfo_value(value):
    return "'%s'" % value.replace("\\", "\\\\").replace("'", "\\'")


class Session:
    def __init__(self, dbname, options=""):
        self.conn = pq.PQconnectdb(("dbname=%s %s" % (conninfo_value(dbname),
                                                      options)).encode())
        if not self.conn or pq.PQstatus(self.conn) != 0:
            fail("connect", pq.PQerrorMessage(self.conn).decode(errors="replace"))

    def finish(self):
        pq.PQfinish(self.conn)

    def parameter(self, name):
        """The value of a reported parameter as libpq last received it, or None if
        the server never reported it on this connection."""
        value = pq.PQparameterStatus(self.conn, name.encode())
        return None if value is None else value.decode()

    def collect_notices(self):
        """Keep the server's notices and warnings, in order, in self.notices."""
        self.notices = []

        def keep(_arg, message):
            self.notices.append(message.decode(errors="replace").strip())

        self.notice_processor = PQnoticeProcessor(keep)
        pq.PQsetNoticeProcessor(self.conn, self.notice_processor, None)

    def rows(self, step, sql):
        """The first column of every row of a simple-protocol query."""
        res = pq.PQexec(self.conn, sql.encode())
        status = pq.PQresStatus(pq.PQresultStatus(res)).decode()
        if status != "PGRES_TUPLES_OK":
            message = pq.PQresultErrorMessage(res).decode(errors="replace").strip()
            pq.PQclear(res)
            fail(step, "%s %s" % (status, message))
        values = [pq.PQgetvalue(res, i, 0).decode() for i in range(pq.PQntuples(res))]
        pq.PQclear(res)
        return values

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

    def fastpath(self, step, function, args=(), room=256):
        """Call a function with a FunctionCall message through PQfn.  An int
        argument is sent as a 4-byte integer and a str as text.  Return the
        result bytes, or None for a null result.  The result must fit into
        room bytes."""
        res, out, size = self.function_call(function, args, room)
        self.check(step, res)
        return out.raw[:size.value] if size.value >= 0 else None

    def fastpath_error(self, step, function, args=()):
        """Call a function through PQfn like fastpath, expecting an error; return
        the first line of the error."""
        return self.error_line(step, self.function_call(function, args)[0])

    def function_call(self, function, args, room=256):
        blocks = (PQArgBlock * max(len(args), 1))()
        keep = []
        for block, arg in zip(blocks, args):
            if isinstance(arg, int):
                block.len, block.isint, block.u.integer = 4, 1, arg
            else:
                data = arg.encode()
                keep.append(ctypes.create_string_buffer(data, len(data)))
                block.len, block.isint = len(data), 0
                block.u.ptr = ctypes.cast(keep[-1], ctypes.POINTER(ctypes.c_int))
        # PQfn copies the whole result into this buffer, so the caller gives the
        # room that the longest result of its function needs.
        out = ctypes.create_string_buffer(room)
        size = ctypes.c_int(0)
        res = pq.PQfn(self.conn, function, ctypes.cast(out, ctypes.POINTER(ctypes.c_int)),
                      ctypes.byref(size), 0, blocks, len(args))
        return res, out, size

    def error(self, step, sql):
        """Run a simple-protocol statement that must fail; return the first line
        of the error."""
        return self.error_line(step, pq.PQexec(self.conn, sql.encode()))

    def error_line(self, step, res):
        status = pq.PQresStatus(pq.PQresultStatus(res)).decode()
        message = pq.PQresultErrorMessage(res).decode(errors="replace").strip()
        pq.PQclear(res)
        if status != "PGRES_FATAL_ERROR":
            fail(step, "expected an error, got " + status)
        return message.splitlines()[0]

    def row(self, step, sql):
        """Every column of the one row of a simple-protocol query."""
        res = pq.PQexec(self.conn, sql.encode())
        status = pq.PQresStatus(pq.PQresultStatus(res)).decode()
        if status != "PGRES_TUPLES_OK" or pq.PQntuples(res) != 1:
            message = pq.PQresultErrorMessage(res).decode(errors="replace").strip()
            pq.PQclear(res)
            fail(step, "%s %s" % (status, message))
        values = [pq.PQgetvalue(res, 0, i).decode() for i in range(pq.PQnfields(res))]
        pq.PQclear(res)
        return values

    def oid(self, step, regprocedure):
        """The OID of a function, looked up by a simple-protocol statement."""
        return int(self.simple(step, "SELECT '%s'::pg_catalog.regprocedure::pg_catalog.oid"
                               % regprocedure))

    def lo_read_all(self, step, loid):
        """Open a large object for reading, read it and close it through libpq's
        large-object functions, which send FunctionCall messages."""
        fd = pq.lo_open(self.conn, loid, INV_READ)
        if fd < 0:
            fail(step, pq.PQerrorMessage(self.conn).decode(errors="replace").strip())
        buf = ctypes.create_string_buffer(64)
        count = pq.lo_read(self.conn, fd, buf, 64)
        if count < 0 or pq.lo_close(self.conn, fd) != 0:
            fail(step, pq.PQerrorMessage(self.conn).decode(errors="replace").strip())
        return buf.raw[:count].decode()

    def parse(self, step, name, sql, types):
        array = (Oid * len(types))(*types) if types else None
        return self.check(step, pq.PQprepare(self.conn, name.encode(), sql.encode(),
                                             len(types), array))

    def execute_prepared(self, step, name, values):
        array = (ctypes.c_char_p * len(values))(*[v.encode() for v in values]) if values else None
        return self.check(step, pq.PQexecPrepared(self.conn, name.encode(), len(values), array,
                                                  None, None, 0))

    def extended(self, step, sql, values, types=None):
        array = (ctypes.c_char_p * len(values))(*[v.encode() for v in values]) if values else None
        oids = (Oid * len(types))(*types) if types else None
        return self.check(step, pq.PQexecParams(self.conn, sql.encode(), len(values), oids, array,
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


def send_close(name):
    return lambda conn: pq.PQsendClosePrepared(conn, name.encode())


def send_params(sql, values):
    array = (ctypes.c_char_p * len(values))(*[v.encode() for v in values])
    return lambda conn: pq.PQsendQueryParams(conn, sql.encode(), len(values), None, array, None,
                                             None, 0)


class RawProtocol:
    """Protocol messages written to a libpq connection's socket between libpq
    calls, for a sequence that libpq cannot send.  The connection must use no
    TLS or GSS encryption.  Each exchange reads the server's messages up to the
    response to its last message, so libpq finds the connection idle again."""

    def __init__(self, session):
        self.fd = pq.PQsocket(session.conn)
        self.pending = b""
        # A list here collects the body of every notice that receive skips.
        self.notices = None

    def send(self, step, *messages):
        data = b"".join(messages)
        while data:
            if not select.select([], [self.fd], [], 30)[1]:
                fail(step, "the connection does not accept data")
            data = data[os.write(self.fd, data):]

    def receive(self, step, errors=False):
        """The next message other than a notice or a parameter status.  An
        ErrorResponse fails the step unless errors is true."""
        while True:
            if len(self.pending) >= 5:
                size = struct.unpack("!I", self.pending[1:5])[0]
                if len(self.pending) >= 1 + size:
                    kind, body = self.pending[:1], self.pending[5:1 + size]
                    self.pending = self.pending[1 + size:]
                    if kind == b"E" and not errors:
                        fail(step, " ".join(field[1:].decode(errors="replace")
                                            for field in body.split(b"\0")
                                            if field[:1] in (b"S", b"M")))
                    if kind == b"N" and self.notices is not None:
                        self.notices.append(body)
                    if kind not in (b"N", b"S"):
                        return kind, body
                    continue
            if not select.select([self.fd], [], [], 30)[0]:
                fail(step, "no response")
            chunk = os.read(self.fd, 65536)
            if not chunk:
                fail(step, "the server closed the connection")
            self.pending += chunk

    def until_error(self, step, last):
        """Read up to an ErrorResponse, then up to a message of type last."""
        while self.receive(step, errors=True)[0] != b"E":
            pass
        self.until(step, last)

    def until(self, step, last):
        """Read up to a message of type last; return the first column of each row."""
        values = []
        while True:
            kind, body = self.receive(step)
            if kind == b"D":
                size = struct.unpack("!i", body[2:6])[0]
                values.append(None if size < 0 else body[6:6 + size].decode())
            if kind == last:
                return values


def raw_message(kind, body=b""):
    return kind + struct.pack("!I", len(body) + 4) + body


def raw_parse(sql, parameters):
    """Parse into the unnamed statement, with parameter types left to the server."""
    return raw_message(b"P", b"\0" + sql.encode() + b"\0" + struct.pack("!H", parameters) +
                       b"\0\0\0\0" * parameters)


def raw_parse_named(name, sql, types):
    """Parse into a named statement with the given parameter type OIDs."""
    body = name.encode() + b"\0" + sql.encode() + b"\0" + struct.pack("!H", len(types))
    for oid in types:
        body += struct.pack("!I", oid)
    return raw_message(b"P", body)


def raw_bind(values, statement="", portal=""):
    """Bind a statement, by default the unnamed one, to a portal, by default the unnamed
    one, all values and results as text."""
    body = portal.encode() + b"\0" + statement.encode() + b"\0" + struct.pack("!HH", 0,
                                                                              len(values))
    for value in values:
        body += struct.pack("!i", len(value)) + value
    return raw_message(b"B", body + struct.pack("!H", 0))


def raw_close_portal(portal):
    return raw_message(b"C", b"P" + portal.encode() + b"\0")


def raw_close_statement(statement):
    return raw_message(b"C", b"S" + statement.encode() + b"\0")


def raw_describe_statement(statement):
    return raw_message(b"D", b"S" + statement.encode() + b"\0")


def raw_execute(portal):
    return raw_message(b"E", portal.encode() + b"\0" + struct.pack("!i", 0))


def raw_function_call(function, args):
    """A FunctionCall message with binary arguments and a binary result."""
    body = struct.pack("!IHHH", function, 1, 1, len(args))
    for arg in args:
        body += struct.pack("!i", len(arg)) + arg
    return raw_message(b"F", body + struct.pack("!H", 1))


RAW_SYNC = raw_message(b"S")
RAW_FLUSH = raw_message(b"H")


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
    a named statement in one pipeline segment.  The Parse ends in the transaction
    that BEGIN turns into a block, where the statement it saves counts."""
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


def domain_bind_before_begin(session, sync=False, inet=False):
    """TXA-8: a Bind runs the input functions of its parameters before any hook,
    and the CHECK of a domain parameter can take an advisory lock there.  A named
    empty statement with such a parameter, which a simple-protocol statement no
    longer counts as unproved, is bound and closed, and BEGIN and arm follow in
    one pipeline segment.  With sync, a Sync ends the transaction of the Bind
    first (control).  TXA-33: with inet the parameter is an inet, whose input
    function reaches no hook and reports no function execution; the Bind still
    counts as an effect before arm."""
    kind = "inet" if inet else "domain"
    request = "pl-libpq-%s-bind%s" % (kind, "-synced" if sync else "")
    load(session)
    if inet:
        parameter_type, value = INETOID, "192.0.2.1"
        warm = "SELECT '192.0.2.1'::pg_catalog.inet"
    else:
        parameter_type, value = int(session.simple(
            "domain oid", "SELECT 'txa_pl_lock_d'::pg_catalog.regtype::pg_catalog.oid")), "32"
        warm = "SELECT '32'::txa_pl_lock_d"
    # Warm this new backend's caches, so that no cold catalogue lookup writes
    # WAL before arm and refuses it for another reason.
    session.simple("warm", warm)
    statement = "pl_%s_empty" % kind
    session.parse("parse empty", statement, "", [parameter_type])
    session.simple("simple statement", "SELECT 1")
    bind = [send_prepared(statement, [value]), send_close(statement)]
    begin = [send_params("BEGIN", []), send_params("SELECT txanchor.arm($1)", [request])]
    if sync:
        session.pipeline("bind and close", bind)
        values = session.pipeline("begin", begin)
    else:
        values = session.pipeline("bind, close and begin", bind + begin)
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "arm=%s take=%s" % (values[-1], taken)


def bind_before_first_hook(session, sync=False):
    """TXA-33, for a server with pg_txanchor in shared_preload_libraries: the
    connection's first messages Parse a named empty statement with an inet
    parameter, bind it into a named portal and close the statement; no hook sees
    them.  A simple-protocol BEGIN joins their transaction.  The first message end
    that the library observes classifies every portal, and the Bind of the inet
    parameter counts as an effect before arm.  With sync a Sync ends that
    transaction first and drops the portal (control)."""
    request = "pl-libpq-first-bind%s" % ("-synced" if sync else "")
    raw = RawProtocol(session)
    raw.send("bind", raw_parse_named("pl_first_empty", "", [INETOID]),
             raw_bind([b"192.0.2.1"], "pl_first_empty", "pl_first_portal"),
             raw_close_statement("pl_first_empty"), RAW_SYNC if sync else RAW_FLUSH)
    raw.until("bind", b"Z" if sync else b"3")
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "arm=%s take=%s" % (armed, taken)


def generic_bind_before_arm(session):
    """TXA-33: a Bind that reuses a generic plan plans nothing and, for a DML
    statement, starts no executor.  Bound without an Execute between a
    simple-protocol BEGIN and arm, it counts as a statement before arm.  libpq
    cannot send a Bind without an Execute, so the messages go to the connection's
    socket directly."""
    request = "pl-libpq-generic-bind"
    load(session)
    session.simple("generic plans", "SET plan_cache_mode = force_generic_plan")
    session.parse("parse delete", "pl_generic_delete",
                  "DELETE FROM txa_pl_libpq WHERE id = $1", [])
    # Build the generic plan in a transaction of its own; it deletes nothing.
    session.execute_prepared("plan delete", "pl_generic_delete", ["-1"])
    # Warm this new backend's caches, so that no cold catalogue lookup writes
    # WAL before arm and refuses it for another reason.
    session.simple("warm table", "SELECT count(*) FROM txa_pl_libpq")
    session.simple("begin", "BEGIN")
    raw = RawProtocol(session)
    raw.send("bind delete", raw_bind([b"-1"], "pl_generic_delete"), raw_close_portal(""),
             RAW_SYNC)
    raw.until("bind delete", b"Z")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    session.simple("deallocate", "DEALLOCATE pl_generic_delete")
    return "arm=%s take=%s" % (armed, taken)


def utility_bind_before_begin(session, sync=False):
    """TXA-33: a Bind of a utility statement runs nothing until its Execute and
    reaches no hook.  A named SET is bound without an Execute and its portal is
    closed ahead of an extended BEGIN and arm in one pipeline segment; the Bind
    still counts as a statement before BEGIN.  With sync a Sync ends the
    transaction of the Bind first (control).  libpq cannot send a Bind without
    an Execute, so those messages go to the connection's socket directly."""
    request = "pl-libpq-utility-bind%s" % ("-synced" if sync else "")
    load(session)
    session.parse("parse set", "pl_utility_set", "SET application_name = 'pl-utility'", [])
    session.simple("simple statement", "SELECT 1")
    raw = RawProtocol(session)
    raw.send("bind set", raw_bind([], "pl_utility_set"), raw_close_portal(""),
             RAW_SYNC if sync else RAW_FLUSH)
    raw.until("bind set", b"Z" if sync else b"3")
    raw.send("begin and arm", raw_parse("BEGIN", 0), raw_bind([]), raw_execute(""),
             raw_parse("SELECT txanchor.arm($1)", 1), raw_bind([request.encode()]),
             raw_execute(""), RAW_SYNC)
    armed = raw.until("begin and arm", b"Z")[-1]
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    session.simple("deallocate", "DEALLOCATE pl_utility_set")
    return "arm=%s take=%s" % (armed, taken)


def describe_before_begin(session, stale, in_block=False):
    """A Describe of a prepared statement whose plan an
    invalidation made stale analyses the statement again, and no hook of the
    extension sees that analysis.  A Describe of a named SELECT precedes an
    extended BEGIN and arm in one pipeline segment, so the analysis runs in the
    transaction that BEGIN turns into a block; with in_block it follows the
    BEGIN.  Only built-in code runs for it here, and arm qualifies as after the
    Describe of a valid statement (control).  With debug_print_parse every
    analysis logs its parse tree, so the notices before the Describe's answer
    show whether it analysed the statement again.  libpq cannot send a Describe
    in such a segment without a Sync, so those messages go to the connection's
    socket directly, and so do the ROLLBACK and the RESET after them, whose log
    messages libpq would print."""
    request = "pl-libpq-describe-%s%s" % ("stale" if stale else "valid",
                                          "-in-block" if in_block else "")
    load(session)
    session.simple("create table", "CREATE TABLE txa_pl_describe (id integer)")
    session.parse("parse statement", "pl_describe_stmt", "SELECT id FROM txa_pl_describe", [])
    session.simple("between", "ALTER TABLE txa_pl_describe ADD COLUMN extra integer"
                   if stale else "SELECT 1")
    session.simple("log parse trees", "SET debug_print_parse = on")
    session.simple("send log messages", "SET client_min_messages = log")
    raw = RawProtocol(session)
    begin = [raw_parse("BEGIN", 0), raw_bind([]), raw_execute("")]
    raw.send("describe", *((begin if in_block else []) +
                           [raw_describe_statement("pl_describe_stmt"), RAW_FLUSH]))
    if in_block:
        raw.until("begin", b"C")
    raw.notices = []
    raw.until("describe", b"T")
    analysed = any(b"parse tree" in notice for notice in raw.notices)
    raw.notices = None
    raw.send("begin and arm", *(([] if in_block else begin) +
                                [raw_parse("SELECT txanchor.arm($1)", 1),
                                 raw_bind([request.encode()]), raw_execute(""), RAW_SYNC]))
    armed = raw.until("begin and arm", b"Z")[-1]
    for step, sql in (("rollback", b"ROLLBACK"),
                      ("end log messages", b"RESET client_min_messages")):
        raw.send(step, raw_message(b"Q", sql + b"\0"))
        raw.until(step, b"Z")
    session.simple("deallocate", "DEALLOCATE pl_describe_stmt")
    session.simple("drop table", "DROP TABLE txa_pl_describe")
    return "arm=%s analysed=%s" % (armed, "yes" if analysed else "no")


def rounds(verdicts):
    """Consecutive equal verdicts as verdict*count, separated by commas."""
    runs = []
    for verdict in verdicts:
        if runs and runs[-1][0] == verdict:
            runs[-1][1] += 1
        else:
            runs.append([verdict, 1])
    return ",".join("%s*%d" % (verdict, count) for verdict, count in runs)


def warm_capture(session, request):
    """One whole capture with text parameters, so that no cold catalogue lookup of
    this new backend writes WAL in a later armed transaction."""
    session.simple("warm begin", "BEGIN")
    session.simple("warm arm", "SELECT txanchor.arm('%s')" % request)
    session.extended("warm write", "SELECT txanchor.capture_write($1, $2, $3)",
                     [request, "op", "payload"])
    session.simple("warm commit", "COMMIT")
    session.simple("warm take", "SELECT txanchor.take_commit_token('%s')" % request)


def typed_parameter_arm(session, types):
    """arm through a named statement whose parameter has the
    declared types, in seven transactions.  The plan cache plans the first five
    executions for their values and then reuses a generic plan.  A varchar
    parameter reaches arm(text) through a relabel, which a custom plan folds into
    a text constant and a generic plan keeps; as before TXA-33 the call counts as
    another statement with either plan.  A text or untyped parameter qualifies
    with either plan (controls)."""
    load(session)
    session.parse("parse arm", "pl_typed_arm", "SELECT txanchor.arm($1)", types)
    verdicts = []
    for i in range(1, 8):
        request = "pl-libpq-typed-%s-%d" % (types[0] if types else "none", i)
        session.simple("begin", "BEGIN")
        verdicts.append(session.execute_prepared("arm", "pl_typed_arm", [request]))
        session.simple("rollback", "ROLLBACK")
        session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    session.simple("deallocate", "DEALLOCATE pl_typed_arm")
    return "arm=%s" % rounds(verdicts)


def varchar_unnamed(session, call):
    """arm, capture_write or take through the unnamed
    statement with varchar parameters, which a custom plan folds into text
    constants.  As before TXA-33 the call counts as another statement: arm is
    refused, the capture is unsupported, and take finds no token, because the
    call consumed the result of the transaction before it."""
    request = "pl-libpq-varchar-%s" % call
    load(session)
    warm_capture(session, request + "-warm")
    session.simple("begin", "BEGIN")
    if call == "arm":
        session.parse("parse arm", "", "SELECT txanchor.arm($1)", [VARCHAROID])
        armed = session.execute_prepared("arm", "", [request])
        session.simple("rollback", "ROLLBACK")
        taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
        return "arm=%s take=%s" % (armed, taken)
    session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    if call == "write":
        session.parse("parse write", "", "SELECT txanchor.capture_write($1, $2, $3)",
                      [VARCHAROID] * 3)
        written = session.execute_prepared("write", "", [request, "op", "payload"])
        session.simple("commit", "COMMIT")
        taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
        return "write=%s take=%s" % (written, exact(taken))
    session.extended("write", "SELECT txanchor.capture_write($1, $2, $3)",
                     [request, "op", "payload"])
    session.simple("commit", "COMMIT")
    # A Parse with a Sync of its own would end a transaction before take, and
    # with it the result, so take is parsed and executed in one transaction.
    return "take=%s" % exact(session.extended("take", "SELECT txanchor.take_commit_token($1)",
                                              [request], [VARCHAROID]))


def utility_bind_before_arm(session, statement, bind=True, setup=None, teardown=None):
    """PostgreSQL analyses EXPLAIN, DECLARE, CREATE TABLE AS
    and CALL at their Parse, which can run the input function of a typed
    literal, and their Bind runs nothing until an Execute.  Such an unnamed
    statement, parsed and bound without an Execute between a simple-protocol
    BEGIN and arm, counts as a statement before arm.  Parsed and never bound, it
    leaves arm unproved (control); a SET, which needs no analysis, bound without
    an Execute counts nowhere (control).  libpq cannot send a Bind without an
    Execute, so those messages go to the connection's socket directly."""
    request = "pl-libpq-utility-%s%s" % (statement.split()[0].lower(),
                                         "" if bind else "-unbound")
    load(session)
    if setup:
        session.simple("setup", setup)
    session.simple("warm", "SELECT '1'::pg_catalog.int4")
    session.simple("begin", "BEGIN")
    raw = RawProtocol(session)
    raw.send("parse utility", raw_parse(statement, 0),
             *([raw_bind([]), raw_close_portal("")] if bind else []), RAW_SYNC)
    raw.until("parse utility", b"Z")
    armed = session.extended("arm", "SELECT txanchor.arm($1)", [request])
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    if teardown:
        session.simple("teardown", teardown)
    return "arm=%s take=%s" % (armed, taken)


def named_utility_stale_bind(session):
    """The Bind of a named EXPLAIN whose plan an
    invalidation made stale analyses the statement again.  Bound without an
    Execute between a simple-protocol BEGIN and arm, it counts as a statement
    before arm."""
    request = "pl-libpq-utility-named-stale"
    load(session)
    session.simple("create table", "CREATE TABLE txa_pl_utility (id integer)")
    session.parse("parse explain", "pl_utility_explain",
                  "EXPLAIN SELECT id FROM txa_pl_utility", [])
    session.simple("invalidate", "ALTER TABLE txa_pl_utility ADD COLUMN extra integer")
    session.simple("warm", "SELECT count(*) FROM txa_pl_utility")
    session.simple("begin", "BEGIN")
    raw = RawProtocol(session)
    raw.send("bind explain", raw_bind([], "pl_utility_explain"), raw_close_portal(""),
             RAW_SYNC)
    raw.until("bind explain", b"Z")
    armed = session.extended("arm", "SELECT txanchor.arm($1)", [request])
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    session.simple("deallocate", "DEALLOCATE pl_utility_explain")
    session.simple("drop table", "DROP TABLE txa_pl_utility")
    return "arm=%s take=%s" % (armed, taken)


def multi_statement_write(session, write_last):
    """An API call in a simple query of several statements
    is judged by its own text, which the statement's location and length cut
    from the query.  capture_write and the XID probe follow arm in one query,
    the write first with a semicolon after it, or last with none; the capture
    stays exact either way."""
    request = "pl-libpq-multi-%s" % ("last" if write_last else "first")
    load(session)
    warm_capture(session, request + "-warm")
    session.simple("begin", "BEGIN")
    session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    write = "SELECT txanchor.capture_write('%s', 'op', 'payload')" % request
    probe = "SELECT pg_catalog.pg_current_xact_id_if_assigned()"
    if write_last:
        result = "write=%s" % session.simple("probe and write", probe + "; " + write)
    else:
        value = session.simple("write and probe", write + "; " + probe)
        result = "probe=%s" % ("xid" if value else "null")
    session.simple("commit", "COMMIT")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "%s take=%s" % (result, exact(taken))


def long_call_texts(session):
    """The extension keeps the last call texts that
    qualified, up to 1024 bytes each.  arm through call texts padded by a comment
    to 1023, 1024, 1025 and 2000 bytes, each used twice, qualifies every time."""
    load(session)
    verdicts = []
    for size in (1023, 1024, 1025, 2000):
        head = "SELECT txanchor.arm($1) /* "
        text = head + "x" * (size - len(head) - 3) + " */"
        if len(text) != size:
            fail("long text", "the text has %d bytes, not %d" % (len(text), size))
        for i in (1, 2):
            request = "pl-libpq-long-%d-%d" % (size, i)
            session.simple("begin", "BEGIN")
            verdicts.append(session.extended("arm", text, [request]))
            session.simple("rollback", "ROLLBACK")
            session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "arm=%s" % rounds(verdicts)


def failed_bind_in_savepoint(session, bind=True, rollback=True):
    """A Bind that fails inside a savepoint before arm is never
    classified, because its message ends in an aborted subtransaction.  The named
    statement has an inet and an int4 parameter; inet_in runs before int4in
    rejects 'x'.  After ROLLBACK TO and RELEASE a protocol Close removes the
    statement, so arm finds no named statement with an unproved type.  Before arm
    a rolled-back subtransaction counts as an effect, with a failed Bind or
    without one.  A savepoint that is only released does not (control)."""
    request = "pl-libpq-savepoint-%s" % ("bind" if bind else "rollback" if rollback
                                         else "release")
    load(session)
    session.parse("parse statement", "pl_savepoint_stmt", "SELECT $1::pg_catalog.text, $2",
                  [INETOID, INT4OID])
    # Warm this new backend's caches, so that no cold catalogue lookup writes WAL
    # before arm and refuses it for another reason.
    session.simple("warm inet", "SELECT '192.0.2.1'::pg_catalog.inet, 1::pg_catalog.int4")
    session.simple("begin", "BEGIN")
    session.simple("savepoint", "SAVEPOINT pl_savepoint")
    raw = RawProtocol(session)
    if bind:
        raw.send("failed bind", raw_bind([b"192.0.2.1", b"x"], "pl_savepoint_stmt"),
                 RAW_SYNC)
        raw.until_error("failed bind", b"Z")
    if rollback:
        session.simple("rollback to", "ROLLBACK TO SAVEPOINT pl_savepoint")
    session.simple("release", "RELEASE SAVEPOINT pl_savepoint")
    raw.send("close", raw_close_statement("pl_savepoint_stmt"), RAW_SYNC)
    raw.until("close", b"Z")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("rollback", "ROLLBACK")
    return "arm=%s" % armed


def folded_arm_after_bound_arm(session):
    """A simple-protocol statement is planned before it creates its
    portal, and creating the unnamed portal drops the one that is there.  After a
    simple-protocol BEGIN an arm call is bound into the unnamed portal without an
    Execute, so that portal keeps a started executor.  The arm call that follows
    folds upper() while it is planned; dropping the old portal finishes that
    executor before the new arm call is classified, and the folding must still
    make it an uncontrolled call that counts as an effect before arm."""
    request = "pl-libpq-folded-after-bound-arm"
    load(session)
    session.simple("warm upper", "SELECT pg_catalog.upper('x')")
    session.simple("begin", "BEGIN")
    raw = RawProtocol(session)
    raw.send("bind arm", raw_parse("SELECT txanchor.arm($1)", 1),
             raw_bind([b"pl-libpq-bound-arm"]), RAW_SYNC)
    raw.until("bind arm", b"Z")
    armed = session.simple("arm", "SELECT txanchor.arm(pg_catalog.upper('%s'))" % request)
    session.simple("rollback", "ROLLBACK")
    return "arm=%s" % armed


def named_empty_after_proved(session):
    """arm keeps a proved verdict for the named prepared statements
    until a statement is prepared.  A named empty statement with an inet parameter,
    which PostgreSQL stores without parse analysis, must still clear that verdict."""
    load(session)
    session.simple("begin", "BEGIN")
    first = session.simple("arm", "SELECT txanchor.arm('pl-libpq-proved-first')")
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('pl-libpq-proved-first')")
    session.parse("parse empty", "pl_named_empty_inet", "", [INETOID])
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('pl-libpq-named-empty')")
    session.simple("rollback", "ROLLBACK")
    session.simple("deallocate", "DEALLOCATE pl_named_empty_inet")
    return "first=%s take=%s arm=%s" % (first, taken, armed)


def unnamed_parse_before_arm(session, mode):
    """TXA-33 increment 3: no hook sees a Parse, so the parameter types of the
    unnamed statement are known only at its Bind.  An unnamed statement parsed
    after BEGIN, with a proved parameter type, is not bound before arm.  The
    Parse of an extended arm replaces it ("replace"), a Close removes it
    ("close"), or it is still there when a named arm runs ("keep"); in each
    case arm returns PROTOCOL_UNPROVED."""
    request = "pl-libpq-unnamed-%s" % mode
    load(session)
    if mode != "replace":
        session.parse("parse arm", "pl_named_arm", "SELECT txanchor.arm($1)", [])
    session.simple("begin", "BEGIN")
    session.parse("parse unnamed", "", "SELECT $1::pg_catalog.int4", [INT4OID])
    if mode == "close":
        raw = RawProtocol(session)
        raw.send("close", raw_close_statement(""), RAW_SYNC)
        raw.until("close", b"Z")
    if mode == "replace":
        armed = session.extended("arm", "SELECT txanchor.arm($1)", [request])
    else:
        armed = session.execute_prepared("arm", "pl_named_arm", [request])
    session.simple("rollback", "ROLLBACK")
    if mode != "replace":
        session.simple("deallocate", "DEALLOCATE pl_named_arm")
    return "arm=%s" % armed


def unnamed_unbound_named_same_text(session):
    """TXA-33 increment 3: a Bind proves the parameter types of the unnamed
    statement only if it binds that statement.  A named statement with the same
    text and a text parameter is bound and executed while the unnamed one, with
    an inet parameter, stays unbound, so the extended BEGIN from a named
    statement that follows stays unproved."""
    request = "pl-libpq-same-text"
    load(session)
    session.parse("parse unnamed", "", "SELECT $1", [INETOID])
    session.parse("parse named", "pl_same_text", "SELECT $1", [TEXTOID])
    session.execute_prepared("execute named", "pl_same_text", ["x"])
    session.parse("parse begin", "pl_named_begin", "BEGIN", [])
    session.execute_prepared("begin", "pl_named_begin", [])
    session.parse("parse arm", "pl_named_arm", "SELECT txanchor.arm($1)", [])
    armed = session.execute_prepared("arm", "pl_named_arm", [request])
    session.simple("rollback", "ROLLBACK")
    session.simple("deallocate", "DEALLOCATE ALL")
    return "arm=%s" % armed


def named_parse_closed_before_begin(session):
    """TXA-33 increment 3: a named statement with an inet parameter is parsed
    and removed by a Close, without a Bind and without a simple-protocol
    statement, before an extended BEGIN.  Nothing ran its input function and
    arm finds no such named statement, so arm qualifies."""
    request = "pl-libpq-named-closed"
    load(session)
    session.parse("parse named", "pl_named_inet", "SELECT $1", [INETOID])
    raw = RawProtocol(session)
    raw.send("close", raw_close_statement("pl_named_inet"), RAW_SYNC)
    raw.until("close", b"Z")
    session.parse("parse begin", "pl_named_begin", "BEGIN", [])
    session.execute_prepared("begin", "pl_named_begin", [])
    armed = session.extended("arm", "SELECT txanchor.arm($1)", [request])
    session.simple("rollback", "ROLLBACK")
    session.simple("deallocate", "DEALLOCATE pl_named_begin")
    return "arm=%s" % armed


def parse_after_arm(session, row, name):
    """TXA-33 increment 3: inside an armed transaction a statement with an inet
    parameter is parsed, named or unnamed, and never bound.  Parse analysis runs
    no input function of a parameter, and a later Bind would be classified, so
    the capture stays exact."""
    request = "pl-libpq-parse-after-arm-%d" % row
    load(session)
    # Warm this new backend's caches first, as in in_transaction.
    session.simple("warm inet", "SELECT '192.0.2.1'::pg_catalog.inet")
    session.simple("warm table", "SELECT count(*) FROM txa_pl_libpq")
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("insert", "INSERT INTO txa_pl_libpq VALUES (%d, '%s')" % (row, request))
    session.parse("parse", name, "SELECT $1", [INETOID])
    session.simple("commit", "COMMIT")
    token = exact(session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request))
    if name:
        session.simple("deallocate", "DEALLOCATE %s" % name)
    return "arm=%s take=%s" % (armed, token)


BEGIN_VARIANTS = [
    "/* lead /* nested */ */ begin work isolation level read committed, read write not deferrable;",
    "START TRANSACTION -- trailing comment",
    ";BEGIN;;",
]


def begin_variants(session):
    """TXA-33 increment 3: the Parse of an extended BEGIN ends inside the
    implicit transaction that BEGIN turns into a block, so its text must be
    recognised as BEGIN, or it would count as an effect before arm.  Each
    spelling the grammar allows qualifies."""
    load(session)
    results = []
    for number, text in enumerate(BEGIN_VARIANTS):
        request = "pl-libpq-begin-variant-%d" % number
        session.extended("begin %d" % number, text, [])
        results.append(session.extended("arm %d" % number, "SELECT txanchor.arm($1)",
                                        [request]))
        session.simple("rollback %d" % number, "ROLLBACK")
        # The rolled-back capture leaves a result that the next transaction
        # must not find pending.
        session.simple("take %d" % number,
                       "SELECT txanchor.take_commit_token('%s')" % request)
    return " ".join(results)


LOID = 31031


def exact(token):
    return "EXACT" if token is not None and token.split(":")[2:3] == ["exact"] else token


def fastpath_setup(session):
    """TXA-31: load, warm this new backend's caches and the sequence, so that only
    the FunctionCall can invalidate, and look up the OIDs of nextval and the
    sequence with simple-protocol statements before any transaction starts."""
    load(session)
    session.simple("warm sequence", NEXTVAL)
    session.simple("warm table", "SELECT count(*) FROM txa_pl_libpq")
    nextval = session.oid("nextval oid", "pg_catalog.nextval(pg_catalog.regclass)")
    sequence = int(session.simple("sequence oid",
                                  "SELECT 'txa_pl_seq'::pg_catalog.regclass::pg_catalog.oid"))
    return nextval, sequence


def fastpath_in_transaction(session, row, where):
    """TXA-31: nextval through PQfn after the INSERT of an armed transaction
    (where="armed"), after its COMMIT and before take ("pending", a control: the
    call runs in a transaction of its own, whose end discards the result), or
    before BEGIN in a transaction of its own ("own", a control that stays exact)."""
    request = "pl-libpq-fastpath-%d" % row
    nextval, sequence = fastpath_setup(session)
    if where == "own":
        session.fastpath("fastpath", nextval, [sequence])
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("insert", "INSERT INTO txa_pl_libpq VALUES (%d, '%s')" % (row, request))
    if where == "armed":
        session.fastpath("fastpath", nextval, [sequence])
    session.simple("commit", "COMMIT")
    if where == "pending":
        session.fastpath("fastpath", nextval, [sequence])
    token = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "arm=%s take=%s" % (armed, exact(token))


def fastpath_before_arm(session, call_arm=False, extended=False):
    """TXA-31: an explicit BEGIN, then nextval through PQfn, then arm.  With
    call_arm the FunctionCall calls arm itself, which is not a controlled call."""
    request = "pl-libpq-fastpath-before-arm"
    nextval, sequence = fastpath_setup(session)
    arm = session.oid("arm oid", "txanchor.arm(pg_catalog.text)")
    if extended:
        session.extended("begin", "BEGIN", [])
    else:
        session.simple("begin", "BEGIN")
    if call_arm:
        first = "fastpath=%s " % session.fastpath("fastpath arm", arm, [request]).decode()
    else:
        first = ""
        session.fastpath("fastpath", nextval, [sequence])
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "%sarm=%s take=%s" % (first, armed, taken)


def fastpath_virtual_xid(observer, pid):
    """Observe the transaction's exclusive virtual-XID lock from another backend."""
    locks = observer.rows("virtual transaction", """
        SELECT virtualxid FROM pg_catalog.pg_locks
         WHERE pid = %d AND locktype = 'virtualxid'
           AND mode = 'ExclusiveLock' AND granted
    """ % pid)
    if len(locks) > 1 or (locks and not locks[0]):
        fail("virtual transaction", "unexpected locks: %r" % locks)
    return locks[0] if locks else None


def fastpath_fresh_commit(session, observer, pid, request):
    """Verify a real commit of the freshly armed transaction independently."""
    row, operation = "39", "fastpath fresh commit"
    session.extended("fresh insert", "INSERT INTO txa_pl_libpq VALUES ($1, $2)", [row, operation])
    xid = session.simple("fresh xid", XID_PROBE)
    if xid is None or not xid.isdecimal() or int(xid) < 3:
        fail("fresh xid", "expected the assigned XID, got %r" % xid)
    count = observer.extended("fresh row before commit",
                              "SELECT count(*) FROM txa_pl_libpq WHERE id = $1", [row])
    if count != "0":
        fail("fresh row before commit", "uncommitted insert is visible")
    session.simple("fresh commit", "COMMIT")
    if fastpath_virtual_xid(observer, pid) is not None:
        fail("fresh commit", "transaction is still open")
    flush = observer.simple("fresh flush", "SELECT pg_catalog.pg_current_wal_flush_lsn()")
    taken = session.extended("fresh take", "SELECT txanchor.take_commit_token($1)", [request])
    fields = taken.split(":") if taken is not None else []
    if len(fields) != 12 or describe(taken, request, xid) != "EXACT":
        fail("fresh take", "expected the exact token for XID %s, got %r" % (xid, taken))
    committed = observer.extended("fresh commit witness", """
        SELECT pg_catalog.pg_xact_status($1::pg_catalog.xid8) = 'committed'
           AND $2::pg_catalog.pg_lsn <= $3::pg_catalog.pg_lsn
    """, [xid, fields[8], flush])
    if committed != "t":
        fail("fresh commit witness", "commit status or flush does not match the token")
    stored = observer.extended("fresh row after commit",
                               "SELECT op FROM txa_pl_libpq WHERE id = $1", [row])
    if stored != operation:
        fail("fresh row after commit", "committed insert is missing")
    second = session.extended("fresh second take", "SELECT txanchor.take_commit_token($1)", [request])
    if second != "UNAVAILABLE:NO_TOKEN":
        fail("fresh second take", "token was not consumed")


def fastpath_before_extended_begin(session, commit=False):
    """TXA-31: an Execute of a WITH HOLD cursor portal from an earlier transaction
    reads the cursor's stored rows and reaches no hook.  Without a Sync it leaves
    its transaction open for the FunctionCall.  PostgreSQL's maintenance-branch
    fix 3af6f9e ends that implicit block at FunctionCall; the original 19.0
    build keeps it open.  Check ReadyForQuery against the virtual-XID lock of
    the executing backend before judging the following BEGIN and arm."""
    request = "pl-libpq-fastpath-before-begin"
    if commit:
        request += "-commit"
    nextval, sequence = fastpath_setup(session)
    pid = int(session.simple("backend pid", "SELECT pg_catalog.pg_backend_pid()"))
    session.simple("declare", "DECLARE txa_pl_hold CURSOR WITH HOLD FOR SELECT 1")
    observer = Session(DBNAME)
    try:
        if fastpath_virtual_xid(observer, pid) is not None:
            fail("declare", "held cursor's transaction did not end")

        raw = RawProtocol(session)
        raw.send("execute held portal", raw_execute("txa_pl_hold"), RAW_FLUSH)
        if raw.until("execute held portal", b"C") != ["1"]:
            fail("execute held portal", "expected the held row")
        before = fastpath_virtual_xid(observer, pid)
        if before is None:
            fail("execute held portal", "transaction is not open")

        raw.send("fastpath", raw_function_call(nextval, [struct.pack("!I", sequence)]))
        kind, body = raw.receive("fastpath result")
        if kind != b"V" or len(body) != 12 or struct.unpack("!i", body[:4])[0] != 8:
            fail("fastpath result", "expected a binary bigint FunctionCallResponse")
        kind, status = raw.receive("fastpath ReadyForQuery")
        if kind != b"Z" or status not in (b"I", b"T"):
            fail("fastpath ReadyForQuery", "unexpected response: %r %r" % (kind, status))
        after = fastpath_virtual_xid(observer, pid)
        same_transaction = status == b"T"
        if after != (before if same_transaction else None):
            fail("fastpath boundary", "status=%r before=%r after=%r" % (status, before, after))

        raw.send("begin and arm", raw_parse("BEGIN", 0), raw_bind([]), raw_execute(""),
                 raw_parse("SELECT txanchor.arm($1)", 1), raw_bind([request.encode()]),
                 raw_execute(""), RAW_SYNC)
        expected = "UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS" if same_transaction else "ARMED"
        values = raw.until("begin and arm", b"Z")
        if values != [expected]:
            fail("begin and arm", "status=%r expected=%s got=%r" % (status, expected, values))
        active = fastpath_virtual_xid(observer, pid)
        if active is None or (active == before) != same_transaction:
            fail("begin boundary", "status=%r before=%r active=%r" % (status, before, active))

        if same_transaction or not commit:
            session.simple("rollback", "ROLLBACK")
            if fastpath_virtual_xid(observer, pid) is not None:
                fail("rollback", "transaction is still open")
            expected = "UNAVAILABLE:NO_TOKEN" if same_transaction else "UNAVAILABLE:ABORTED"
            taken = session.extended("take", "SELECT txanchor.take_commit_token($1)", [request])
            if taken != expected:
                fail("take", "status=%r expected=%s got=%r" % (status, expected, taken))
            if not commit:
                return "boundary=VERIFIED rollback=VERIFIED"

            # The pinned build refused the original arm.  Prove a new commit
            # after that transaction has been rolled back.
            request += "-fresh"
            values = session.pipeline("fresh begin and arm", [
                send_params("BEGIN", []),
                send_params("SELECT txanchor.arm($1)", [request]),
            ])
            active = fastpath_virtual_xid(observer, pid)
            if values != [None, "ARMED"] or active is None or active == before:
                fail("fresh begin and arm", "values=%r before=%r active=%r" % (values, before, active))

        # With the upstream fix, this is the transaction armed immediately
        # after FunctionCall.  On the pinned build it is the fresh transaction
        # after the refused attempt above.  Observe its genuine commit.
        fastpath_fresh_commit(session, observer, pid, request)
        return "boundary=VERIFIED commit=EXACT"
    finally:
        observer.finish()


def fastpath_xid_probe(session):
    """TXA-31: the XID probe, which an armed transaction may run as a statement,
    called through PQfn instead."""
    row = 36
    request = "pl-libpq-fastpath-%d" % row
    fastpath_setup(session)
    probe = session.oid("probe oid", "pg_catalog.pg_current_xact_id_if_assigned()")
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("insert", "INSERT INTO txa_pl_libpq VALUES (%d, '%s')" % (row, request))
    session.fastpath("fastpath probe", probe)
    session.simple("commit", "COMMIT")
    token = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "arm=%s take=%s" % (armed, exact(token))


def fastpath_take(session):
    """TXA-31: take through PQfn is not a controlled call.  The call discards
    the result like any other statement, so neither take finds one."""
    row = 37
    request = "pl-libpq-fastpath-%d" % row
    fastpath_setup(session)
    take = session.oid("take oid", "txanchor.take_commit_token(pg_catalog.text)")
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("insert", "INSERT INTO txa_pl_libpq VALUES (%d, '%s')" % (row, request))
    session.simple("commit", "COMMIT")
    first = session.fastpath("fastpath take", take, [request]).decode()
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "arm=%s fastpath=%s take=%s" % (armed, first, taken)


def fastpath_before_load(session):
    """TXA-31 control: in a backend that has not loaded the library, a FunctionCall
    reaches no hook, and arm loads the library inside the transaction, so it
    refuses for that reason."""
    request = "pl-libpq-fastpath-before-load"
    session.simple("warm sequence", NEXTVAL)
    nextval = session.oid("nextval oid", "pg_catalog.nextval(pg_catalog.regclass)")
    sequence = int(session.simple("sequence oid",
                                  "SELECT 'txa_pl_seq'::pg_catalog.regclass::pg_catalog.oid"))
    session.simple("begin", "BEGIN")
    session.fastpath("fastpath", nextval, [sequence])
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("rollback", "ROLLBACK")
    taken = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "arm=%s take=%s" % (armed, taken)


def lo_read_after_arm(session):
    """TXA-31: libpq's large-object functions send FunctionCall messages.  The
    first of them on a connection looks up their OIDs with a SQL query, so a
    transaction before the armed one makes that call and reads the object once,
    which also warms the caches.  Reading writes no WAL."""
    row = 34
    request = "pl-libpq-lo-%d" % row
    load(session)
    session.simple("warm table", "SELECT count(*) FROM txa_pl_libpq")
    session.simple("warm begin", "BEGIN")
    session.lo_read_all("warm read", LOID)
    session.simple("warm commit", "COMMIT")
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("insert", "INSERT INTO txa_pl_libpq VALUES (%d, '%s')" % (row, request))
    data = session.lo_read_all("read", LOID)
    session.simple("commit", "COMMIT")
    token = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "arm=%s read=%s take=%s" % (armed, data, exact(token))


def deferred_sync_control(session):
    """TXA-31 control: the Sync that commits an implicit transaction runs its
    deferred foreign-key check outside any statement, and PostgreSQL 19.0's
    foreign-key fast path reports the equality function to the same hook as a
    FunctionCall.  The next transaction must still arm and stay exact."""
    row = 38
    request = "pl-libpq-deferred-sync-%d" % row
    load(session)
    session.simple("warm table", "SELECT count(*) FROM txa_pl_libpq")
    session.pipeline("deferred insert", [
        send_params("INSERT INTO txa_pl_deferred VALUES ($1, $2)", [str(row), "1"]),
    ])
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("insert", "INSERT INTO txa_pl_libpq VALUES (%d, '%s')" % (row, request))
    session.simple("commit", "COMMIT")
    token = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "arm=%s take=%s" % (armed, exact(token))


def idle_messages(session, want, timeout):
    """Read what the server sends to a connection that libpq left idle, for up
    to timeout seconds: only notices, parameter reports and notifications may
    arrive.  Return True as soon as want(kind, body) has held for one of them
    and no partial message is left, so that libpq finds the connection idle
    again; return False if the time ran out first."""
    fd = pq.PQsocket(session.conn)
    pending, found = b"", False
    end = time.monotonic() + timeout
    while pending or not found:
        left = end - time.monotonic()
        if not pending and left <= 0:
            break
        if not select.select([fd], [], [], 30 if pending else left)[0]:
            if pending:
                fail("idle", "a message did not arrive whole")
            break
        chunk = os.read(fd, 65536)
        if not chunk:
            fail("idle", "the server closed the connection")
        pending += chunk
        while len(pending) >= 5:
            size = struct.unpack("!I", pending[1:5])[0]
            if len(pending) < 1 + size:
                break
            kind, body = pending[:1], pending[5:1 + size]
            pending = pending[1 + size:]
            if kind not in (b"N", b"S", b"A"):
                fail("idle", "unexpected message %r" % kind)
            if want(kind, body):
                found = True
    return found


CATCHUP_MESSAGE = b"ProcessCatchupEvent outside transaction"
FLOOD_DBNAME = "regression_txa_32"
# The advisory lock that notify_before_ready() makes its message wait for.
NOTIFY_LOCK = 3287


def failed_bind(session):
    """A Bind of a statement that does not exist, and a Sync.  The Bind sets
    statement_timestamp() and fails before it starts a transaction."""
    raw = RawProtocol(session)
    raw.send("failed bind", raw_bind([], "txa_pl_missing"), RAW_SYNC)
    raw.until_error("failed bind", b"Z")


def interrupt_before_take(session, row, interrupt, end="COMMIT", label=None,
                          failed_message=False):
    """TXA-32: between the end of an armed transaction and take, an idle
    backend runs transactions of PostgreSQL's own that no hook sees.  It reads
    the notification queue for a listening session, and it accepts
    invalidation messages when the queue asks it to catch up.  take after them
    still returns the outcome of the armed transaction, also after a message
    that failed before it started a transaction (failed_message).  With
    client_min_messages at debug4 the backend sends the DEBUG4 message of its
    catch-up transaction, which shows that it ran.  The other connection
    creates temporary tables in small batches until that message arrives: the
    queue asks the backend furthest behind to catch up, but resets one that it
    would overflow without asking.  All databases share the queue, so the
    tables go to a database of their own, FLOOD_DBNAME, and their catalogue
    changes leave this database as it was for the later suites."""
    request = "pl-libpq-%s-before-take-%d" % (label or interrupt, row)
    other = Session(DBNAME if interrupt == "notify" else FLOOD_DBNAME)
    try:
        load(session)
        session.collect_notices()
        session.simple("warm table", "SELECT count(*) FROM txa_pl_libpq")
        if interrupt == "notify":
            session.simple("listen", "LISTEN txa_pl_channel")
        else:
            session.simple("debug", "SET client_min_messages = debug4")
        session.simple("begin", "BEGIN")
        armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
        session.simple("insert", "INSERT INTO txa_pl_libpq VALUES (%d, '%s')" % (row, request))
        session.simple("end", end)
        if failed_message:
            failed_bind(session)
        if interrupt == "notify":
            other.simple("notify", "NOTIFY txa_pl_channel")
            if not idle_messages(session, lambda kind, body: kind == b"A", 30):
                fail("notify", "the notification did not arrive")
        else:
            for batch in range(200):
                other.simple("flood", "DO $$BEGIN FOR i IN 1..10 LOOP EXECUTE pg_catalog.format("
                             "'CREATE TEMP TABLE txa_pl_flood_%%s(i integer)', %d + i); "
                             "END LOOP; END$$" % (batch * 10))
                if idle_messages(session, lambda kind, body: kind == b"N" and
                                 CATCHUP_MESSAGE in body, 0.2):
                    break
            else:
                fail("flood", "the backend was not asked to catch up")
        token = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
        session.simple("listen" if interrupt == "notify" else "debug",
                       "UNLISTEN *" if interrupt == "notify" else "RESET client_min_messages")
    finally:
        other.finish()
    return "arm=%s take=%s" % (armed, exact(token))


def notify_before_ready(session, row):
    """TXA-32: a notification that arrives while the message that ends the
    armed transaction runs is read after that message, just before
    ReadyForQuery, in a transaction of PostgreSQL's own.  take after it still
    returns the outcome.  The message waits for an advisory lock that the
    other connection holds; that connection sends the notification once
    pg_locks shows the wait, then releases the lock.  The message ends the
    armed transaction with ROLLBACK, so the outcome is ABORTED whatever its
    other statement did to the capture."""
    request = "pl-libpq-notify-before-ready-%d" % row
    other = Session(DBNAME)
    try:
        load(session)
        session.collect_notices()
        session.simple("warm table", "SELECT count(*) FROM txa_pl_libpq")
        pid = int(session.simple("backend pid", "SELECT pg_catalog.pg_backend_pid()"))
        session.simple("listen", "LISTEN txa_pl_channel")
        other.simple("lock", "SELECT pg_catalog.pg_advisory_lock(%d)" % NOTIFY_LOCK)
        session.simple("begin", "BEGIN")
        armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
        session.simple("insert", "INSERT INTO txa_pl_libpq VALUES (%d, '%s')" % (row, request))
        raw = RawProtocol(session)
        raw.send("rollback", raw_message(b"Q", b"SELECT pg_catalog.pg_advisory_xact_lock(%d); "
                                         b"ROLLBACK\0" % NOTIFY_LOCK))
        deadline = time.monotonic() + 30
        while other.simple("wait", "SELECT count(*) FROM pg_catalog.pg_locks WHERE pid = %d "
                           "AND locktype = 'advisory' AND NOT granted" % pid) != "1":
            if time.monotonic() > deadline:
                fail("wait", "the message does not wait for the lock")
            time.sleep(0.05)
        other.simple("notify", "NOTIFY txa_pl_channel")
        other.simple("unlock", "SELECT pg_catalog.pg_advisory_unlock(%d)" % NOTIFY_LOCK)
        kinds = []
        while not kinds or kinds[-1] != b"Z":
            kinds.append(raw.receive("rollback")[0])
        if b"A" not in kinds:
            fail("rollback", "the notification did not arrive before ReadyForQuery")
        token = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
        session.simple("listen", "UNLISTEN *")
    finally:
        other.finish()
    return "arm=%s take=%s" % (armed, exact(token))


def client_transaction_before_take(session, row, message, label=None, failed_message=False):
    """TXA-32 controls: a transaction that a message of the client starts
    between COMMIT and take still ends the result, even when no hook sees it,
    also after a message that failed before it started a transaction
    (failed_message).  An empty query starts and commits one in its own
    message.  An Execute of a cursor held from an earlier transaction starts
    one that its Sync commits."""
    request = "pl-libpq-%s-before-take-%d" % (label or message, row)
    load(session)
    session.collect_notices()
    session.simple("warm table", "SELECT count(*) FROM txa_pl_libpq")
    if message == "held-execute":
        session.simple("declare", "DECLARE txa_pl_held CURSOR WITH HOLD FOR SELECT 1")
    session.simple("begin", "BEGIN")
    armed = session.simple("arm", "SELECT txanchor.arm('%s')" % request)
    session.simple("insert", "INSERT INTO txa_pl_libpq VALUES (%d, '%s')" % (row, request))
    session.simple("commit", "COMMIT")
    if failed_message:
        failed_bind(session)
    if message == "empty-query":
        session.simple("empty query", "")
    else:
        raw = RawProtocol(session)
        raw.send("execute held portal", raw_execute("txa_pl_held"), RAW_SYNC)
        if raw.until("execute held portal", b"Z") != ["1"]:
            fail("execute held portal", "expected the held row")
    token = session.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    if message == "held-execute":
        session.simple("close", "CLOSE txa_pl_held")
    return "arm=%s take=%s" % (armed, exact(token))


def report_unreported_take(s):
    """TXA-44 T24 and T19: a backend that loads the library lazily reports no
    pg_txanchor.commit_token, before or after a transaction armed for take, and
    SHOW ALL has no row for the parameter."""
    s.simple("load", "SELECT txanchor.capabilities()")
    before = s.parameter("pg_txanchor.commit_token")
    s.simple("begin", "BEGIN")
    armed = s.simple("arm", "SELECT txanchor.arm('rp-unreported')")
    s.simple("commit", "COMMIT")
    take = s.simple("take", "SELECT txanchor.take_commit_token('rp-unreported')")
    after = s.parameter("pg_txanchor.commit_token")
    shown = [name for name in s.rows("show all", "SHOW ALL") if name.startswith("pg_txanchor")]
    return "status=%s/%s arm=%s take=%s show_all_rows=%d" % (before, after, armed, take,
                                                             len(shown))


def report_connect_option(s):
    """TXA-44 T20: values given with -c for pg_txanchor.commit_token and for another
    name under the prefix are placeholders until the library loads.  The load
    cannot apply the first to the internal parameter, so it starts empty, and the
    reserved prefix removes the second."""
    s.collect_notices()
    s.simple("load", "SELECT txanchor.capabilities()")
    shown = s.simple("show", "SHOW pg_txanchor.commit_token")
    other = pq.PQexec(s.conn, b"SHOW pg_txanchor.other")
    other_status = pq.PQresStatus(pq.PQresultStatus(other)).decode()
    pq.PQclear(other)
    return "notices=%s show=%r status=%s other=%s" % (
        " | ".join(n.splitlines()[0] for n in s.notices), shown,
        s.parameter("pg_txanchor.commit_token"), other_status)


REPORT = "pg_txanchor.commit_token"
XID_PROBE = "SELECT pg_catalog.pg_current_xact_id_if_assigned()"


def negotiate(s):
    """Rule 1 of the report contract (design 4.8): before the first use, outside a
    transaction, ask for the capability and the privilege in one statement,
    which also loads the library."""
    capabilities, allowed = s.row(
        "negotiate", "SELECT txanchor.capabilities(), pg_catalog.has_function_privilege("
        "pg_catalog.to_regprocedure('txanchor.arm(text, text)'), 'EXECUTE')")
    return "token-report" in capabilities.split() and allowed == "t"


def report_outcome(value, armed, request):
    """Rules 2 and 4 of the report contract: only an arm that returned ARMED:<seq>
    armed the transaction, and only a value R1:<seq>:<request ID>:<outcome> whose
    sequence number and request ID equal the client's own, compared as strings,
    is its outcome.  Anything else, an empty value included, means no token."""
    if armed is None or not armed.startswith("ARMED:") or value is None:
        return None
    fields = value.split(":", 3)
    if (len(fields) != 4 or fields[0] != "R1" or fields[1] != armed[len("ARMED:"):] or
            fields[2] != request):
        return None
    return fields[3]


def describe(outcome, request=None, xid=None):
    """An outcome as the cases print it: EXACT for a v2 token whose request ID,
    and XID when the client knows it, are its own; the refusal otherwise; none
    for no token."""
    if outcome is None:
        return "none"
    fields = outcome.split(":")
    if fields[:3] != ["TXA1", "v2", "exact"]:
        return outcome
    if (request is not None and fields[-1] != request) or (xid is not None and fields[6] != xid):
        return "FOREIGN:" + outcome
    return "EXACT"


def kind(armed):
    """ARMED for an arm that returned ARMED and a sequence number, else the reply."""
    if armed is not None and armed.startswith("ARMED:"):
        number = armed[len("ARMED:"):]
        if number.isdigit() and (number == "0" or number[0] != "0"):
            return "ARMED"
    return armed


def sequence(armed):
    if kind(armed) != "ARMED":
        fail("sequence", "no sequence number in %r" % armed)
    return int(armed[len("ARMED:"):])


def warm_report(s, request, extended=False):
    """One whole capture armed with report, so that no cold catalogue lookup of
    this new backend writes WAL in the armed transaction that a case checks."""
    s.simple("warm begin", "BEGIN")
    if extended:
        s.extended("warm arm", "SELECT txanchor.arm($1, $2)", [request, "report"])
    else:
        s.simple("warm arm", "SELECT txanchor.arm('%s', 'report')" % request)
    s.extended("warm write", "SELECT txanchor.capture_write($1, $2, $3)",
               [request, "op", "payload"])
    s.simple("warm commit", "COMMIT")


def report_rollback(s, request):
    """BEGIN, arm with report and ROLLBACK; return arm's reply."""
    s.simple("begin", "BEGIN")
    armed = s.simple("arm", "SELECT txanchor.arm('%s', 'report')" % request)
    s.simple("rollback", "ROLLBACK")
    return armed


def report_simple(s):
    """TXA-44 T5 and T13: the simple protocol.  The client reads its outcome
    from the ParameterStatus that precedes COMMIT's ReadyForQuery; take then
    finds nothing."""
    negotiated = negotiate(s)
    warm_report(s, "rp-simple-warm")
    request = "rp-simple"
    s.simple("begin", "BEGIN")
    armed = s.simple("arm", "SELECT txanchor.arm('%s', 'report')" % request)
    written = s.simple("write", "SELECT txanchor.capture_write('%s', 'op', 'payload')" % request)
    xid = s.simple("xid", XID_PROBE)
    s.simple("commit", "COMMIT")
    outcome = report_outcome(s.parameter(REPORT), armed, request)
    taken = s.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "negotiated=%s arm=%s write=%s outcome=%s take=%s" % (
        negotiated, kind(armed), written, describe(outcome, request, xid), taken)


def report_extended(s):
    """TXA-44 T6 and T15: every statement over the extended protocol with a
    Sync of its own, a committed transaction and then a rolled back one."""
    negotiated = negotiate(s)
    warm_report(s, "rp-extended-warm", extended=True)
    request = "rp-extended"
    s.extended("begin", "BEGIN", [])
    armed = s.extended("arm", "SELECT txanchor.arm($1, $2)", [request, "report"])
    s.extended("write", "SELECT txanchor.capture_write($1, $2, $3)", [request, "op", "payload"])
    xid = s.extended("xid", XID_PROBE, [])
    s.extended("commit", "COMMIT", [])
    committed = describe(report_outcome(s.parameter(REPORT), armed, request), request, xid)
    request = "rp-extended-rollback"
    s.extended("begin", "BEGIN", [])
    armed = s.extended("arm", "SELECT txanchor.arm($1, $2)", [request, "report"])
    s.extended("rollback", "ROLLBACK", [])
    rolled_back = describe(report_outcome(s.parameter(REPORT), armed, request))
    return "negotiated=%s commit=%s rollback=%s" % (negotiated, committed, rolled_back)


def report_sends(request):
    return [send_params("BEGIN", []),
            send_params("SELECT txanchor.arm($1, $2)", [request, "report"]),
            send_params("SELECT txanchor.capture_write($1, $2, $3)", [request, "op", "payload"]),
            send_params(XID_PROBE, []),
            send_params("COMMIT", [])]


def report_pipeline(s):
    """TXA-44 T6: BEGIN, arm, the write, the XID probe and COMMIT in one pipeline
    segment; the outcome arrives with the ReadyForQuery of the one Sync."""
    negotiated = negotiate(s)
    warm_report(s, "rp-pipeline-warm", extended=True)
    request = "rp-pipeline"
    values = s.pipeline("pipeline", report_sends(request))
    outcome = report_outcome(s.parameter(REPORT), values[1], request)
    return "negotiated=%s arm=%s outcome=%s" % (negotiated, kind(values[1]),
                                                describe(outcome, request, values[3]))


def report_two_before_sync(s):
    """TXA-44 T9: two armed transactions before one Sync.  Only the second
    outcome reaches the client; for the first arm the value belongs to another
    arm, so it has no token."""
    negotiate(s)
    warm_report(s, "rp-two-warm", extended=True)
    first, second = "rp-two-first", "rp-two-second"
    values = s.pipeline("pipeline", report_sends(first) + report_sends(second))
    value = s.parameter(REPORT)
    return "first=%s second=%s" % (
        describe(report_outcome(value, values[1], first), first, values[3]),
        describe(report_outcome(value, values[6], second), second, values[8]))


def report_pipeline_take(s):
    """TXA-44 T12: take after COMMIT in the same pipeline segment.  The end of
    COMMIT's message published the outcome and consumed it, so take finds
    nothing, and the outcome arrives with the Sync."""
    negotiate(s)
    warm_report(s, "rp-pipeline-take-warm", extended=True)
    request = "rp-pipeline-take"
    values = s.pipeline("pipeline", report_sends(request) + [
        send_params("SELECT txanchor.take_commit_token($1)", [request])])
    outcome = report_outcome(s.parameter(REPORT), values[1], request)
    return "take=%s outcome=%s" % (values[5], describe(outcome, request, values[3]))


def report_fastpath_arm(s):
    """TXA-44 T17: arm(text, text) through a FunctionCall message is not a
    controlled call, as for arm(text) since TXA-31: it arms nothing, takes no
    sequence number and publishes nothing."""
    negotiate(s)
    arm = s.oid("arm oid", "txanchor.arm(pg_catalog.text, pg_catalog.text)")
    before = report_rollback(s, "rp-fastpath-before")
    value = s.parameter(REPORT)
    s.simple("begin", "BEGIN")
    called = s.fastpath("fastpath arm", arm, ["rp-fastpath", "report"]).decode()
    s.simple("rollback", "ROLLBACK")
    unchanged = s.parameter(REPORT) == value
    after = report_rollback(s, "rp-fastpath-after")
    return "fastpath=%s unchanged=%s step=%d" % (called, unchanged,
                                                 sequence(after) - sequence(before))


def report_fastpath_in_block(s):
    """TXA-44 T38: a FunctionCall in an armed block counts as a statement of its
    own, so COMMIT publishes the paired refusal.  A FunctionCall that fails
    aborts the block; the end of its message publishes ABORTED, which the client
    reads at the ReadyForQuery that ends the call."""
    negotiate(s)
    warm_report(s, "rp-fastpath-warm")
    pid = s.oid("pid oid", "pg_catalog.pg_backend_pid()")
    divide = s.oid("divide oid", "pg_catalog.int4div(integer, integer)")
    request = "rp-fastpath-call"
    s.simple("begin", "BEGIN")
    armed = s.simple("arm", "SELECT txanchor.arm('%s', 'report')" % request)
    s.simple("write", "SELECT txanchor.capture_write('%s', 'op', 'payload')" % request)
    s.fastpath("fastpath", pid)
    s.simple("commit", "COMMIT")
    called = describe(report_outcome(s.parameter(REPORT), armed, request))
    request = "rp-fastpath-error"
    s.simple("begin", "BEGIN")
    armed = s.simple("arm", "SELECT txanchor.arm('%s', 'report')" % request)
    error = s.fastpath_error("fastpath error", divide, [1, 0])
    failed = describe(report_outcome(s.parameter(REPORT), armed, request))
    s.simple("rollback", "ROLLBACK")
    return "call=%s error=%s/%s" % (called, error, failed)


def report_late_load(s):
    """TXA-44 T4: arm(text, text) that loads the library inside a block refuses
    with LATE_LOAD, as arm(text) does, and publishes nothing; the next block
    arms."""
    s.simple("begin", "BEGIN")
    late = s.simple("arm", "SELECT txanchor.arm('rp-late', 'report')")
    s.simple("rollback", "ROLLBACK")
    status = s.parameter(REPORT)
    request = "rp-late-next"
    armed = report_rollback(s, request)
    return "late=%s status=%s next=%s outcome=%s" % (
        late, status, kind(armed), describe(report_outcome(s.parameter(REPORT), armed, request)))


def report_identity_change(s):
    """TXA-44 T18: a transaction armed with report that sets the role or the
    session user for good publishes an empty value, so the client has no token,
    and take finds nothing.  A rolled back report arm first publishes a value,
    so that the empty one is reported."""
    negotiate(s)
    warm_report(s, "rp-identity-warm")
    session_user = s.simple("session user", "SELECT session_user")
    shown = []
    for setting, restore in (("role", "none"), ("session_authorization", session_user)):
        request = "rp-identity-" + setting.replace("_", "-")
        report_rollback(s, request + "-before")
        s.simple("begin", "BEGIN")
        armed = s.simple("arm", "SELECT txanchor.arm('%s', 'report')" % request)
        s.simple("write", "SELECT txanchor.capture_write('%s', 'op', 'payload')" % request)
        s.extended("set", "SELECT pg_catalog.set_config($1, $2, false)",
                   [setting, "regress_txa_report_user"])
        s.simple("commit", "COMMIT")
        value = s.parameter(REPORT)
        s.extended("restore", "SELECT pg_catalog.set_config($1, $2, false)", [setting, restore])
        taken = s.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
        shown.append("%s=%r/%s/%s" % (setting, value,
                                      describe(report_outcome(value, armed, request)), taken))
    return " ".join(shown)


def report_commit_failure(s):
    """TXA-44 T32: a COMMIT that fails on a deferred foreign key aborts the
    transaction; the end of its message publishes the paired ABORTED."""
    negotiate(s)
    warm_report(s, "rp-commit-failure-warm")
    request = "rp-commit-failure"
    s.simple("begin", "BEGIN")
    armed = s.simple("arm", "SELECT txanchor.arm('%s', 'report')" % request)
    s.simple("insert", "INSERT INTO rp_child VALUES (2, 2)")
    error = s.error("commit", "COMMIT")
    return "commit=%s outcome=%s" % (
        error, describe(report_outcome(s.parameter(REPORT), armed, request)))


def report_walsender(s):
    """TXA-44 T34: a logical walsender runs SQL without the message watch, so
    arm(text, text) refuses before it arms anything; arm(text) arms as before."""
    negotiate(s)
    s.simple("begin", "BEGIN")
    report = s.simple("arm", "SELECT txanchor.arm('rp-walsender', 'report')")
    s.simple("rollback", "ROLLBACK")
    s.simple("begin", "BEGIN")
    armed = s.simple("arm take", "SELECT txanchor.arm('rp-walsender-take')")
    s.simple("rollback", "ROLLBACK")
    taken = s.simple("take", "SELECT txanchor.take_commit_token('rp-walsender-take')")
    return "report=%s status=%s take_mode=%s/%s" % (report, s.parameter(REPORT), armed, taken)



def report_cleared_before_sync(s):
    """TXA-44 T11 and T22: RESET ALL after COMMIT in the same pipeline segment
    empties the published value before the Sync, so the client finds no token.
    The next armed transaction delivers its own outcome again."""
    negotiate(s)
    warm_report(s, "rp-cleared-warm", extended=True)
    request = "rp-cleared"
    values = s.pipeline("pipeline", report_sends(request) + [send_params("RESET ALL", [])])
    value = s.parameter(REPORT)
    cleared = describe(report_outcome(value, values[1], request), request, values[3])
    request = "rp-cleared-next"
    values = s.pipeline("next", report_sends(request))
    following = describe(report_outcome(s.parameter(REPORT), values[1], request), request,
                         values[3])
    return "cleared=%r/%s next=%s" % (value, cleared, following)


def report_role_before_sync(s):
    """TXA-44 T21: set_config('role', ...) after COMMIT in the same pipeline
    segment.  The value reported at the Sync is empty, never an outcome under
    a sequence number that the client could take for its own."""
    negotiate(s)
    warm_report(s, "rp-role-warm", extended=True)
    request = "rp-role"
    values = s.pipeline("pipeline", report_sends(request) + [
        send_params("SELECT pg_catalog.set_config($1, $2, false)",
                    ["role", "regress_txa_report_user"])])
    value = s.parameter(REPORT)
    outcome = describe(report_outcome(value, values[1], request), request, values[3])
    s.extended("restore", "SELECT pg_catalog.set_config($1, $2, false)", ["role", "none"])
    return "role=%r/%s" % (value, outcome)


# TXA-52.  The extension recognises an API call only when the called function
# is a member of pg_txanchor in schema txanchor.  ALTER EXTENSION ADD and DROP
# FUNCTION change only pg_depend, which no system cache holds.  The member
# cases record how a connection A sees such changes made by a second
# connection B of the same database, which the capture cost changes must keep.
# A calls the same function in a whole transaction just before B's change, so
# that A has looked the function up before, and B vacuums the touched
# catalogues after every change, so that no catalogue lookup of A can prune a
# page or set a hint bit and write WAL in A's armed transaction.  Every case
# puts the API functions back into the extension when it ends, also when it
# fails.

MEMBER_VACUUM = ("VACUUM pg_catalog.pg_depend, pg_catalog.pg_proc, pg_catalog.pg_namespace, "
                 "pg_catalog.pg_extension, pg_catalog.pg_class, pg_catalog.pg_type, "
                 "pg_catalog.pg_attribute")
API_FUNCTIONS = "'arm', 'capture_write', 'take_commit_token'"
PG_DIAG_SQLSTATE = ord("C")
PQTRANS_IDLE = 0
DBNAME = None

RESTORE_MEMBERS = """DO $restore$
DECLARE
    f pg_catalog.regprocedure;
BEGIN
    IF pg_catalog.to_regnamespace('txanchor') IS NULL THEN
        ALTER SCHEMA txanchor_moved RENAME TO txanchor;
    END IF;
    FOR f IN SELECT p.oid FROM pg_catalog.pg_proc p
             WHERE p.pronamespace = 'public'::pg_catalog.regnamespace
               AND p.proname IN (%(api)s) LOOP
        EXECUTE pg_catalog.format('ALTER FUNCTION %%s SET SCHEMA txanchor', f);
    END LOOP;
    FOR f IN SELECT p.oid FROM pg_catalog.pg_proc p
             WHERE p.pronamespace = 'txanchor'::pg_catalog.regnamespace
               AND p.proname IN (%(api)s)
               AND NOT EXISTS (SELECT FROM pg_catalog.pg_depend d
                               WHERE d.classid = 'pg_catalog.pg_proc'::pg_catalog.regclass
                                 AND d.objid = p.oid AND d.deptype = 'e') LOOP
        EXECUTE pg_catalog.format('ALTER EXTENSION pg_txanchor ADD FUNCTION %%s', f);
    END LOOP;
END
$restore$""" % {"api": API_FUNCTIONS}


def reply(value):
    """A reply as the member cases print it: a token as its first three fields,
    ARMED:<sequence> as ARMED:n, anything else unchanged."""
    if value is None:
        return "null"
    if value.startswith("TXA1:"):
        return ":".join(value.split(":")[:3])
    if value != "ARMED" and kind(value) == "ARMED":
        return "ARMED:n"
    return value


def raw_attempt(session, sql):
    """The value of a simple-protocol statement as the server sent it, or ERROR
    and the SQLSTATE."""
    res = pq.PQexec(session.conn, sql.encode())
    status = pq.PQresStatus(pq.PQresultStatus(res)).decode()
    if status == "PGRES_FATAL_ERROR":
        state = pq.PQresultErrorField(res, PG_DIAG_SQLSTATE)
        pq.PQclear(res)
        return "ERROR " + (state.decode() if state else "unknown")
    return session.check(sql, res)


def attempt(session, sql):
    """The reply of a simple-protocol statement as the member cases print it."""
    return reply(raw_attempt(session, sql))


def change(b, step, sql):
    """B changes the catalogue and vacuums what the change left behind."""
    b.simple(step, sql)
    b.simple(step + " vacuum", MEMBER_VACUUM)


def restore(b):
    change(b, "restore", RESTORE_MEMBERS)


def with_peer(case):
    """Run case(a, b) with a second connection b to the same database.  When the
    case ends, a's transaction is rolled back and b restores the API functions."""
    def run(a):
        b = Session(DBNAME)
        try:
            return case(a, b)
        finally:
            if pq.PQtransactionStatus(a.conn) != PQTRANS_IDLE:
                pq.PQclear(pq.PQexec(a.conn, b"ROLLBACK"))
            restore(b)
            b.finish()
    return run


def in_block(a, sql):
    """The reply of one statement in a transaction that is rolled back."""
    a.simple("begin", "BEGIN")
    value = attempt(a, sql)
    a.simple("rollback", "ROLLBACK")
    return value


def capture(a, request, delivery=None):
    """BEGIN, arm, capture_write and COMMIT, then take; return the replies joined
    by slashes.  With a delivery the outcome comes from the reported parameter
    instead of take."""
    a.simple("begin", "BEGIN")
    if delivery:
        armed = raw_attempt(a, "SELECT txanchor.arm('%s', '%s')" % (request, delivery))
    else:
        armed = raw_attempt(a, "SELECT txanchor.arm('%s')" % request)
    written = attempt(a, "SELECT txanchor.capture_write('%s', 'op', 'payload')" % request)
    a.simple("commit", "COMMIT")
    if delivery:
        last = describe(report_outcome(a.parameter(REPORT), armed, request), request)
    else:
        last = attempt(a, "SELECT txanchor.take_commit_token('%s')" % request)
    return "%s/%s/%s" % (reply(armed), written, last)


def receipt(a, request, isolation="", during=None):
    """The same as capture for version 0.2.0, which keeps a receipt under the
    request ID, so every request ID of that database is new.  during(), if
    given, runs between arm and capture_write."""
    a.simple("begin", "BEGIN" + isolation)
    armed = attempt(a, "SELECT txanchor.arm('%s')" % request)
    if during:
        during()
    written = attempt(a, "SELECT txanchor.capture_write('%s', 'op', 'payload')" % request)
    a.simple("commit", "COMMIT")
    taken = attempt(a, "SELECT txanchor.take_commit_token('%s')" % request)
    return "%s/%s/%s" % (armed, written, taken)


DROP_ARM = "ALTER EXTENSION pg_txanchor DROP FUNCTION txanchor.arm(text)"
ADD_ARM = "ALTER EXTENSION pg_txanchor ADD FUNCTION txanchor.arm(text)"
DROP_WRITE = "ALTER EXTENSION pg_txanchor DROP FUNCTION txanchor.capture_write(text, text, text)"
ADD_WRITE = "ALTER EXTENSION pg_txanchor ADD FUNCTION txanchor.capture_write(text, text, text)"


def members_between(a, b):
    """M-1: between transactions, B removes arm(text), arm(text, text) with
    report delivery, and take_commit_token between COMMIT and take, and adds
    each back."""
    negotiate(a)
    shown = []
    for name, signature, delivery in (("arm", "txanchor.arm(text)", None),
                                      ("arm_report", "txanchor.arm(text, text)", "report")):
        capture(a, "m1-%s-warm" % name, delivery)
        change(b, "drop " + name, "ALTER EXTENSION pg_txanchor DROP FUNCTION " + signature)
        dropped = in_block(a, "SELECT txanchor.arm('m1-%s-dropped'%s)" % (
            name, ", 'report'" if delivery else ""))
        change(b, "add " + name, "ALTER EXTENSION pg_txanchor ADD FUNCTION " + signature)
        shown.append("%s_dropped=%s %s_added=%s" % (name, dropped, name,
                                                     capture(a, "m1-%s-added" % name, delivery)))
    capture(a, "m1-take-warm")
    a.simple("begin", "BEGIN")
    armed = attempt(a, "SELECT txanchor.arm('m1-take')")
    written = attempt(a, "SELECT txanchor.capture_write('m1-take', 'op', 'payload')")
    a.simple("commit", "COMMIT")
    change(b, "drop take",
           "ALTER EXTENSION pg_txanchor DROP FUNCTION txanchor.take_commit_token(text)")
    dropped = attempt(a, "SELECT txanchor.take_commit_token('m1-take')")
    change(b, "add take",
           "ALTER EXTENSION pg_txanchor ADD FUNCTION txanchor.take_commit_token(text)")
    shown.append("take_dropped=%s/%s/%s take_added=%s" % (armed, written, dropped,
                                                         capture(a, "m1-take-added")))
    return " ".join(shown)


def members_between_receipt(a, b):
    """M-1 for capture_write in version 0.2.0."""
    receipt(a, "m1r-warm")
    change(b, "drop write", DROP_WRITE)
    dropped = receipt(a, "m1r-dropped")
    change(b, "add write", ADD_WRITE)
    return "write_dropped=%s write_added=%s" % (dropped, receipt(a, "m1r-added"))


def members_in_transaction(a, b, tag, isolation):
    """M-2: B removes capture_write after A's arm and before A's first write, so
    A's transaction has no XID when it calls capture_write.  A new connection
    loads the library inside its first transaction, which arm refuses, so a
    capture that does that comes first."""
    receipt(a, "m2%s-warm" % tag)
    control = receipt(a, "m2%s-control" % tag, isolation)
    dropped = receipt(a, "m2%s-dropped" % tag, isolation,
                      lambda: change(b, "drop write", DROP_WRITE))
    return "control=%s dropped=%s" % (control, dropped)


def raw_result(raw, step):
    """Read up to ReadyForQuery; return the reply of the one result, or ERROR
    and the SQLSTATE."""
    value = None
    while True:
        kind_, body = raw.receive(step, errors=True)
        if kind_ == b"D":
            size = struct.unpack("!i", body[2:6])[0]
            value = None if size < 0 else body[6:6 + size].decode()
        elif kind_ == b"E":
            fields = {f[:1]: f[1:].decode(errors="replace") for f in body.split(b"\0") if f}
            value = "ERROR " + fields.get(b"C", "unknown")
        elif kind_ == b"Z":
            return reply(value)


def bind_then_execute(a, b, request, ddl):
    """Parse and Bind arm(text) in A's transaction block and flush; let B run ddl;
    then Execute and Sync."""
    a.simple("begin", "BEGIN")
    raw = RawProtocol(a)
    raw.send("bind arm", raw_parse("SELECT txanchor.arm($1)", 1),
             raw_bind([request.encode()]), RAW_FLUSH)
    raw.until("bind arm", b"2")
    if ddl:
        change(b, "change", ddl)
    raw.send("execute arm", raw_execute(""), RAW_SYNC)
    value = raw_result(raw, "execute arm")
    a.simple("rollback", "ROLLBACK")
    return value


def members_bind_execute(a, b):
    """M-3: B removes arm(text) between A's Bind and Execute; the control
    changes nothing."""
    capture(a, "m3-warm")
    dropped = bind_then_execute(a, b, "m3-dropped", DROP_ARM)
    restore(b)
    capture(a, "m3-control-warm")
    control = bind_then_execute(a, b, "m3-control", None)
    return "dropped=%s control=%s" % (dropped, control)


def members_unrelated(a, b):
    """M-5: invalidations that do not touch the API functions, a temporary
    table and ANALYZE in B, between two captures of A."""
    b.simple("table", "CREATE TABLE m5_stats(i integer)")
    b.simple("rows", "INSERT INTO m5_stats SELECT pg_catalog.generate_series(1, 100)")
    b.simple("vacuum", MEMBER_VACUUM)
    capture(a, "m5-warm")
    first = capture(a, "m5-first")
    b.simple("temp table", "CREATE TEMP TABLE m5_temp(i integer)")
    change(b, "analyze", "ANALYZE m5_stats")
    second = capture(a, "m5-second")
    change(b, "drop tables", "DROP TABLE m5_stats, m5_temp")
    return "first=%s second=%s" % (first, second)


def members_recreate(a, b):
    """M-6: B drops and creates the extension while A keeps arm(text) prepared,
    as a named protocol statement and with PREPARE.  EXECUTE is a statement of
    its own, so the arm it runs comes after an effect."""
    capture(a, "m6-warm")
    a.parse("parse arm", "m6_protocol", "SELECT txanchor.arm($1)", [])
    a.simple("prepare arm", "PREPARE m6_sql(text) AS SELECT txanchor.arm($1)")
    shown = []
    for state in ("before", "after"):
        if state == "after":
            b.simple("drop extension", "DROP EXTENSION pg_txanchor")
            change(b, "create extension", "CREATE EXTENSION pg_txanchor")
        for name, call in (("protocol", lambda r: a.execute_prepared("arm", "m6_protocol", [r])),
                           ("sql", lambda r: raw_attempt(a, "EXECUTE m6_sql('%s')" % r))):
            request = "m6-%s-%s" % (state, name)
            a.simple("begin", "BEGIN")
            armed = reply(call(request))
            written = attempt(a, "SELECT txanchor.capture_write('%s', 'op', 'payload')" % request)
            a.simple("commit", "COMMIT")
            shown.append("%s_%s=%s/%s/%s" % (state, name, armed, written, attempt(
                a, "SELECT txanchor.take_commit_token('%s')" % request)))
    a.simple("deallocate", "DEALLOCATE m6_sql")
    return " ".join(shown)


MOVES = (("set_schema", "ALTER FUNCTION txanchor.%s SET SCHEMA public"),
         ("rename", "ALTER SCHEMA txanchor RENAME TO txanchor_moved"))


def move(ddl, signature):
    return ddl % signature if "%s" in ddl else ddl


def members_moved_arm(a, b):
    """M-8, case (a): while A's transaction block is open, B
    moves arm(text) to schema public or renames schema txanchor; A then calls
    arm(text) and arm(text, text) by their old names."""
    shown = []
    for name, ddl in MOVES:
        capture(a, "m8a-%s-warm" % name)
        a.simple("begin", "BEGIN")
        change(b, name, move(ddl, "arm(text)"))
        first = attempt(a, "SELECT txanchor.arm('m8a-%s')" % name)
        second = attempt(a, "SELECT txanchor.arm('m8a-%s-report', 'report')" % name)
        a.simple("rollback", "ROLLBACK")
        restore(b)
        shown.append("%s=%s/%s" % (name, first, second))
    return " ".join(shown)


def members_moved_write(a, b):
    """M-8, case (b): the same for capture_write in version 0.2.0, moved after
    A's arm."""
    shown = []
    for name, ddl in MOVES:
        receipt(a, "m8b-%s-warm" % name)
        statement = move(ddl, "capture_write(text, text, text)")
        shown.append("%s=%s" % (name, receipt(a, "m8b-" + name, "",
                                              lambda: change(b, name, statement))))
        restore(b)
    return " ".join(shown)


def members_stale_name(a, b):
    """M-8, case (c): A last called arm(text) while it was in schema public; B
    moves it back to txanchor while A's block is open, and A calls it by the
    old name."""
    capture(a, "m8c-warm")
    change(b, "move out", "ALTER FUNCTION txanchor.arm(text) SET SCHEMA public")
    outside = in_block(a, "SELECT public.arm('m8c-outside')")
    a.simple("begin", "BEGIN")
    change(b, "move back", "ALTER FUNCTION public.arm(text) SET SCHEMA txanchor")
    stale = attempt(a, "SELECT public.arm('m8c-stale')")
    a.simple("rollback", "ROLLBACK")
    after = in_block(a, "SELECT txanchor.arm('m8c-after')")
    return "outside=%s stale=%s after=%s" % (outside, stale, after)


def members_moved_bind_execute(a, b):
    """M-8 between Bind and Execute: B moves arm(text) or renames the schema."""
    shown = []
    for name, ddl in MOVES:
        capture(a, "m8d-%s-warm" % name)
        shown.append("%s=%s" % (name, bind_then_execute(a, b, "m8d-" + name,
                                                         move(ddl, "arm(text)"))))
        restore(b)
    return " ".join(shown)


def members_user_function(a, b):
    """M-8e, case (e): B replaces a PL/pgSQL function of the application while
    A's block is open.  A runs the old body until its transaction ends."""
    body = ("CREATE OR REPLACE FUNCTION public.m8e_fn(text) RETURNS text LANGUAGE plpgsql "
            "AS $$BEGIN RETURN '%s:' || $1; END$$")
    change(b, "create", body % "old")
    warm = attempt(a, "SELECT public.m8e_fn('w')")
    a.simple("begin", "BEGIN")
    before = attempt(a, "SELECT public.m8e_fn('0')")
    change(b, "replace", body % "new")
    during = attempt(a, "SELECT public.m8e_fn('1')")
    a.simple("commit", "COMMIT")
    after = attempt(a, "SELECT public.m8e_fn('2')")
    change(b, "drop", "DROP FUNCTION public.m8e_fn(text)")
    return "warm=%s before=%s during=%s after=%s" % (warm, before, during, after)


def members_depend_locked(a, b):
    """M-9, case (d): A's REPEATABLE READ transaction reads pg_depend before arm,
    so A holds a lock on pg_depend, and B removes arm(text) between two arms."""
    capture(a, "m9-warm")
    a.simple("begin", "BEGIN ISOLATION LEVEL REPEATABLE READ")
    a.simple("read", "SELECT count(*) > 0 FROM pg_catalog.pg_depend")
    first = attempt(a, "SELECT txanchor.arm('m9-first')")
    change(b, "drop arm", DROP_ARM)
    second = attempt(a, "SELECT txanchor.arm('m9-second')")
    a.simple("rollback", "ROLLBACK")
    return "first=%s second=%s" % (first, second)


def members_queue_reset(a, b):
    """M-10: while A sleeps, B sends more invalidation messages than the queue
    holds and removes capture_write, so A's next lookup starts from a reset of
    its caches.  B then cancels A's sleep."""
    receipt(a, "m10-warm")
    pid = a.simple("pid", "SELECT pg_catalog.pg_backend_pid()")
    if pq.PQsendQueryParams(a.conn, b"SELECT pg_catalog.pg_sleep(60)", 0, None, None, None,
                            None, 0) != 1:
        fail("sleep", pq.PQerrorMessage(a.conn).decode(errors="replace").strip())
    b.simple("wait", "DO $$BEGIN FOR i IN 1..3000 LOOP "
             "PERFORM pg_catalog.pg_stat_clear_snapshot(); "
             "IF EXISTS (SELECT FROM pg_catalog.pg_stat_activity "
             "WHERE pid = %s AND wait_event = 'PgSleep') THEN RETURN; END IF; "
             "PERFORM pg_catalog.pg_sleep(0.01); END LOOP; "
             "RAISE EXCEPTION 'connection A does not sleep'; END$$" % pid)
    b.simple("flood", "DO $$BEGIN FOR i IN 1..1000 LOOP EXECUTE pg_catalog.format("
             "'CREATE TEMP TABLE m10_%s(i integer)', i); END LOOP; END$$")
    change(b, "drop write", DROP_WRITE)
    b.simple("cancel", "SELECT pg_catalog.pg_cancel_backend(%s)" % pid)
    while True:
        res = pq.PQgetResult(a.conn)
        if not res:
            break
        pq.PQclear(res)
    after = receipt(a, "m10-after")
    b.simple("discard", "DISCARD TEMP")
    restore(b)
    fresh = Session(DBNAME)
    try:
        receipt(fresh, "m10-final-warm")
        final = receipt(fresh, "m10-final")
    finally:
        fresh.finish()
    return "after=%s final=%s" % (after, final)


def members_prepared(a, b):
    """M-11: B removes capture_write in a prepared transaction, then commits it."""
    gid = "txa_members_m11"
    receipt(a, "m11-warm")
    b.simple("begin", "BEGIN")
    b.simple("drop write", DROP_WRITE)
    b.simple("prepare", "PREPARE TRANSACTION '%s'" % gid)
    try:
        prepared = receipt(a, "m11-prepared")
        change(b, "commit prepared", "COMMIT PREPARED '%s'" % gid)
        committed = receipt(a, "m11-committed")
    finally:
        if b.simple("left", "SELECT count(*) FROM pg_catalog.pg_prepared_xacts "
                    "WHERE gid = '%s'" % gid) != "0":
            b.simple("rollback prepared", "ROLLBACK PREPARED '%s'" % gid)
    return "prepared=%s committed=%s" % (prepared, committed)


M12_FUNCTIONS = 10


def members_many_functions(a, b):
    """M-12: ten more functions in schema txanchor than the API has, called in
    turn with the API, before and after B removes arm(text)."""
    change(b, "create", "DO $$BEGIN FOR i IN 1..%d LOOP EXECUTE pg_catalog.format("
           "'CREATE FUNCTION txanchor.m12_f%%s(text) RETURNS text LANGUAGE sql "
           "RETURN $1 || %%L', i, i); END LOOP; END$$" % M12_FUNCTIONS)
    calls = ["SELECT txanchor.m12_f%d('x')" % i for i in range(1, M12_FUNCTIONS + 1)]
    shown = []
    try:
        capture(a, "m12-warm")
        for round_ in range(2):
            others = [attempt(a, call) for call in calls]
            shown.append("round%d=%s/%s" % (round_, ",".join(others),
                                            capture(a, "m12-%d" % round_)))
        change(b, "drop arm", DROP_ARM)
        for call in calls:
            attempt(a, call)
        shown.append("dropped=" + in_block(a, "SELECT txanchor.arm('m12-dropped')"))
        change(b, "add arm", ADD_ARM)
        for call in calls:
            attempt(a, call)
        shown.append("added=" + capture(a, "m12-added"))
    finally:
        change(b, "drop functions", "DO $$BEGIN FOR i IN 1..%d LOOP EXECUTE pg_catalog.format("
               "'DROP FUNCTION txanchor.m12_f%%s(text)', i); END LOOP; END$$" % M12_FUNCTIONS)
    return " ".join(shown)


def members_failed_case(a, b):
    """A case that fails after B removed arm(text) in the middle of A's
    transaction.  The suite checks next that arm(text) is a member again."""
    a.simple("begin", "BEGIN")
    change(b, "drop arm", DROP_ARM)
    fail("deliberate", "this case fails on purpose after removing arm(text)")


# TXA-52, C3.  The extension parses again the whole text of arm, of every
# application DML statement in an armed transaction and of every utility
# statement in an armed transaction with application DML.  These cases record
# today's tokens and refusals for such texts in many forms.  Each text is used
# twice in a row, so that the second use finds it among the remembered texts
# once the extension keeps what a parse of a text found.  Every case runs in a
# new backend, which has remembered nothing.  The database and its tables come
# from pg_txanchor_pipeline.sql.

C3_LONG = "txa_c3_" + "x" * 63
C3_VACUUM = MEMBER_VACUUM + (", pg_catalog.pg_index, pg_catalog.pg_constraint, "
                             "pg_catalog.pg_rewrite, pg_catalog.pg_attrdef")
C3_UPDATE = "UPDATE txa_c3 SET v = '%s' WHERE id = 1"


def c3_query(session, step, sql):
    """Send sql as one simple query.  Return the reply of every result with one
    row of one column, ERROR and the SQLSTATE of an error, and nothing for other
    results, joined by +."""
    if not pq.PQsendQuery(session.conn, sql.encode()):
        fail(step, pq.PQerrorMessage(session.conn).decode(errors="replace").strip())
    shown = []
    while True:
        res = pq.PQgetResult(session.conn)
        if not res:
            return "+".join(shown)
        status = pq.PQresStatus(pq.PQresultStatus(res)).decode()
        if status == "PGRES_FATAL_ERROR":
            state = pq.PQresultErrorField(res, PG_DIAG_SQLSTATE)
            shown.append("ERROR " + (state.decode() if state else "unknown"))
        elif status == "PGRES_TUPLES_OK" and pq.PQntuples(res) == 1 and pq.PQnfields(res) == 1:
            shown.append(reply(pq.PQgetvalue(res, 0, 0).decode()))
        elif status not in OK_STATUSES:
            shown.append(status)
        pq.PQclear(res)


def c3_execute(session, step, name, values):
    """Execute a prepared statement; return ERROR and the SQLSTATE of an error,
    otherwise nothing."""
    array = (ctypes.c_char_p * len(values))(*[v.encode() for v in values])
    res = pq.PQexecPrepared(session.conn, name.encode(), len(values), array, None, None, 0)
    status = pq.PQresStatus(pq.PQresultStatus(res)).decode()
    if status == "PGRES_FATAL_ERROR":
        state = pq.PQresultErrorField(res, PG_DIAG_SQLSTATE)
        pq.PQclear(res)
        return "ERROR " + (state.decode() if state else "unknown")
    session.check(step, res)
    return ""


def c3_setup(session):
    """Load the library and look up what an armed transaction needs, without an
    armed transaction, so that nothing is remembered yet: arm outside a block
    stops before it looks at its text, and DML outside an armed transaction is
    not looked at.  Vacuum the catalogues, so that no lookup of this new backend
    can prune a page or set a hint bit and write WAL before arm.  Notices are
    kept in session.notices."""
    session.collect_notices()
    load(session)
    session.simple("vacuum", C3_VACUUM)
    session.simple("warm arm", "SELECT txanchor.arm('c3-warm')")
    session.simple("warm update", C3_UPDATE % "warm")
    session.simple("warm long", "UPDATE %s SET v = 'warm' WHERE id = 1" % C3_LONG)
    session.simple("warm take", "SELECT txanchor.take_commit_token('c3-warm')")


def c3_capture(session, request, statements, arm=None, commit="COMMIT"):
    """One armed transaction: BEGIN, the arm text (a plain call by default),
    each statement, the COMMIT text and take, each its own simple query.  A
    statement is a text or the name and values of a prepared statement.  Return
    the replies of arm, of the statements that have one, of COMMIT if it has one,
    and of take, joined by /."""
    session.simple("begin", "BEGIN")
    shown = [c3_query(session, "arm", arm or "SELECT txanchor.arm('%s')" % request)]
    for i, statement in enumerate(statements):
        if isinstance(statement, str):
            shown.append(c3_query(session, "statement %d" % i, statement))
        else:
            shown.append(c3_execute(session, "statement %d" % i, *statement))
    shown.append(c3_query(session, "commit", commit))
    shown.append(c3_query(session, "take", "SELECT txanchor.take_commit_token('%s')" % request))
    return "/".join(value for value in shown if value)


def c3_twice(session, request, statements, arm=None, commit="COMMIT"):
    return ",".join(c3_capture(session, request, statements, arm, commit) for _ in range(2))


def c3_arm_texts(session):
    """P-1: the text of arm with spaces, comments and line breaks around the
    call, with one and with two semicolons, before a second statement, after
    BEGIN in one text, and arm after a BEGIN that ends a text of two
    statements.  Each text arms twice in a row, each time with the same
    UPDATE."""
    c3_setup(session)
    update = C3_UPDATE % "p1"
    take = "SELECT txanchor.take_commit_token('c3-p1')"
    shown = []
    for label, text in (("plain", "SELECT txanchor.arm('c3-p1')"),
                        ("comments", "  /* lead */ SELECT txanchor.arm('c3-p1') -- tail"),
                        ("lines", "\n\tSELECT txanchor.arm('c3-p1')\n\t/* tail */\n"),
                        ("semicolon", "SELECT txanchor.arm('c3-p1');"),
                        ("semicolons", "SELECT txanchor.arm('c3-p1');;"),
                        ("second", "SELECT txanchor.arm('c3-p1'); SELECT 1")):
        shown.append("%s=%s" % (label, c3_twice(session, "c3-p1", [update], arm=text)))
    for label, begin, arm in (("begin-and-arm", "BEGIN; SELECT txanchor.arm('c3-p1')", None),
                              ("select-and-begin", "SELECT 1; BEGIN",
                               "SELECT txanchor.arm('c3-p1')")):
        verdicts = []
        for _ in range(2):
            replies = [c3_query(session, "begin", begin)]
            if arm:
                replies.append(c3_query(session, "arm", arm))
            replies.append(c3_query(session, "update", update))
            replies.append(c3_query(session, "commit", "COMMIT"))
            replies.append(c3_query(session, "take", take))
            verdicts.append("/".join(value for value in replies if value))
        shown.append("%s=%s" % (label, ",".join(verdicts)))
    return " ".join(shown)


def c3_dml_texts(session):
    """P-2: application DML in different spellings, with a qualified and a quoted
    name, into a table of another schema, the shapes the extension refuses
    (WITH, ON CONFLICT, INSERT ... SELECT, UPDATE ... FROM, DELETE ... USING)
    and DML before a second statement.  Each text runs twice, in two rounds;
    the rows are removed after each round outside any armed transaction."""
    c3_setup(session)
    shown = []
    for label, statements in (
            ("insert", ["INSERT INTO txa_c3 VALUES (101, 'a')",
                        "DELETE FROM txa_c3 WHERE id = 101"]),
            ("lower", ["insert into public.txa_c3 values (102, 'b');",
                       "delete from public.txa_c3 where id = 102;"]),
            ("quoted", ["/*c*/ INSERT INTO \"txa_c3\" (id, v) VALUES (103, 'c') -- tail",
                        "/*c*/ DELETE FROM \"txa_c3\" WHERE id = 103 -- tail"]),
            ("schema", ["INSERT INTO txa_c3_other.txa_c3 VALUES (104, 'd')",
                        "DELETE FROM txa_c3_other.txa_c3 WHERE id = 104"]),
            ("update", [C3_UPDATE % "e"]),
            ("with", ["WITH x AS (SELECT 1) INSERT INTO txa_c3 VALUES (105, 'f')"]),
            ("conflict", ["INSERT INTO txa_c3 VALUES (106, 'g') ON CONFLICT DO NOTHING"]),
            ("select", ["INSERT INTO txa_c3 SELECT 107, 'h'"]),
            ("from", ["UPDATE txa_c3 SET v = 'i' FROM (SELECT 1) s WHERE txa_c3.id = 1"]),
            ("using", ["DELETE FROM txa_c3 USING (SELECT 1) s WHERE txa_c3.id = 999"]),
            ("second", ["INSERT INTO txa_c3 VALUES (108, 'j'); SELECT 1"])):
        verdicts = []
        for _ in range(2):
            verdicts.extend(c3_capture(session, "c3-p2", [statement])
                            for statement in statements)
            session.simple("clean", "DELETE FROM txa_c3 WHERE id > 100")
        shown.append("%s=%s" % (label, ",".join(verdicts)))
    return " ".join(shown)


def c3_commit_texts(session):
    """P-3: COMMIT spelled COMMIT, commit;, /*c*/ COMMIT, END and COMMIT AND NO
    CHAIN, then COMMIT again and right after it COMMIT; SELECT 1, whose start is
    the text COMMIT, while that text is among the seven texts used so far; then
    SAVEPOINT a and RELEASE a in an armed transaction.  Each twice in a row."""
    c3_setup(session)
    update = C3_UPDATE % "p3"
    shown = []
    for label, commit in (("upper", "COMMIT"), ("lower", "commit;"),
                          ("comment", "/*c*/ COMMIT"), ("end", "END"),
                          ("chain", "COMMIT AND NO CHAIN"), ("again", "COMMIT"),
                          ("second", "COMMIT; SELECT 1")):
        shown.append("%s=%s" % (label, c3_twice(session, "c3-p3", [update], commit=commit)))
    shown.append("savepoint=%s" % c3_twice(session, "c3-p3",
                                           [update, "SAVEPOINT a", update, "RELEASE a"]))
    return " ".join(shown)


def c3_search_path(session):
    """P-4: the same INSERT text in an armed transaction four times: into
    txa_c3_p4, after a change of search_path, after the table is renamed and a
    new one created under its name, and after that table is dropped and created
    again.  Then the rows of each table."""
    c3_setup(session)
    insert = "INSERT INTO txa_c3_p4 VALUES (401, 'p4')"
    shown = ["public=%s" % c3_capture(session, "c3-p4", [insert])]
    session.simple("path", "SET search_path = txa_c3_other, public")
    shown.append("path=%s" % c3_capture(session, "c3-p4", [insert]))
    session.simple("reset path", "RESET search_path")
    session.simple("rename", "ALTER TABLE txa_c3_p4 RENAME TO txa_c3_p4_old")
    session.simple("create", "CREATE TABLE txa_c3_p4(id integer PRIMARY KEY, v text)")
    session.simple("vacuum", C3_VACUUM)
    shown.append("renamed=%s" % c3_capture(session, "c3-p4", [insert]))
    session.simple("drop", "DROP TABLE txa_c3_p4")
    session.simple("create again", "CREATE TABLE txa_c3_p4(id integer PRIMARY KEY, v text)")
    session.simple("vacuum", C3_VACUUM)
    shown.append("recreated=%s" % c3_capture(session, "c3-p4", [insert]))
    shown.append("rows=%s" % ",".join(session.row(
        "rows", "SELECT (SELECT count(*) FROM public.txa_c3_p4), "
        "(SELECT count(*) FROM txa_c3_other.txa_c3_p4), "
        "(SELECT count(*) FROM txa_c3_p4_old)")))
    return " ".join(shown)


def c3_backslash_quote(session):
    """P-5: a prepared INSERT with E'\\'' in its text, executed in an armed
    transaction twice, after backslash_quote is turned off and after it is
    reset.  The extension parses the text again at every execution, and with
    backslash_quote off that parse fails."""
    c3_setup(session)
    session.parse("parse", "c3_p5", "INSERT INTO txa_c3 VALUES ($1::integer, E'\\'' || $2)", [])
    shown = []
    for label, value, setting in (("first", "501", None), ("second", "502", None),
                                  ("off", "503", "SET backslash_quote = off"),
                                  ("reset", "504", "RESET backslash_quote")):
        if setting:
            session.simple("setting", setting)
        shown.append("%s=%s" % (label, c3_capture(session, "c3-p5", [("c3_p5", [value, "x"])])))
    shown.append("rows=%s" % session.simple(
        "rows", "SELECT count(*) FROM txa_c3 WHERE id > 500 AND v = pg_catalog.chr(39) || 'x'"))
    session.simple("clean", "DELETE FROM txa_c3 WHERE id > 100")
    return " ".join(shown)


def c3_many_texts(session):
    """P-6: ten prepared INSERT texts that differ only in a comment, run in turn
    twice in armed transactions, more texts than the extension keeps, then one
    of them three times with other values."""
    c3_setup(session)
    for n in range(10):
        session.parse("parse %d" % n, "c3_p6_%d" % n,
                      "INSERT INTO txa_c3 VALUES ($1::integer, $2) /* text %d */" % n, [])
    verdicts = []
    for r in range(2):
        verdicts.extend(c3_capture(session, "c3-p6",
                                   [("c3_p6_%d" % n, [str(600 + 20 * n + r), "v"])])
                        for n in range(10))
    verdicts.extend(c3_capture(session, "c3-p6", [("c3_p6_0", [str(900 + k), "value %d" % k])])
                    for k in range(3))
    rows = session.simple("rows", "SELECT count(*) FROM txa_c3 WHERE id > 100")
    session.simple("clean", "DELETE FROM txa_c3 WHERE id > 100")
    return "texts=%s rows=%s" % (rounds(verdicts), rows)


def c3_long_run(session, request, text, counts, verdicts):
    """An armed transaction with one UPDATE text; append the number of notices
    about the truncated identifier that the UPDATE produced, and the replies."""
    session.simple("begin", "BEGIN")
    armed = c3_query(session, "arm", "SELECT txanchor.arm('%s')" % request)
    del session.notices[:]
    updated = c3_query(session, "update", text)
    counts.append(str(sum('"%s"' % C3_LONG in notice for notice in session.notices)))
    c3_query(session, "commit", "COMMIT")
    taken = c3_query(session, "take", "SELECT txanchor.take_commit_token('%s')" % request)
    verdicts.append("/".join(value for value in (armed, updated, taken) if value))


def c3_long_identifier(session):
    """P-7: in a new backend, one armed UPDATE text with an identifier longer
    than 63 bytes runs four times.  PostgreSQL's parse of each run sends one
    notice that the identifier is truncated, and every parse by the extension
    sends one more.  Before the third run, one armed transaction runs eight
    other UPDATE texts, so that the backend has used more than eight texts."""
    c3_setup(session)
    text = "UPDATE %s SET v = 'p7' WHERE id = 1" % C3_LONG
    counts, verdicts = [], []
    for _ in range(2):
        c3_long_run(session, "c3-p7", text, counts, verdicts)
    verdicts.append(c3_capture(session, "c3-p7", [C3_UPDATE % ("p7-%d" % i) for i in range(8)]))
    for _ in range(2):
        c3_long_run(session, "c3-p7", text, counts, verdicts)
    return "notices=%s tokens=%s" % (",".join(counts), rounds(verdicts))


def c3_text_lengths(session):
    """P-8: armed UPDATE texts with an identifier longer than 63 bytes, padded
    by a comment to 1023, 1024 and 1025 bytes, and one with a backslash before
    a quote in its comment.  Each runs twice in a row; the notices of each run."""
    c3_setup(session)
    head = "UPDATE %s SET v = 'p8' WHERE id = 1 /* " % C3_LONG
    texts = []
    for size in (1023, 1024, 1025):
        text = head + "x" * (size - len(head) - 3) + " */"
        if len(text.encode()) != size:
            fail("text size", "the text has %d bytes, not %d" % (len(text.encode()), size))
        texts.append((str(size), text))
    texts.append(("quote", head + "\\' */"))
    shown, verdicts = [], []
    for label, text in texts:
        counts = []
        for _ in range(2):
            c3_long_run(session, "c3-p8", text, counts, verdicts)
        shown.append("%s=%s" % (label, ",".join(counts)))
    return "%s tokens=%s" % (" ".join(shown), rounds(verdicts))


def c3_rule(session):
    """P-9: an INSERT that a DO INSTEAD rule turns into an UPDATE of another
    table, twice in a row in an armed transaction."""
    c3_setup(session)
    return "rule=%s" % c3_twice(session, "c3-p9", ["INSERT INTO txa_c3_rule VALUES (1, 'p9')"])


NEGOTIATE_STATE = ("SELECT txanchor.negotiate()::pg_catalog.jsonb #>> "
                   "'{contracts,txa-physical/1,state}'")


def negotiate_extended_first(s):
    """TXA-60: the connection's first message is the negotiation statement in the
    extended protocol.  After a lazy load, after a load at session start
    (session_preload_libraries) and, on a server with pg_txanchor in
    shared_preload_libraries, after a Parse that came before the first hook, the
    backend cannot prove an extended BEGIN.  A statement in the extended protocol
    does not end that state; one top-level statement in the simple protocol does,
    and the block that follows arms."""
    request = "ng-libpq-extended-first"
    first = s.extended("first", NEGOTIATE_STATE, [])
    second = s.extended("second", NEGOTIATE_STATE, [])
    s.simple("simple", "SELECT 1")
    third = s.extended("after simple", NEGOTIATE_STATE, [])
    s.extended("begin", "BEGIN", [])
    armed = s.extended("arm", "SELECT txanchor.arm($1)", [request])
    s.simple("rollback", "ROLLBACK")
    taken = s.simple("take", "SELECT txanchor.take_commit_token('%s')" % request)
    return "first=%s second=%s after_simple=%s arm=%s take=%s" % (first, second, third, armed, taken)


NEGOTIATE = "SELECT txanchor.negotiate()"
# A FunctionCall result needs its room: twice the bound of the document.
NEGOTIATE_ROOM = 2048


def negotiated(document):
    """The state of the one contract identifier in an answer of negotiate(), and
    whether the answer offers the capability word token-report."""
    answer = json.loads(document)
    return (answer["contracts"]["txa-physical/1"]["state"],
            "offered" if "token-report" in answer["capabilities"] else "absent")


def report_reply(armed):
    """ARMED:<sequence> for a reply of arm(text, text) that armed with report,
    else the reply."""
    if armed is not None and armed.startswith("ARMED:") and kind(armed) == "ARMED":
        return "ARMED:<sequence>"
    return armed


def negotiate_report(first):
    """TXA-60: the capability word token-report says that this backend can publish
    the value, so it agrees with what arm(text, 'report') answers about the
    delivery.  The connection's first message is the negotiation, sent by
    `first`; it loads the library unless the backend has it already.  The
    block that follows opens with a simple BEGIN."""
    def case(s):
        state, word = negotiated(first(s))
        return "state=%s word=%s report=%s" % (
            state, word, report_reply(report_rollback(s, "ng-libpq-report")))
    return case


def negotiate_report_preloaded(s):
    """TXA-60: the same agreement on a backend that loaded the library at session
    start (session_preload_libraries).  The report arm comes first: without the
    preload it would load the library inside its block and answer LATE_LOAD."""
    report = report_reply(report_rollback(s, "ng-libpq-report-preloaded"))
    state, word = negotiated(s.simple("negotiate", NEGOTIATE))
    return "report=%s state=%s word=%s" % (report, state, word)


def negotiate_report_walsender(s):
    """TXA-60: a logical walsender runs SQL without the message watch.  It cannot
    publish the value, so its answer has no capability word; report_walsender
    shows that arm(text, 'report') refuses there and that arm(text) arms."""
    state, word = negotiated(s.simple("negotiate", NEGOTIATE))
    return "state=%s word=%s %s" % (state, word, report_walsender(s))


def negotiate_fastpath_first(s):
    """TXA-60: the library loads in a FunctionCall message.  No portal runs
    there, so the load leaves the backend unproved, and another FunctionCall
    does not end that state; one top-level statement in the simple protocol
    does.  The lookup of the function is such a statement, but it comes before
    the load.  The capability word does not depend on the state."""
    function = s.oid("negotiate oid", "txanchor.negotiate()")
    first, word = negotiated(s.fastpath("first", function, room=NEGOTIATE_ROOM).decode())
    second, _ = negotiated(s.fastpath("second", function, room=NEGOTIATE_ROOM).decode())
    report = report_reply(report_rollback(s, "ng-libpq-fastpath"))
    third, _ = negotiated(s.fastpath("after simple", function, room=NEGOTIATE_ROOM).decode())
    return "first=%s second=%s word=%s report=%s after_simple=%s" % (first, second, word, report,
                                                                    third)


def negotiate_first_block_arm(s):
    """TXA-60: the connection's first statements are a simple BEGIN and arm.
    A backend that has the library by then arms: one that loaded it at session
    start (session_preload_libraries) or inherited it from the postmaster
    (shared_preload_libraries).  Without a preload, arm is the statement that
    loads the library, inside the block, and refuses with LATE_LOAD: the two
    answers tell a backend with a preload from one without it."""
    s.simple("begin", "BEGIN")
    armed = s.simple("arm", "SELECT txanchor.arm('ng-libpq-first-block')")
    s.simple("rollback", "ROLLBACK")
    return "arm=%s" % armed


def negotiate_session_preload(s):
    """TXA-60: negotiate_extended_first on a backend that loaded the library at
    session start (session_preload_libraries).  The block in front of it shows
    that load: opened in the extended protocol as the connection's first
    message, it is refused for the protocol.  A backend without the preload
    would load the library inside that block and answer LATE_LOAD."""
    s.extended("first begin", "BEGIN", [])
    armed = s.extended("first arm", "SELECT txanchor.arm($1)", ["ng-libpq-session-preload"])
    s.extended("first rollback", "ROLLBACK", [])
    return "first_block_arm=%s %s" % (armed, negotiate_extended_first(s))


def negotiation_statement():
    """The negotiation statement of the laboratory client."""
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                    "lab"))
    import negotiation
    return negotiation.NEGOTIATE_SQL


def negotiate_search_path(s):
    """TXA-60: the negotiation statement of the laboratory client does not depend
    on search_path.  A schema in front of pg_catalog has an operator
    <= (integer, integer) that answers false for every pair, and an unqualified
    <= resolves to it.  The statement still applies its bound with the operator
    of pg_catalog and returns the document that the plain call returns.
    Everything that the case creates is rolled back."""
    statement = negotiation_statement()
    s.simple("begin", "BEGIN")
    s.simple("schema", "CREATE SCHEMA ng_operators")
    s.simple("function", "CREATE FUNCTION ng_operators.never(integer, integer) RETURNS boolean "
             "LANGUAGE sql IMMUTABLE RETURN false")
    s.simple("operator", "CREATE OPERATOR ng_operators.<= (LEFTARG = integer, RIGHTARG = integer, "
             "FUNCTION = ng_operators.never)")
    s.simple("path", "SET LOCAL search_path = ng_operators, pg_catalog")
    other = s.simple("unqualified", "SELECT 1 <= 2")
    row = s.row("statement", statement)
    plan = " ".join(s.rows("plan", "EXPLAIN (VERBOSE, COSTS OFF) " + statement))
    plain = s.simple("plain", NEGOTIATE)
    s.simple("rollback", "ROLLBACK")
    return "unqualified_operator=%s document=%s octets=%s plan=%s" % (
        "other" if other == "f" else "pg_catalog",
        "same" if row[0] == plain else "differs",
        "same" if row[1] == str(len(plain.encode())) else "differ",
        "bounded" if "OPERATOR(pg_catalog.<=) 8192" in plan else "unbounded")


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
    "domain-bind-before-begin": domain_bind_before_begin,
    "domain-bind-synced-control": lambda s: domain_bind_before_begin(s, sync=True),
    "inet-bind-before-begin": lambda s: domain_bind_before_begin(s, inet=True),
    "inet-bind-synced-control": lambda s: domain_bind_before_begin(s, sync=True, inet=True),
    "generic-bind-before-arm": generic_bind_before_arm,
    "utility-bind-before-begin": utility_bind_before_begin,
    "utility-bind-synced-control": lambda s: utility_bind_before_begin(s, sync=True),
    # For a one-off check on a server with pg_txanchor in shared_preload_libraries.
    "preload-empty-before-simple-begin": lambda s: before_simple_begin(s, EMPTY_BOUND, None,
                                                                       first="parse"),
    "preload-bind-before-first-hook": bind_before_first_hook,
    "preload-bind-before-first-hook-synced": lambda s: bind_before_first_hook(s, sync=True),
    "fastpath-after-arm": lambda s: fastpath_in_transaction(s, 30, "armed"),
    "fastpath-pending-result": lambda s: fastpath_in_transaction(s, 31, "pending"),
    "fastpath-own-transaction": lambda s: fastpath_in_transaction(s, 32, "own"),
    "fastpath-before-arm": fastpath_before_arm,
    "fastpath-before-arm-extended": lambda s: fastpath_before_arm(s, extended=True),
    "fastpath-arm-before-arm": lambda s: fastpath_before_arm(s, call_arm=True),
    "fastpath-before-extended-begin": fastpath_before_extended_begin,
    "fastpath-before-extended-begin-commit": lambda s: fastpath_before_extended_begin(s, commit=True),
    "fastpath-xid-probe": fastpath_xid_probe,
    "fastpath-take": fastpath_take,
    "fastpath-before-load": fastpath_before_load,
    "lo-read-after-arm": lo_read_after_arm,
    "deferred-sync-control": deferred_sync_control,
    "notify-before-take": lambda s: interrupt_before_take(s, 80, "notify"),
    "notify-after-rollback-before-take": lambda s: interrupt_before_take(
        s, 81, "notify", end="ROLLBACK"),
    "catchup-before-take": lambda s: interrupt_before_take(s, 82, "catchup"),
    "empty-query-before-take": lambda s: client_transaction_before_take(s, 83, "empty-query"),
    "held-execute-before-take": lambda s: client_transaction_before_take(s, 84, "held-execute"),
    "failed-bind-notify-before-take": lambda s: interrupt_before_take(
        s, 85, "notify", label="failed-bind-notify", failed_message=True),
    "failed-bind-empty-query-before-take": lambda s: client_transaction_before_take(
        s, 86, "empty-query", label="failed-bind-empty-query", failed_message=True),
    "notify-before-ready": lambda s: notify_before_ready(s, 87),
    "failed-bind-in-savepoint": failed_bind_in_savepoint,
    "savepoint-rollback-before-arm": lambda s: failed_bind_in_savepoint(s, bind=False),
    "savepoint-release-control": lambda s: failed_bind_in_savepoint(s, bind=False,
                                                                     rollback=False),
    "folded-arm-after-bound-arm": folded_arm_after_bound_arm,
    "named-empty-after-proved": named_empty_after_proved,
    "unnamed-parse-before-arm": lambda s: unnamed_parse_before_arm(s, "replace"),
    "unnamed-close-before-arm": lambda s: unnamed_parse_before_arm(s, "close"),
    "unnamed-keep-before-arm": lambda s: unnamed_parse_before_arm(s, "keep"),
    "unnamed-unbound-named-same-text": unnamed_unbound_named_same_text,
    "named-parse-closed-before-begin": named_parse_closed_before_begin,
    "named-parse-after-arm": lambda s: parse_after_arm(s, 70, "pl_after_arm_inet"),
    "unnamed-parse-after-arm": lambda s: parse_after_arm(s, 71, ""),
    "begin-variants": begin_variants,
    "describe-stale-before-begin": lambda s: describe_before_begin(s, True),
    "describe-valid-before-begin": lambda s: describe_before_begin(s, False),
    "describe-stale-in-block": lambda s: describe_before_begin(s, True, in_block=True),
    "describe-valid-in-block": lambda s: describe_before_begin(s, False, in_block=True),
    "varchar-parameter-arm": lambda s: typed_parameter_arm(s, [VARCHAROID]),
    "text-parameter-arm": lambda s: typed_parameter_arm(s, [TEXTOID]),
    "untyped-parameter-arm": lambda s: typed_parameter_arm(s, []),
    "varchar-unnamed-arm": lambda s: varchar_unnamed(s, "arm"),
    "varchar-unnamed-write": lambda s: varchar_unnamed(s, "write"),
    "varchar-unnamed-take": lambda s: varchar_unnamed(s, "take"),
    "explain-bind-before-arm": lambda s: utility_bind_before_arm(
        s, "EXPLAIN SELECT '1'::pg_catalog.int4"),
    "declare-bind-before-arm": lambda s: utility_bind_before_arm(
        s, "DECLARE pl_utility_cursor CURSOR FOR SELECT '1'::pg_catalog.int4"),
    "create-table-as-bind-before-arm": lambda s: utility_bind_before_arm(
        s, "CREATE TABLE pl_utility_ctas AS SELECT '1'::pg_catalog.int4 AS id"),
    "named-explain-stale-bind-before-arm": named_utility_stale_bind,
    "call-bind-before-arm": lambda s: utility_bind_before_arm(
        s, "CALL pl_utility_call('1'::pg_catalog.int4)",
        setup="CREATE PROCEDURE pl_utility_call(i integer) LANGUAGE sql BEGIN ATOMIC END",
        teardown="DROP PROCEDURE pl_utility_call(integer)"),
    "explain-parse-before-arm": lambda s: utility_bind_before_arm(
        s, "EXPLAIN SELECT '1'::pg_catalog.int4", bind=False),
    "set-bind-before-arm": lambda s: utility_bind_before_arm(
        s, "SET application_name = 'pl-utility-set'"),
    "multi-statement-write-first": lambda s: multi_statement_write(s, False),
    "multi-statement-write-last": lambda s: multi_statement_write(s, True),
    "long-call-texts": long_call_texts,
    "report-unreported-take": report_unreported_take,
    "report-connect-option": report_connect_option,
    "report-simple": report_simple,
    "report-extended": report_extended,
    "report-pipeline": report_pipeline,
    "report-two-before-sync": report_two_before_sync,
    "report-pipeline-take": report_pipeline_take,
    "report-fastpath-arm": report_fastpath_arm,
    "report-fastpath-in-block": report_fastpath_in_block,
    "report-late-load": report_late_load,
    "report-identity-change": report_identity_change,
    "report-commit-failure": report_commit_failure,
    "report-walsender": report_walsender,
    "report-cleared-before-sync": report_cleared_before_sync,
    "report-role-before-sync": report_role_before_sync,
    "members-between": with_peer(members_between),
    "members-between-receipt": with_peer(members_between_receipt),
    "members-in-transaction-rc": with_peer(
        lambda a, b: members_in_transaction(a, b, "rc", " ISOLATION LEVEL READ COMMITTED")),
    "members-in-transaction-rr": with_peer(
        lambda a, b: members_in_transaction(a, b, "rr", " ISOLATION LEVEL REPEATABLE READ")),
    "members-bind-execute": with_peer(members_bind_execute),
    "members-unrelated": with_peer(members_unrelated),
    "members-recreate": with_peer(members_recreate),
    "members-moved-arm": with_peer(members_moved_arm),
    "members-moved-write": with_peer(members_moved_write),
    "members-stale-name": with_peer(members_stale_name),
    "members-moved-bind-execute": with_peer(members_moved_bind_execute),
    "members-user-function": with_peer(members_user_function),
    "members-depend-locked": with_peer(members_depend_locked),
    "members-queue-reset": with_peer(members_queue_reset),
    "members-prepared": with_peer(members_prepared),
    "members-many-functions": with_peer(members_many_functions),
    "members-failed-case": with_peer(members_failed_case),
    "c3-arm-texts": c3_arm_texts,
    "c3-dml-texts": c3_dml_texts,
    "c3-commit-texts": c3_commit_texts,
    "c3-search-path": c3_search_path,
    "c3-backslash-quote": c3_backslash_quote,
    "c3-many-texts": c3_many_texts,
    "c3-long-identifier": c3_long_identifier,
    "c3-text-lengths": c3_text_lengths,
    "c3-rule": c3_rule,
    "negotiate-extended-first": negotiate_extended_first,
    "negotiate-session-preload": negotiate_session_preload,
    "negotiate-fastpath-first": negotiate_fastpath_first,
    "negotiate-report-simple": negotiate_report(lambda s: s.simple("negotiate", NEGOTIATE)),
    "negotiate-report-extended": negotiate_report(lambda s: s.extended("negotiate", NEGOTIATE, [])),
    "negotiate-report-session-preload": negotiate_report_preloaded,
    "negotiate-report-walsender": negotiate_report_walsender,
    "negotiate-session-preload-arm": negotiate_first_block_arm,
    "negotiate-first-block-arm": negotiate_first_block_arm,
    "negotiate-search-path": negotiate_search_path,
}

# The connection option of the cases whose backend loads the library at session
# start.  Each of them has an answer that a backend without the preload does
# not give, so a case that loses the option fails.
SESSION_PRELOAD = "options='-c session_preload_libraries=pg_txanchor'"

# Cases that connect with extra connection parameters.
CONNECT_OPTIONS = {
    "report-connect-option":
        "options='-c pg_txanchor.commit_token=R1:1:forged:TXA1 -c pg_txanchor.other=1'",
    "report-walsender": "replication=database",
    "negotiate-session-preload": SESSION_PRELOAD,
    "negotiate-session-preload-arm": SESSION_PRELOAD,
    "negotiate-report-session-preload": SESSION_PRELOAD,
    "negotiate-report-walsender": "replication=database",
}

# Cases whose messages go to the socket directly need a connection without encryption.
RAW_CASES = {"fastpath-before-extended-begin", "fastpath-before-extended-begin-commit",
             "notify-before-take", "notify-after-rollback-before-take", "catchup-before-take",
             "held-execute-before-take", "failed-bind-notify-before-take",
             "failed-bind-empty-query-before-take", "notify-before-ready",
             "generic-bind-before-arm",
             "utility-bind-before-begin", "utility-bind-synced-control",
             "preload-bind-before-first-hook", "preload-bind-before-first-hook-synced",
             "failed-bind-in-savepoint", "savepoint-rollback-before-arm",
             "savepoint-release-control", "folded-arm-after-bound-arm",
             "unnamed-close-before-arm", "named-parse-closed-before-begin",
             "describe-stale-before-begin", "describe-valid-before-begin",
             "describe-stale-in-block", "describe-valid-in-block", "explain-bind-before-arm",
             "declare-bind-before-arm", "create-table-as-bind-before-arm",
             "named-explain-stale-bind-before-arm", "call-bind-before-arm",
             "explain-parse-before-arm",
             "set-bind-before-arm", "members-bind-execute", "members-moved-bind-execute"}


def main():
    global DBNAME
    if len(sys.argv) != 3 or sys.argv[2] not in CASES:
        raise SystemExit("usage: libpq_protocol_client.py DBNAME {%s}" % ",".join(CASES))
    DBNAME = sys.argv[1]
    session = Session(sys.argv[1], "sslmode=disable gssencmode=disable"
                      if sys.argv[2] in RAW_CASES else CONNECT_OPTIONS.get(sys.argv[2], ""))
    try:
        print(CASES[sys.argv[2]](session))
    finally:
        session.finish()


if __name__ == "__main__":
    main()
