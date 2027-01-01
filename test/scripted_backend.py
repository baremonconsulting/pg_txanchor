"""A scripted backend for the tests of the reference client that need no server.

Backend stands for one server process at the end of a connection.  It answers the statements of
lab/contract_sql.py and of both workloads as PostgreSQL does, as far as the client can see: the
document that comes with an answer names the incarnation of this backend, BEGIN, COMMIT and errors
move its transaction state, and a COMMIT without a transaction is acknowledged with a warning.  A
test replaces single answers.  The connection has a real socket, so that shutting it down ends a
statement that would block.

Client is the laboratory's own client; only the connections that it opens are scripted.  load() gives
every test the same modules, with a stand-in for psycopg2 on a host without it: a class loaded twice
would be two classes."""

import importlib
import importlib.util
import inspect
import json
import linecache
import re
import socket
import sys
import threading
import time
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import MappingProxyType

ROOT = Path(__file__).resolve().parents[1]
LAB = ROOT / "lab"
IDLE, INTRANS, INERROR, UNKNOWN = 0, 2, 3, 4


def stand_in_psycopg2():
    """Modules that satisfy the lab imports on a host without psycopg2.  Nothing here talks to a server."""
    class Error(Exception):
        pgcode = None

    def module(name, **attributes):
        stub = types.ModuleType(name)
        stub.__path__ = []
        stub.__dict__.update(attributes)

        def missing(attr):
            if not attr[:1].isupper() or attr.isupper():
                return 0
            # Each error class once, so that an error is an instance of the class with its name.
            return stub.__dict__.setdefault(attr, type(attr, (Error,), {}))

        stub.__getattr__ = missing
        return stub

    extensions = module("psycopg2.extensions", cursor=type("cursor", (), {}),
                        connection=type("connection", (), {}), libpq_version=lambda: 190000,
                        POLL_OK=0, POLL_READ=1, POLL_WRITE=2, TRANSACTION_STATUS_IDLE=IDLE,
                        TRANSACTION_STATUS_INTRANS=INTRANS)
    errors, extras, sql = module("psycopg2.errors"), module("psycopg2.extras"), module("psycopg2.sql")
    root = module("psycopg2", Error=Error, extensions=extensions, errors=errors, extras=extras, sql=sql,
                  connect=lambda *args, **kwargs: None, __version__="stand-in")
    return {"psycopg2": root, "psycopg2.extensions": extensions, "psycopg2.errors": errors,
            "psycopg2.extras": extras, "psycopg2.sql": sql}


# The lab modules that load() has imported so far, and the stand-in on a host without psycopg2.
_LOADED = stand_in_psycopg2() if importlib.util.find_spec("psycopg2") is None else {}


def _taken():
    """Take the lab modules and the stand-in out of sys.modules."""
    taken = {name: module for name, module in sys.modules.items()
             if name in _LOADED or Path(getattr(module, "__file__", None) or "/").parent == LAB}
    for name in taken:
        del sys.modules[name]
    return taken


def load(*names):
    """Import lab modules, each of them once for all tests of the process.  Afterwards sys.modules and
    sys.path are as they were: a test with a loader of its own does not meet them."""
    others, added = _taken(), str(LAB) not in sys.path
    if added:
        sys.path.insert(0, str(LAB))
    sys.modules.update(_LOADED)
    try:
        return [importlib.import_module(name) for name in names]
    finally:
        _LOADED.update(_taken())
        sys.modules.update(others)
        if added:
            sys.path.remove(str(LAB))


(client, transport, leases, statements, negotiation, lineage, outcomes, bounds, cycle, receipts, token_report,
 declared, traced, application, application_fixture, vectors) = load(
    "direct_client", "direct_transport", "backend_lease", "contract_sql", "negotiation", "lineage", "outcomes",
    "request_bounds", "protected_cycle", "receipt_workload", "token_report", "direct_authority", "direct_fixture",
    "application_profile", "application_fixture", "verify_token_vectors")
psycopg2 = client.psycopg2
Refusal, Deadline = outcomes.Refusal, bounds.Deadline
# The scripted connection has no libpq behind it; its warnings already come as libpq prints them.
transport._SET_VERBOSITY = lambda connection, level: level

SYSTEM, DATABASE, BACKEND = 7400000000000000060, 5, 4242
FORK = 0x3000070
START, END = FORK + 0x1048, FORK + 0x1070
REPLAYED = END + 0x100
XID, KEY = 761, 4711
STARTED = datetime(2026, 12, 27, 9, 0, 0, 123456, tzinfo=timezone.utc)
USERS = ("txa_role", "txa_role")
RANDOM = "5e" * 16
HISTORY = lineage.History(2, ((1, FORK),))
AUTHORITY = lineage.Authority(SYSTEM, DATABASE, HISTORY, frozenset({"reader"}))
# The lineage incarnations of the declared history, and the one of another branch on timeline 2.
LINEAGE = {1: "a1" * 16, 2: "b2" * 16}
SIBLING = "c3" * 16
COVERED, BEHIND = ("COVERED", REPLAYED), ("BEHIND", END - 8)


def lsn_text(value):
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"


def history_text(fork=FORK):
    return f"1\t{lsn_text(fork)}\tno recovery target specified\n"


def exact_token(request, *, system=SYSTEM, database=DATABASE, timeline=2, xid=XID, forks=((1, FORK),)):
    return (f"TXA1:v2:exact:{system}:{database}:{timeline}:{xid}:{lsn_text(START)}:{lsn_text(END)}:"
            f"820000000001000000:{lineage.ancestry_digest(forks)}:{request}")


def sql_error(code, message="scripted"):
    """The error that psycopg2 raises for this SQLSTATE, or with None for a connection that is gone."""
    if code is None:
        return psycopg2.OperationalError(message)
    # psycopg2.Error.pgcode is read-only; a subclass supplies the code.
    return type("ScriptedError", (psycopg2.Error,), {"pgcode": code})(message)


def negotiation_answer(system=SYSTEM, database=DATABASE, pid=BACKEND, started=STARTED, *, state="ready",
                       capabilities=("token-report",), users=USERS,
                       privileges=(True, True, True, True), **incarnation):
    """One row of the negotiation statement, as a backend with this identity answers it."""
    members = dict(system_identifier=str(system), database_oid=database, backend_pid=pid,
                   backend_start_us=(started - datetime(2000, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1),
                   random=RANDOM)
    members.update(incarnation)
    document = json.dumps({"contracts": {"txa-physical/1": {"state": state}},
                           "capabilities": list(capabilities), "arming_modes": ["explicit"],
                           "incarnation": members, "diagnostics": {"library_version": "0.7.0"}})
    return (document, len(document), *users, *privileges)


class Declarations:
    """The operator's file: the declaration in force, which a test replaces or withdraws."""

    provider = declared.AuthorityFile.provider

    def __init__(self, authority=AUTHORITY, issued=None):
        self.generation, self.authority, self.unreadable = 1, authority, False
        self.issued = dict(LINEAGE if issued is None else issued)
        # Where each target is; a test moves one to another node.
        self.addresses = dict(writer="127.0.0.1", reader="127.0.0.1")
        self.route, self.loads = "direct", 0

    def revision(self):
        return 64768, 131, 640, self.generation, self.generation, "ab" * 32

    def load(self):
        self.loads += 1
        if self.unreadable:
            raise Refusal("AUTHORITY_UNKNOWN", "DECLARATION")
        endpoints = {label: declared.Endpoint(label, self.route, f"{label}.invalid", address, 27001, Path("/ca"), None)
                     for label, address in self.addresses.items()}
        return declared.Declaration("writer", "postgres", self.authority, MappingProxyType(endpoints), self.revision(),
                                    MappingProxyType(dict(self.issued)))

    def replace(self, issued=None):
        self.generation += 1
        if issued is not None:
            self.issued = dict(issued)

    def withdraw(self):
        self.unreadable = True


class Script:
    """Answers that a statement gets one after another; the last one stays."""

    def __init__(self, *answers):
        self.answers = list(answers)

    def next(self):
        return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]


class Backend:
    """One server process and the psycopg2 connection that ends in it.

    `answers` maps a statement to its answer: a tuple is one row, a list several rows, a string a
    command tag, an exception an error, a callable any of these, computed from the parameters.
    `validations` is the sequence of (outcome, replayed position) that validate gives."""

    def __init__(self, *, writer=False, pid=BACKEND, random=RANDOM, negotiations=(), validations=(COVERED,),
                 answers=None, rows=((KEY, 7),), fork=FORK, tls=True):
        self.writer, self.pid, self.random, self.fork, self.rows = writer, pid, random, fork, rows
        # The process ID that startup gave to the connection; a test makes it differ from the backend's.
        self.startup_pid = pid
        self.system, self.database, self.started, self.recovery = SYSTEM, DATABASE, STARTED, not writer
        self.negotiations, self.validations = list(negotiations), Script(*validations)
        self.answers = dict(answers or {})
        self.log, self.notices, self.parameters = [], [], {}
        self.local, self.peer = socket.socketpair()
        self.closed, self.autocommit, self.pgconn_ptr = 0, False, None
        self.info = types.SimpleNamespace(ssl_in_use=tls, transaction_status=IDLE)
        self.armed = None

    # What the backend answers.

    def identity(self):
        return str(self.system), self.database, self.pid, self.started, self.recovery

    def document(self):
        return negotiation_answer(self.system, self.database, self.pid, self.started, random=self.random)[0]

    def negotiation(self, **changes):
        changes.setdefault("random", self.random)
        return negotiation_answer(self.system, self.database, self.pid, self.started, **changes)

    def observation(self):
        outcome, replayed = self.validations.next()
        return (self.document(), *self.identity(), outcome, lsn_text(replayed), 2, lsn_text(replayed), 2, 2,
                history_text(self.fork))

    def default(self, sql, params):
        if sql == statements.NEGOTIATE_SQL:
            return self.negotiations.pop(0) if self.negotiations else self.negotiation()
        if sql == statements.REPEAT_SQL:
            return (1,)
        if sql == statements.SESSION_SQL:
            return "pg_catalog, pg_temp", "65s", "warning", "500ms"
        if sql == statements.IDENTITY_SQL:
            return self.document(), *self.identity()
        if sql == statements.OBSERVE_SQL:
            return self.observation()
        if sql == statements.WAIT_SQL:
            return ("success",)
        if sql in (receipts.READER_ROLE_SQL, application.READER_ROLE_SQL, application.WRITER_ROLE_SQL):
            return self.document(), *USERS, False, True
        if sql == receipts.ReceiptRead.statement:
            rows = [[request, "op", str(XID)] for request in params[0]]
            return self.document(), "760:760:", STARTED, len(rows), json.dumps(rows)
        if sql == application._RowRead.statement:
            return self.document(), "760:760:", STARTED, len(self.rows), json.dumps([list(row) for row in self.rows])
        if sql in (statements.ARM_SQL, statements.REPORT_ARM_SQL):
            self.armed = params[0]
            return ("ARMED",) if sql == statements.ARM_SQL else ("ARMED:7",)
        if sql == receipts.WRITE_SQL:
            return ("CAPTURED",)
        if sql in application.WRITE_SQL.values():
            return (KEY, 7, "(0,1)")
        if sql == statements.TRANSACTION_ID_SQL:
            return (str(XID),)
        if sql == statements.TAKE_SQL:
            return (exact_token(params[0]),)
        if sql == statements.COMMIT_SQL or sql.startswith("BEGIN"):
            return "COMMIT" if sql == statements.COMMIT_SQL else "BEGIN"
        raise AssertionError(f"no answer to {sql!r}")

    def answer(self, sql, params):
        self.log.append((sql, params))
        if self.closed:
            raise psycopg2.InterfaceError("connection already closed")
        answer = self.answers.get(sql)
        if isinstance(answer, Script):
            answer = answer.next()
        if callable(answer):
            answer = answer(params)
        if answer is None:
            answer = self.default(sql, params)
        status = self.info.transaction_status
        if isinstance(answer, BaseException):
            self.info.transaction_status = INERROR if status != IDLE else IDLE
            raise answer
        if answer == "BEGIN":
            if status == INTRANS:
                self.notices.append("WARNING:  25001\n")
            self.info.transaction_status = INTRANS
        elif sql == statements.COMMIT_SQL:
            if answer == "COMMIT" and status == IDLE:
                self.notices.append("WARNING:  25P01\n")
            if self.armed is not None and answer == "COMMIT":
                self.parameters[token_report.PARAMETER] = f"R1:7:{self.armed}:{exact_token(self.armed)}"
            self.info.transaction_status = IDLE
        return answer

    # The psycopg2 connection.

    def fileno(self):
        return self.local.fileno()

    def get_backend_pid(self):
        return self.startup_pid

    def get_parameter_status(self, name):
        if self.closed:
            raise psycopg2.InterfaceError("connection already closed")
        return self.parameters.get(name)

    def cursor(self):
        return Cursor(self)

    def close(self):
        if not self.closed:
            self.closed = 1
            # libpq has no status for a connection that is gone.
            self.info.transaction_status = UNKNOWN
            self.local.close()

    # What tests use.

    def dispose(self):
        self.close()
        self.peer.close()

    def statements(self):
        """The statements since the last call."""
        sent, self.log = [sql for sql, _ in self.log], []
        return sent

    def cut(self, params=None):
        """Block like a statement whose answer never comes, until the socket is shut down."""
        self.local.settimeout(30)
        data = self.local.recv(1)
        return psycopg2.OperationalError("server closed the connection unexpectedly" if not data else "data")


class Cursor:
    def __init__(self, backend):
        self.backend, self.rows, self.description, self.statusmessage = backend, [], None, None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        answer = self.backend.answer(sql, params)
        if isinstance(answer, str):
            self.statusmessage = answer
        else:
            self.rows, self.description = answer if isinstance(answer, list) else [answer], [("column",)]

    def fetchone(self):
        return self.rows.pop(0) if self.rows else None

    def fetchmany(self, size):
        rows, self.rows = self.rows[:size], self.rows[size:]
        return rows


class Client(traced.TracedClient):
    """The laboratory's client over scripted backends: each connection that it opens is the next one."""

    def __init__(self, *backends, declarations=None, **options):
        options.setdefault("unbound_tokens", True)
        super().__init__(declarations or Declarations(), user="writer_role", reader_user="reader_role",
                         passfile="/p", **options)
        self.backends = list(backends)
        self.connects, self.cancelled = [], []
        # What a cancel request does; it runs on the client's thread for cancels.
        self.on_cancel = lambda: None
        self._dialling = threading.Lock()

    def _connect(self, endpoint, declaration, **options):
        with self._dialling:
            self.dials.append(endpoint.label)
            self.connects.append((endpoint.label, options))
            backend = self.backends.pop(0)
        if callable(backend):
            backend = backend()
        if isinstance(backend, BaseException):
            raise backend
        return backend

    def _cancel_backend(self, endpoint, declaration, user, pid, started):
        self.cancelled.append((endpoint.label, user, pid, started))
        self.on_cancel()


class StrictClient(Client):
    """The client as an application gets it, without what the laboratory's traced client relaxes."""

    session_class = client.DirectSession
    open = client.DirectClient.open

    def __init__(self, *backends, **options):
        options.setdefault("unbound_tokens", False)
        super().__init__(*backends, **options)


def opened(test, backend, *, declarations=None, deadline=None, cancel=None, kind=Client, **options):
    """A session that the client itself opened on a scripted backend, and the client.

    The test ends both.  `cancel` is what a cancel request of the client does."""
    direct = kind(backend, declarations=declarations, **options)
    if cancel is not None:
        direct.on_cancel = cancel
    if isinstance(deadline, Due):
        deadline.watchdog = direct.watchdog
    test.addCleanup(backend.dispose)
    manager = direct.open(None if backend.writer else "reader", writer=backend.writer, deadline=deadline)
    session = manager.__enter__()
    test.addCleanup(manager.__exit__, None, None, None)
    return session, direct


def refused(test, backend, **options):
    """The outcome with which the client refuses to open a session on a scripted backend."""
    direct = Client(backend, **{key: value for key, value in options.items() if key != "deadline"})
    test.addCleanup(backend.dispose)
    with test.assertRaises(Refusal) as refusal:
        with direct.open(None if backend.writer else "reader", writer=backend.writer,
                         deadline=options.get("deadline")):
            pass
    return refusal.exception.outcome


class Interrupted(BaseException):
    """What ends a request from outside, like KeyboardInterrupt."""


# No signal handler raises at these lines: a store of a constant, the call of a function in C right after such a store
# (where the gate wakes an expired request, the return of its log is a step of its own), and a `with` or a `try`, which
# the interpreter reports once more when the body has ended.  An exception of a trace function there can skip the exit
# of the block.
_UNINTERRUPTED = re.compile(r"\s*(with |try:|[\w.]+ = (True|False|None)$|ticket\.wake\.release\(\)$)")


def interrupted(run, step, *modules):
    """Run something and raise Interrupted in this thread at its n-th step, counted from 1.  Returns False when
    the run had fewer steps.

    A step is the start of a function of these modules, a new line in it, or its return.  The `yield` of a generator
    is none: Python 3.11 would leave it there without its `finally`, which again no signal handler can do.

    Nobody holds the exception afterwards.  One that comes while contextlib enters or leaves a block keeps what the
    request had as long as somebody does."""
    files, left = {module.__file__ for module in modules}, step

    def trace(frame, event, _):
        nonlocal left
        code = frame.f_code
        if code.co_filename not in files or code.co_name == "<genexpr>":
            return None
        if (event == "call" or event == "return" and not code.co_flags & inspect.CO_GENERATOR or event == "line" and
                not _UNINTERRUPTED.match(linecache.getline(code.co_filename, frame.f_lineno))):
            left -= 1
            if not left:
                raise Interrupted
        return trace

    previous = sys.gettrace()
    sys.settrace(trace)
    try:
        run()
    except Interrupted:
        return True
    finally:
        sys.settrace(previous)
    if left <= 0:
        raise AssertionError(f"what was stopped at step {step} kept the exception to itself")
    return False


class Clock:
    def __init__(self, now=100.0):
        self.now = now

    def __call__(self):
        return self.now


class Due(Deadline):
    """A deadline that passes when the test says so.

    A test that gives its request little time instead depends on how fast the steps before the one it
    is about run, and fails on a computer that pauses for a moment."""

    def __init__(self, watchdog=None):
        super().__init__(60)
        self.watchdog = watchdog

    def passes(self):
        """Let the deadline pass now.  Returns when the watchdog has seen that."""
        with self.watchdog._condition:
            running = [operation for operation in self.watchdog._operations if operation.deadline is self]
            self.at = time.monotonic()
            self.watchdog._condition.notify_all()
        while not all(operation.expired for operation in running):
            if time.monotonic() > self.at + 5:
                raise AssertionError("the watchdog did not see the deadline pass")
            time.sleep(0.001)

    def during(self, answer=None):
        """The answer of a statement during which the deadline passes."""
        def late(params):
            self.passes()
            return answer(params) if callable(answer) else answer
        return late
