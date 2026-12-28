"""Verify contract negotiation on servers that the regression schedule cannot reach.

The check builds disposable clusters with the installation that PG_CONFIG names. Each
case records what the server answered and how a session of the laboratory client ended.
A session that is refused must have sent its settings and the negotiation statement, and
no other statement.

  database-not-updated          the library of this version, the SQL objects of the previous one
  no-extension                  a database without the extension
  no-privilege                  a role without EXECUTE on negotiate()
  after-pg-upgrade              a cluster of the previous version after pg_upgrade
  old-library-in-session        a backend that loaded the previous library before the update
  standby-with-older-library    a standby whose library is older than the replicated catalogue
  node-without-library          a standby without the library file
  shared-preload-extended-first the library preloaded, the first statement in the extended protocol;
                                the capability word of a preloaded backend
  incarnations                  two backends, and a primary and its standby
  durability-not-in-state       a write with SET LOCAL synchronous_commit = off after a ready answer
  incarnation-unavailable       a backend whose random source fails

The two cases with the previous library need --old-pg-config, the pg_config of an
installation with the previous version of the extension; with it, pg_upgrade also starts
from a cluster of that installation. The last case needs a server and a library built
with injection points. A case that cannot run is reported as NOT RUN with its reason.
"""

import argparse
import copy
import hashlib
import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import psycopg2

from capture_boundaries import configure
from capture_oracle import Evidence, query, require, value
from contract_sql import IDENTITY_SQL
from direct_fixture import PROBE_USER, READER_USER, ProtocolFixture
from lineage_lab import Node
from outcomes import Refusal
from request_bounds import Deadline
from statement_log import errors, shape, statements
from verify_candidate import candidate_version
from verify_lineage import check_loopback_ports
from verify_unqualified_client import NEGOTIATE, SESSION, SESSION_S, judge

REPOSITORY = Path(__file__).resolve().parents[1]
CASES = ("database-not-updated", "no-extension", "no-privilege", "after-pg-upgrade", "old-library-in-session",
         "standby-with-older-library", "node-without-library", "shared-preload-extended-first", "incarnations",
         "durability-not-in-state", "incarnation-unavailable")
INITDB = ("--no-locale", "--encoding=UTF8", "--auth-local=trust", "--auth-host=trust", "--wal-segsize=1")
SETTINGS = dict(listen_addresses="127.0.0.1", unix_socket_directories="", wal_level="replica", max_wal_senders=6,
                wal_keep_size="64MB", autovacuum="off", checkpoint_timeout="1h", hot_standby="on",
                synchronous_commit="on", fsync="on", wal_retrieve_retry_interval="200ms",
                wal_receiver_status_interval="200ms", recovery_target_timeline="latest")
# The three settings that the durability of a token rests on; none is part of the negotiated state.
DURABILITY = ("fsync", "wal_level", "synchronous_commit")
FUNCTIONS = ("txanchor.validate(text), txanchor.arm(text), txanchor.capture_write(text, text, text), "
             "txanchor.take_commit_token(text)")
IDENTITY = " ".join(IDENTITY_SQL.split())
GRANT_NEGOTIATE = "GRANT EXECUTE ON FUNCTION txanchor.negotiate() TO txanchor_client, txanchor_reader"
STATE_SQL = "SELECT txanchor.negotiate()::jsonb #>> '{contracts,txa-physical/1,state}'"
RANDOM_POINT = "pg-txanchor-incarnation-random"
# What one write cycle of an open session sends, with every literal replaced: no negotiation,
# and between BEGIN and the delivery of the token the arm call, the write and COMMIT.
WRITE_CYCLE = ("BEGIN", "SELECT txanchor.arm('?')", "SELECT txanchor.capture_write('?', '?', '?')",
               "SELECT pg_catalog.pg_current_xact_id_if_assigned()", "COMMIT",
               "SELECT txanchor.take_commit_token('?')")
ASYNCHRONOUS = "SET LOCAL synchronous_commit = off"
PROTOCOL_FIELDS = ("first", "second", "after_simple", "arm", "take")
# The fields of the cases negotiate-report-simple and negotiate-report-extended.
REPORT_FIELDS = ("state", "word", "report")
# What the error of the negotiation statement names in each refused case, in the messages of
# the pinned release.  Two different states of a node answer with SQLSTATE 42883.
MISSING_FUNCTION = "function txanchor.negotiate() does not exist"
MISSING_SYMBOL = 'could not find function "pg_txanchor_negotiate_'
MISSING_FILE = 'could not access file "pg_txanchor"'
MISSING_SCHEMA = 'schema "txanchor" does not exist'
MISSING_PRIVILEGE = "permission denied for function negotiate"


def previous_version(directory, candidate):
    """The version that the update script to the candidate starts from."""
    found = [path.name.split("--")[1] for path in directory.glob(f"pg_txanchor--*--{candidate}.sql")]
    require(len(found) == 1, f"expected one update script to version {candidate}, found {len(found)}")
    return found[0]


def protocol_states(output, fields=PROTOCOL_FIELDS):
    """The fields of the one line that a case of test/libpq_protocol_client.py prints; without
    `fields`, those of negotiate-extended-first."""
    lines = output.splitlines()
    pairs = [item.partition("=") for item in lines[0].split()] if len(lines) == 1 else []
    require(tuple(name for name, _, _ in pairs) == fields and all(found for _, found, _ in pairs),
            f"the protocol client printed: {output!r}")
    return {name: state for name, _, state in pairs}


def preloaded_states(states, simple, first_block):
    """Judge the answers of a backend that has the library in shared_preload_libraries.

    `states` are the answers on a connection whose first statement arrived in the extended
    protocol, `simple` is the answer to a first statement in the simple protocol.  The Parse
    of a first extended statement comes before the first hook of the backend, so that
    connection must be answered PROTOCOL_UNPROVED until one statement in the simple protocol.
    A load on demand in the extended protocol gives the same states, so `first_block` shows
    the preload: it is the answer of arm in a block that a connection opens with a simple
    BEGIN as its first statement.  A backend that loads the library inside that block answers
    LATE_LOAD.
    """
    require(first_block == "ARMED",
            f"the backend did not preload the library: arm in a first block answered {first_block!r}")
    require(states["first"] == "PROTOCOL_UNPROVED" and states["second"] == "PROTOCOL_UNPROVED",
            f"the extended protocol was answered with {states}")
    require(states["after_simple"] == "ready" and states["arm"] == "ARMED",
            f"one simple statement did not prove the protocol: {states}")
    require(simple == "ready", f"a first statement in the simple protocol was answered with {simple}")


def report_offered(name, answer, state):
    """Judge what a regular backend answered about the token report: it offers the capability
    word with the expected state, and a report arm returned a sequence number."""
    require(answer == dict(state=state, word="offered", report="ARMED:<sequence>"),
            f"{name}: the capability word and the report arm were answered with {answer}")


def explained(case, messages, about):
    """The one error behind a refusal, which must name what the case is about."""
    require(len(messages) == 1 and about in messages[0],
            f"{case}: the refusal does not name {about!r}: {messages!r}")
    return messages[0]


def update_refused(case, error, version, previous):
    """Judge an update of the extension in a session that had loaded the previous library.

    The update script binds a function to a symbol that the loaded library does not have,
    so the statement must fail, and the extension must keep the previous version.
    """
    require(error is not None, f"{case}: a session with the previous library updated the extension")
    sqlstate = getattr(error, "pgcode", None)
    require(sqlstate == "42883", f"{case}: the update failed with {sqlstate}: {error}")
    message = explained(case, str(error).strip().splitlines()[:1], MISSING_SYMBOL)
    require(version == previous, f"{case}: the failed update left version {version}")
    return message


def link_libraries(installed, directory, *, without):
    """Link every file of an installation's library directory but one into a directory.

    A server whose dynamic_library_path is that directory finds what PostgreSQL loads by
    itself, such as the library of the WAL receiver, and does not find the named file.
    """
    names = sorted(path.name for path in installed.iterdir())
    require(without in names, f"{without} is not in {installed}")
    for name in names:
        if name != without:
            (directory / name).symlink_to(installed / name)


def unavailable(*, old_installation, injection_points):
    """The cases that this run cannot execute, each with its reason."""
    missing = {}
    if not old_installation:
        for case in ("old-library-in-session", "standby-with-older-library"):
            missing[case] = "needs an installation with the previous version of the extension (--old-pg-config)"
    if not injection_points:
        missing["incarnation-unavailable"] = "needs a server and a library built with injection points"
    return missing


def verdict(cases, wanted=CASES):
    """One line for the run; an error unless every wanted case passed or is named as not run."""
    results = {}
    for entry in cases:
        require(entry["case"] not in results, f"two results for: {entry['case']}")
        results[entry["case"]] = entry
    absent = [case for case in wanted if case not in results]
    require(not absent, f"no result for: {', '.join(absent)}")
    failed = [f"{case}: {results[case]['result']}" for case in wanted
              if results[case]["result"] not in ("PASS", "NOT RUN")]
    require(not failed, "; ".join(failed))
    skipped = [f"{case} ({results[case]['reason']})" for case in wanted if results[case]["result"] == "NOT RUN"]
    line = f"PASS {len(wanted) - len(skipped)} case(s)"
    return line + (f"; NOT RUN {len(skipped)}: {', '.join(skipped)}" if skipped else "")


class Run:
    """The clusters of one run and what its cases recorded."""

    def __init__(self, fixture, old_bin):
        self.fixture = fixture
        self.evidence = fixture.evidence
        self.candidate = candidate_version()
        self.previous = previous_version(REPOSITORY / "sql", self.candidate)
        self.library = self.pkglibdir(fixture.programs.bin) / "pg_txanchor.so"
        self.old_programs = None
        self.old_library = None
        if old_bin is not None:
            self.old_programs = copy.copy(fixture.programs)
            self.old_programs.bin = old_bin
            self.old_library = self.pkglibdir(old_bin) / "pg_txanchor.so"
        self.cases = []

    @staticmethod
    def pkglibdir(bindir):
        return Path(subprocess.check_output([bindir / "pg_config", "--pkglibdir"], text=True).strip())

    def passed(self, case, **fields):
        self.cases.append(dict(case=case, result="PASS", **fields))
        self.evidence.status(case, **fields)
        print(f"PASS {case}: " + ", ".join(f"{name}={item}" for name, item in fields.items()), flush=True)

    def not_run(self, case, reason):
        entry = dict(case=case, result="NOT RUN", reason=reason)
        self.cases.append(entry)
        self.evidence.save("cases", entry)
        print(f"NOT RUN {case}: {reason}", flush=True)

    # Clusters and roles.

    def node(self, name, programs=None, **settings):
        fixture = self.fixture
        node = Node(name, fixture.path / name, fixture.allocate_port())
        (programs or fixture.programs).run("cluster.log", "initdb", *INITDB, "-D", node.data)
        configure(node.data, port=node.port, **SETTINGS, **settings)
        return node

    @contextmanager
    def installation(self, programs):
        """Start and stop servers with the programs of another installation."""
        current, self.fixture.programs = self.fixture.programs, programs
        try:
            yield
        finally:
            self.fixture.programs = current

    def roles(self, node):
        with node.connection() as conn:
            for user, role in ((PROBE_USER, "txanchor_client"), (READER_USER, "txanchor_reader")):
                query(conn, f"CREATE ROLE {user} LOGIN PASSWORD %s", self.fixture.passwords[user])
                query(conn, f"CREATE ROLE {role} NOLOGIN")
                query(conn, f"GRANT {role} TO {user}")
                # Only the sessions of the client log their statements.
                query(conn, f"ALTER ROLE {user} SET log_statement = 'all'")

    def install(self, node, version, *, negotiate=True):
        """Create the extension in the node's database and give the roles of the client their grants."""
        with node.connection() as conn:
            query(conn, f"CREATE EXTENSION pg_txanchor VERSION '{version}'")
            query(conn, "GRANT USAGE ON SCHEMA txanchor TO txanchor_client, txanchor_reader")
            query(conn, f"GRANT EXECUTE ON FUNCTION {FUNCTIONS} TO txanchor_client")
            query(conn, "GRANT EXECUTE ON FUNCTION txanchor.validate(text) TO txanchor_reader")
            if negotiate:
                query(conn, GRANT_NEGOTIATE)
            query(conn, "VACUUM (FREEZE, DISABLE_PAGE_SKIPPING)")

    def update(self, node):
        """What an administrator runs in a database after the packages of this version are installed."""
        with node.connection() as conn:
            query(conn, f"ALTER EXTENSION pg_txanchor UPDATE TO '{self.candidate}'")
            query(conn, GRANT_NEGOTIATE)
            query(conn, "VACUUM (FREEZE, DISABLE_PAGE_SKIPPING)")
            return value(conn, STATE_SQL)

    def declare(self, writer, readers=()):
        """Every cluster of this check is a branch of its own, on its first timeline."""
        with writer.connection() as conn:
            system = int(value(conn, "SELECT system_identifier FROM pg_control_system()"))
            database = value(conn, "SELECT oid FROM pg_database WHERE datname = current_database()")
            require(value(conn, "SELECT timeline_id FROM pg_control_checkpoint()") == 1,
                    f"{writer.name} is not on its first timeline")
        endpoints = {node.name: self.fixture.endpoint(node) for node in (writer, *readers)}
        incarnation = self.fixture.incarnations.setdefault((writer.name, 1), secrets.token_hex(16))
        self.fixture.replace_declaration(dict(
            format=1, system=system, database=writer.db, database_oid=database, timeline=1, history="",
            writer=writer.name, readers=[node.name for node in readers], endpoints=endpoints,
            lineage={"1": incarnation}))

    def standby(self, base, name, primary, **settings):
        node = self.fixture.standby(base, name, upstream=primary, start=False)
        configure(node.data, **settings)
        self.fixture.start(node)
        self.fixture.ready(node)
        # A commit that the backup does not hold: the standby has to receive it from the primary.
        with primary.connection() as conn:
            query(conn, "SELECT pg_current_xact_id()")
            position = value(conn, "SELECT pg_current_wal_flush_lsn()::text")
        self.fixture.wait(node, lambda c: value(c, "SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", position),
                          f"replay of {position}")
        return node

    def library_directory(self, name, source=None):
        """A directory for dynamic_library_path: one library file in front of the installation's
        directory, or the installation's directory without the library of the extension."""
        directory = self.fixture.path / name
        directory.mkdir()
        if source is not None:
            shutil.copyfile(source, directory / "pg_txanchor.so")
        else:
            link_libraries(self.library.parent, directory, without=self.library.name)
        return directory

    # Sessions of the client.

    @contextmanager
    def logged(self, node, sent, failed=None):
        """Collect the statements that the client role sends to the node meanwhile, and the errors that
        the node answers with.  The client receives their codes alone."""
        log = self.evidence.path / f"{node.name}.log"
        offset = log.stat().st_size
        try:
            yield
        finally:
            with log.open("rb") as stream:
                stream.seek(offset)
                text = stream.read().decode("utf-8", "replace")
            sent.extend(sql for _, sql in statements(text))
            if failed is not None:
                failed.extend(message for _, message in errors(text))

    def refused(self, case, node, want, about, *, writer=True, attempt=None):
        """A session that the negotiation must refuse with `want`, before any later statement.

        `about` is what the error of the statement must name in the server's log; None stands for a
        refusal by the answer of the function, which has no error behind it.
        """
        kind = "writer" if writer else "reader"
        sent, failed, outcome, cause = [], [], None, None
        with self.logged(node, sent, failed):
            try:
                if attempt is not None:
                    attempt()
                else:
                    with self.fixture.client.open(None if writer else node.name, writer=writer):
                        pass
            except Refusal as refusal:
                outcome, cause = refusal.outcome, refusal.__cause__
        judge(f"{case}: {kind}", outcome, sent, cause, want=want)
        if about is None:
            require(cause is None and not failed, f"{case}: the refusal has an error behind it: {cause} {failed}")
            message = None
        else:
            message = explained(case, failed, about)
        sqlstate = getattr(cause, "sqlstate", None)
        self.evidence.save("sessions", dict(case=case, node=node.name, session=kind, outcome=outcome,
                                            sqlstate=sqlstate, message=message, statements=sent))
        return dict(sqlstate=sqlstate, outcome=outcome)

    def accepted(self, case, node, *, writer=True):
        """A session that opens: its settings, its negotiation, then its identity statement."""
        kind = "writer" if writer else "reader"
        sent = []
        with self.logged(node, sent):
            with self.fixture.client.open(None if writer else node.name, writer=writer) as session:
                result = session._negotiation
        require(sent == [SESSION, NEGOTIATE, IDENTITY],
                f"{case}: the {kind} session opened with {len(sent)} statement(s), expected its settings, "
                "its negotiation and its identity statement")
        require(result is not None and result.state == "ready", f"{case}: the {kind} session did not keep ready")
        self.evidence.save("sessions", dict(case=case, node=node.name, session=kind, outcome=None,
                                            state=result.state, statements=sent))
        return result

    def protocol_client(self, node, case="negotiate-extended-first", fields=PROTOCOL_FIELDS):
        """Run a case of the libpq client on a connection of its own; without a case, the one
        whose first message is the negotiation in the extended protocol."""
        environment = dict(os.environ, PGHOST="127.0.0.1", PGPORT=str(node.port))
        for name in ("PGUSER", "PGDATABASE", "PGOPTIONS", "PGSERVICE", "PGAPPNAME"):
            environment.pop(name, None)
        done = subprocess.run([sys.executable, "-B", str(REPOSITORY / "test" / "libpq_protocol_client.py"),
                               node.db, case], env=environment, capture_output=True, text=True, timeout=60)
        require(done.returncode == 0, f"the protocol client failed: {done.stderr.strip()}")
        return protocol_states(done.stdout, fields)

    # The cases.

    def catalogue_states(self, primary):
        """Databases of one cluster with the library of this version."""
        with primary.connection() as conn:
            for database in ("txa60_previous", "txa60_bare", "txa60_ungranted"):
                query(conn, f"CREATE DATABASE {database}")
        previous = replace(primary, db="txa60_previous")
        self.install(previous, self.previous, negotiate=False)
        self.declare(previous)
        refusal = self.refused("database-not-updated", previous, "UNSUPPORTED:42883", MISSING_FUNCTION)
        state = self.update(previous)
        self.accepted("database-not-updated", previous)
        self.passed("database-not-updated", **refusal, extension=self.previous, after_update=state)

        bare = replace(primary, db="txa60_bare")
        self.declare(bare)
        self.passed("no-extension", **self.refused("no-extension", bare, "UNSUPPORTED:3F000", MISSING_SCHEMA))

        ungranted = replace(primary, db="txa60_ungranted")
        self.install(ungranted, self.candidate, negotiate=False)
        self.declare(ungranted)
        self.passed("no-privilege",
                    **self.refused("no-privilege", ungranted, "UNSUPPORTED:42501", MISSING_PRIVILEGE))

    def after_pg_upgrade(self):
        """pg_upgrade keeps the SQL objects of the previous version; the new cluster has this library."""
        fixture = self.fixture
        programs = self.old_programs or fixture.programs
        before = self.node("before-upgrade", programs)
        with self.installation(programs):
            fixture.start(before)
            self.roles(before)
            self.install(before, self.previous, negotiate=False)
            fixture.stop(before)
        after = self.node("after-upgrade")
        work = fixture.path / "pg-upgrade"
        work.mkdir()
        # The path of a Unix-domain socket is short; the run directory may be long.
        with tempfile.TemporaryDirectory(prefix="txa60-") as sockets:
            argv = [str(fixture.programs.bin / "pg_upgrade"), "-b", str(programs.bin), "-B", str(fixture.programs.bin),
                    "-d", str(before.data), "-D", str(after.data), "-p", str(before.port), "-P", str(after.port),
                    "-s", sockets]
            self.evidence.save("commands", dict(argv=argv, log="pg-upgrade.log"))
            with (self.evidence.path / "pg-upgrade.log").open("a") as log:
                subprocess.run(argv, cwd=work, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=600)
        fixture.start(after)
        with after.connection() as conn:
            version = value(conn, "SELECT extversion FROM pg_extension WHERE extname = 'pg_txanchor'")
            require(version == self.previous, f"pg_upgrade left extension version {version}")
        self.declare(after)
        refusal = self.refused("after-pg-upgrade", after, "UNSUPPORTED:42883", MISSING_FUNCTION)
        state = self.update(after)
        self.accepted("after-pg-upgrade", after)
        self.passed("after-pg-upgrade", **refusal, extension=self.previous,
                    old_installation=self.old_programs is not None, after_update=state)

    def old_library_in_session(self):
        """The packages are updated under a running backend: its library stays the one it loaded."""
        fixture = self.fixture
        directory = self.library_directory("library-rolling", self.old_library)
        node = self.node("rolling", dynamic_library_path=f"{directory}:$libdir")
        fixture.start(node)
        self.roles(node)
        self.install(node, self.previous, negotiate=False)
        self.declare(node)
        declaration = fixture.client.authority_file.load()
        endpoint = declaration.endpoint(declaration.writer, writer=True)
        held = fixture.client._connect(endpoint, declaration)
        held.autocommit = True
        # validate() loads the library that the file is now.  negotiate() does not exist yet.
        query(held, "SELECT outcome FROM txanchor.validate(NULL)")
        with node.connection() as stale:
            # The session of an administrator loads that library as well.
            query(stale, "SELECT txanchor.capabilities()")
            # A package replaces the file by a new one of the same name.
            shutil.copyfile(self.library, directory / "pg_txanchor.so.new")
            os.replace(directory / "pg_txanchor.so.new", directory / "pg_txanchor.so")
            # The update needs a symbol of the new library, so this session cannot run it.
            try:
                query(stale, f"ALTER EXTENSION pg_txanchor UPDATE TO '{self.candidate}'")
                error = None
            except psycopg2.Error as failure:
                error = failure
            version = value(stale, "SELECT extversion FROM pg_extension WHERE extname = 'pg_txanchor'")
            message = update_refused("old-library-in-session", error, version, self.previous)
            self.evidence.save("sessions", dict(case="old-library-in-session", node=node.name, session="update",
                                                sqlstate=error.pgcode, message=message, extension=version))
        # Another session, which loads the new file, updates the catalogue.
        state = self.update(node)
        refusal = self.refused("old-library-in-session", node, "UNSUPPORTED:42883", MISSING_SYMBOL,
                               attempt=lambda: fixture.client.session_class(
                                   fixture.client, held, endpoint, declaration, True, Deadline(SESSION_S)))
        # A new backend loads the new file.
        self.accepted("old-library-in-session", node)
        self.passed("old-library-in-session", **refusal, update_in_old_session=error.pgcode, other_session=state)

    def standbys(self, primary):
        """A primary of this version with a standby of each kind."""
        fixture = self.fixture
        base = fixture.backup(primary, "base")
        standby = self.standby(base, "standby", primary)
        self.declare(primary, [standby])
        self.incarnations(primary, standby)
        if self.old_library is not None:
            directory = self.library_directory("library-previous", self.old_library)
            older = self.standby(base, "standby-older", primary, dynamic_library_path=f"{directory}:$libdir")
            self.declare(primary, [older])
            self.passed("standby-with-older-library",
                        **self.refused("standby-with-older-library", older, "UNSUPPORTED:42883", MISSING_SYMBOL,
                                       writer=False))
        bare = self.standby(base, "standby-bare", primary,
                            dynamic_library_path=str(self.library_directory("library-none")))
        self.declare(primary, [bare])
        self.passed("node-without-library",
                    **self.refused("node-without-library", bare, "UNSUPPORTED:58P01", MISSING_FILE, writer=False))
        self.declare(primary, [standby])

    def incarnations(self, primary, standby):
        def incarnation(conn):
            document = json.loads(value(conn, "SELECT txanchor.negotiate()"))
            require(document["contracts"]["txa-physical/1"]["state"] == "ready", f"not ready: {document}")
            return document["incarnation"]

        with primary.connection() as one, primary.connection() as two, standby.connection() as three:
            first, second, third = incarnation(one), incarnation(two), incarnation(three)
            query(one, "DISCARD ALL")
            require(incarnation(one) == first, "DISCARD ALL changed the incarnation of a backend")
        self.evidence.save("incarnations", dict(primary=[first, second], standby=third))
        cluster = ("system_identifier", "database_oid")
        require(all(item[name] == first[name] for item in (second, third) for name in cluster),
                "the backends disagree on the cluster or the database")
        require(first["backend_pid"] != second["backend_pid"], "two backends report one process")
        require(len({first["random"], second["random"], third["random"]}) == 3,
                "two backends report the same random value")
        # The node role is not part of the state: a reader session on the standby negotiates ready.
        reader = self.accepted("incarnations", standby, writer=False).incarnation
        writer = self.accepted("incarnations", primary).incarnation
        require((reader.system, reader.database) == (writer.system, writer.database) and
                reader.random != writer.random, "the sessions of the client do not tell the nodes apart")
        self.passed("incarnations", backends_of_one_server="different", primary_and_standby="different",
                    discard_all="kept")

    def durability(self, primary):
        """The state says nothing about durability: the token of an asynchronous commit is refused at take."""
        fixture = self.fixture
        with primary.connection() as conn:
            settings = {name: value(conn, f"SHOW {name}") for name in DURABILITY}
        first, later, asynchronous = [], [], []
        with fixture.client.open(writer=True) as session:
            state = session._negotiation.state
            for sent, request in ((first, "txa60-synchronous"), (later, "txa60-later")):
                with self.logged(primary, sent):
                    control = session.capture(request, f"op-{request}")
                require(control.outcome == "EXACT", f"the control write returned {control.outcome}")

            def commit_asynchronously(session, name, _):
                if name == "before_write":
                    query(session._connection, ASYNCHRONOUS)

            session.handler = commit_asynchronously
            with self.logged(primary, asynchronous):
                result = session.capture("txa60-asynchronous", "op-txa60-asynchronous", "txa60")
            fixture.trace("durability-not-in-state", session)
            refusals = [event["outcome"] for event in session.trace if event["phase"] == "take_refused"]
        self.evidence.save("cycles", dict(case="durability-not-in-state", first=first, later=later,
                                          asynchronous=asynchronous))
        require(state == "ready", f"the session negotiated {state}")
        # The session negotiated once, when it opened; its write cycles send no negotiation.
        for sent in (first, later):
            require(tuple(map(shape, sent)) == WRITE_CYCLE, f"a write cycle sent: {sent}")
        require(tuple(map(shape, asynchronous)) == (*WRITE_CYCLE[:2], ASYNCHRONOUS, *WRITE_CYCLE[2:]),
                f"the asynchronous write cycle sent: {asynchronous}")
        require((result.outcome, result.reason, result.state, result.token) ==
                ("COMMITTED_NO_TOKEN", "DURABILITY_UNPROVED", "COMMITTED", None),
                f"the asynchronous write returned {result}")
        require(refusals == ["UNAVAILABLE:DURABILITY_UNPROVED"], f"take refused with {refusals}")
        with primary.connection() as conn:
            require(value(conn, "SELECT count(*) FROM txanchor.capture_receipts WHERE request_id = %s",
                          "txa60-asynchronous") == 1, "the asynchronous write did not commit")
        self.passed("durability-not-in-state", state=state, outcome=result.outcome, take=refusals[0],
                    token=result.token, **settings)

    def shared_preload(self):
        node = self.node("preloaded", shared_preload_libraries="pg_txanchor")
        self.fixture.start(node)
        with node.connection() as conn:
            query(conn, "CREATE EXTENSION pg_txanchor")
            query(conn, "VACUUM (FREEZE, DISABLE_PAGE_SKIPPING)")
        first_block = self.protocol_client(node, "negotiate-first-block-arm", ("arm",))["arm"]
        states = self.protocol_client(node)
        with node.connection() as conn:
            simple = value(conn, STATE_SQL)
        preloaded_states(states, simple, first_block)
        # The capability word of a preloaded backend goes with what its report arm answers.
        for case, state in (("negotiate-report-simple", "ready"), ("negotiate-report-extended", "PROTOCOL_UNPROVED")):
            report_offered(case, self.protocol_client(node, case, REPORT_FIELDS), state)
        self.passed("shared-preload-extended-first", **states, simple_first=simple, first_block_arm=first_block,
                    word="offered", report="ARMED:<sequence>")

    def incarnation_unavailable(self, primary):
        """A test-only injection point makes the random draw fail while it is attached."""
        with primary.connection() as control, primary.connection() as backend:
            query(control, "CREATE EXTENSION IF NOT EXISTS injection_points")
            query(control, "SELECT injection_points_attach(%s, 'notice')", RANDOM_POINT)
            try:
                document = json.loads(value(backend, "SELECT txanchor.negotiate()"))
                state = document["contracts"]["txa-physical/1"]["state"]
                require(state == "BACKEND_INCARNATION_UNAVAILABLE" and document["incarnation"] is None,
                        f"a failed draw was answered with {document}")
                self.declare(primary)
                outcome = self.refused("incarnation-unavailable", primary, f"UNSUPPORTED:{state}", None)["outcome"]
                # It comes before PROTOCOL_UNPROVED, which a lazy load in the extended protocol reports.
                extended = self.protocol_client(primary)["first"]
                require(extended == state, f"the extended protocol was answered with {extended}")
            finally:
                query(control, "SELECT injection_points_detach(%s)", RANDOM_POINT)
            # The failed draw is not remembered: the same backend draws at its next call.
            document = json.loads(value(backend, "SELECT txanchor.negotiate()"))
            later = document["contracts"]["txa-physical/1"]["state"]
            require(later == "ready" and document["incarnation"] is not None,
                    f"the backend did not draw after the failure: {document}")
        self.passed("incarnation-unavailable", state=state, outcome=outcome, extended_first=extended,
                    same_backend_later=later)

    def run(self, injection_points):
        missing = unavailable(old_installation=self.old_library is not None, injection_points=injection_points)
        primary = self.node("primary")
        self.fixture.start(primary)
        self.roles(primary)
        self.install(primary, self.candidate)
        self.catalogue_states(primary)
        self.after_pg_upgrade()
        if "old-library-in-session" not in missing:
            self.old_library_in_session()
        self.standbys(primary)
        self.shared_preload()
        self.durability(primary)
        if "incarnation-unavailable" not in missing:
            self.incarnation_unavailable(primary)
        for case, reason in missing.items():
            self.not_run(case, reason)
        return verdict(self.cases)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, required=True, help="new directory of this run")
    parser.add_argument("--port", type=int, required=True, help="first port of a free loopback block")
    parser.add_argument("--old-pg-config", type=Path,
                        help="pg_config of an installation with the previous version of the extension")
    args = parser.parse_args()
    require(args.root.is_absolute(), "run root must be a fresh absolute path")
    check_loopback_ports(args.port, 1)
    args.root.mkdir()
    evidence = Evidence(args.root)
    fixture = ProtocolFixture(args.root, evidence, args.port)
    try:
        pg_config = Path(os.environ["PG_CONFIG"]).resolve(strict=True)
        version = subprocess.check_output([fixture.programs.bin / "postgres", "--version"], text=True).strip()
        require(version == "postgres (PostgreSQL) 19.0", f"unexpected PostgreSQL build: {version}")
        configured = subprocess.check_output([pg_config, "--configure"], text=True).strip()
        injection_points = "--enable-injection-points" in configured
        old_bin = None
        if args.old_pg_config is not None:
            old_bin = Path(subprocess.check_output([args.old_pg_config.resolve(strict=True), "--bindir"],
                                                   text=True).strip())
        run = Run(fixture, old_bin)
        evidence.save("build", dict(
            version=version, configure=configured, injection_points=injection_points, candidate=run.candidate,
            previous=run.previous, library_sha256=hashlib.sha256(run.library.read_bytes()).hexdigest(),
            old_library_sha256=(hashlib.sha256(run.old_library.read_bytes()).hexdigest()
                                if run.old_library is not None else None)))
        line = run.run(injection_points)
    finally:
        fixture.close()
    (args.root / "result.json").write_text(json.dumps(dict(result="PASS", cases=run.cases), indent=2,
                                                      sort_keys=True) + "\n", encoding="utf-8")
    print(line)


if __name__ == "__main__":
    main()
