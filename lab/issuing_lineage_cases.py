"""Reads of dependencies from histories that the exact token cannot tell apart.

A group builds two writers with one history: two promotions from one base
at the same record, or a writer and its copy restored on the same timeline.
It then follows its seeded schedule.  Every read goes through the
application profile with the fixture's single client object, and its outcome
is recorded as it comes: the group expects none.  What each node holds for
the dependency is observed from its WAL and its heap after the read, for the
audit to decide.
"""

import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import asdict
from threading import Event

import psycopg2

from capture_oracle import FLUSH_SQL, lsn, need_oracle, query, value
from issuing_lineage_schedule import PRELOADED, plan
from lineage import history_bytes, parse_exact_token
from lineage_lab import SEGMENT, advance, observe
from record_verification import record_verified
from verify_application_profile import read_case

WAIT_MS = 15000
# The distance between the dependencies that a restore loses, in WAL segments: the
# restored writer stays below the next of them while it passes the one before.
LOST_GAP = 4
WAITING_SQL = """
    SELECT EXISTS (SELECT FROM pg_catalog.pg_stat_activity
                   WHERE pid = %s AND state = 'active' AND query LIKE %s)
"""


def flushed(node):
    with node.connection() as conn:
        return lsn(value(conn, FLUSH_SQL))


def replayed(node):
    with node.connection() as conn:
        return observe(node, conn).completed.end


def updated_keys(schedule):
    return sorted({entry["key"] for entry in schedule["reads"] if entry["operation"] == "update"})


def preload(writer, schedule):
    """Insert the rows that the scheduled updates change, before the histories separate."""
    with writer.connection() as conn:
        query(conn, "INSERT INTO txa23.orders (id, value) SELECT key, %s FROM unnest(%s::integer[]) AS key",
              PRELOADED, updated_keys(schedule))


def identity(fixture, writer):
    """What the declaration and the exact token carry about a writer's history."""
    authority = fixture.authority(writer, [])
    history = history_bytes(writer.data / "pg_wal", authority.history.tli).decode("ascii")
    return dict(node=writer.name, system=authority.system, database=authority.database,
                timeline=authority.history.tli, history=history)


def equal_histories(fixture, first, second):
    """Require and record that two writers differ in nothing that a token or a declaration carries."""
    need_oracle({**first, "node": None} == {**second, "node": None},
                f"{first['node']} and {second['node']} do not have the same history")
    fixture.evidence.save("equal-history", dict(histories=[first, second]))


def held_behind(fixture, reader, end, case):
    """Require that the paused read node has received a dependency's COMMIT and has not replayed it."""
    fixture.wait(reader, lambda conn: (position := value(conn, "SELECT pg_last_wal_receive_lsn()")) is not None
                 and lsn(position) >= end, "receipt of the WAL while replay remains paused")
    with reader.connection() as conn:
        need_oracle(observe(reader, conn).completed.end < end, f"{case}: paused replay passed the dependency")


def holding(fixture, dependency, key):
    """What every running node holds for a dependency: the record at its COMMIT interval and its row."""
    anchor = parse_exact_token(dependency.token)
    nodes = {}
    for node in fixture.running.values():
        with node.connection() as conn:
            recovery = value(conn, "SELECT pg_is_in_recovery()")
            position = value(conn, "SELECT pg_last_wal_replay_lsn()" if recovery else FLUSH_SQL)
            try:
                status = value(conn, "SELECT pg_catalog.pg_xact_status(%s::pg_catalog.xid8)", str(anchor.xid))
            except psycopg2.Error as error:
                if error.pgcode != "22023":
                    raise
                status = None  # The node has not assigned this transaction ID yet.
            nodes[node.name] = dict(recovery=recovery, position=lsn(position),
                                    record=asdict(record_verified(conn, anchor)), row=fixture.row(conn, key),
                                    xact=status)
    return nodes


@contextmanager
def resumed_in_wait(fixture, reader):
    """Resume the paused replay of a read node when the reading backend waits for it.

    The outcome of the read is not assumed.  A read that is refused before it
    waits leaves replay paused, and replay is resumed when the read has returned.
    """
    finished, resumed, watchers = Event(), [], []

    def watch(backend):
        def state(conn):
            if value(conn, WAITING_SQL, backend, "WAIT FOR LSN%"):
                return "waiting"
            return "finished" if finished.is_set() else None

        if fixture.wait(reader, state, "the read's wait for replay, or its end", timeout=60) == "waiting":
            fixture.resume(reader)
            resumed.append(time.monotonic_ns())

    with ThreadPoolExecutor(max_workers=1) as pool:
        def handler(session, phase, details):
            if not watchers:
                watchers.append(pool.submit(watch, session._identity[2]))

        try:
            yield handler, resumed
        finally:
            finished.set()
            try:
                for watcher in watchers:
                    watcher.result(timeout=90)
            finally:
                fixture.resume(reader)


class Lineages:
    """The nodes of one group, the declaration in force and the dependencies issued so far."""

    def __init__(self, fixture):
        self.fixture = fixture
        self.nodes, self.standbys, self.dependencies = {}, {}, {}
        self.declared = None

    def add(self, node, upstream=None):
        self.nodes[node.name] = node
        if upstream is not None:
            self.standbys.setdefault(upstream.name, []).append(node)
        return node

    def designate(self, writer, reader=None):
        """Declare a writer with its own standbys, and with the read node of a read that names another."""
        fixture, node = self.fixture, self.nodes[writer]
        readers = list(self.standbys.get(writer, ()))
        if reader is not None and reader not in readers:
            readers.append(reader)
        designation = (writer, [item.name for item in readers])
        if designation == self.declared:
            return
        begun = time.monotonic_ns()
        document = fixture.declare(fixture.authority(node, readers), node, readers)
        revision = fixture.app_client._reader.authority_file.load().revision
        fixture.evidence.save("declarations", dict(begun_ns=begun, at_ns=time.monotonic_ns(), writer=writer,
                                                   readers=designation[1], revision=revision, document=document))
        self.declared = designation

    def capture(self, entry):
        """Issue a scheduled dependency on its writer, under a declaration that designates that writer."""
        self.designate(entry["issuer"])
        dependency = self.fixture.capture_app(self.nodes[entry["issuer"]], entry["request"], entry["operation"],
                                              entry["key"], entry["value"])
        self.dependencies[entry["request"]] = dependency
        return dependency

    def read(self, entry):
        """Establish the input of a scheduled read, read the dependency and observe every node."""
        fixture = self.fixture
        writer, reader, source = (self.nodes[entry[role]] for role in ("writer", "reader", "replays"))
        if entry["wait"]:
            # Paused first, the node cannot have replayed what its writer flushes from here on.
            fixture.pause(reader)
        dependency = self.dependencies.get(entry["request"])
        if dependency is None:
            if entry["issuer"] != entry["replays"]:
                # Issue the dependency at a position that the replayed history has yet to reach.
                advance(self.nodes[entry["issuer"]], flushed(source))
            dependency = self.capture(entry)
        end = parse_exact_token(dependency.token).end
        # The declaration of the read is replaced first; only then does replay pass the dependency.
        self.designate(entry["writer"], reader)
        declared_at = replayed(reader)
        if entry["issuer"] != entry["replays"]:
            advance(source, end)
        if entry["wait"]:
            held_behind(fixture, reader, end, entry["case"])
        else:
            fixture.await_replay(reader, end)
        options, resumed = dict(isolation=entry["isolation"]), []
        with ExitStack() as stack:
            if entry["wait"]:
                handler, resumed = stack.enter_context(resumed_in_wait(fixture, reader))
                options.update(wait_ms=WAIT_MS, handler=handler)
            read_case(fixture, writer, reader, entry["case"], dependency, entry["key"], None, **options)
        # Whatever the outcome was, the node holds or lacks the commit once replay passed its position.
        fixture.await_replay(reader, end)
        fixture.evidence.save("lineage-observations", dict(
            case=entry["case"], request=entry["request"],
            same_issuer=dependency.issuer is fixture.app_client._issuer, resumed_in_wait=bool(resumed),
            replay_when_declared=declared_at,
            nodes=holding(fixture, dependency, entry["key"]), at_ns=time.monotonic_ns()))

    def follow(self, schedule):
        for entry in schedule["reads"]:
            self.read(entry)


def siblings(fixture, schedule):
    """Two promotions from one base at the same record, each with a standby of its own."""
    lineages = Lineages(fixture)
    original = lineages.add(fixture.init_writer("original"))
    lineages.designate("original")
    base = fixture.backup(original, "base")
    preload(original, schedule)
    fork = parse_exact_token(lineages.capture(schedule["shared"]).token)
    prefix = fixture.path / "prefix"
    fixture.seal(original, prefix, fork.timeline, fork.end)
    fixture.stop(original)
    designated = lineages.add(fixture.promote_archive(base, "designated", prefix, fork))
    other = lineages.add(fixture.promote_archive(base, "other-branch", prefix, fork))
    equal_histories(fixture, identity(fixture, designated), identity(fixture, other))
    for writer, name in ((designated, "reader"), (other, "sibling-reader")):
        standby = fixture.standby(fixture.backup(writer, f"{name}-base"), name, upstream=writer)
        fixture.ready(lineages.add(standby, writer))
    lineages.follow(schedule)


def restore(fixture, schedule):
    """A writer restored on its timeline from a stopped copy, after the copy missed later commits."""
    lineages = Lineages(fixture)
    designated = lineages.add(fixture.init_writer("designated"))
    lineages.designate("designated")
    preload(designated, schedule)
    lineages.capture(schedule["shared"])
    fixture.stop(designated)
    # A stopped copy started without recovery.signal keeps the system identifier and the timeline.
    restored = lineages.add(fixture.copy_node(designated.data, "restored"))
    reader = lineages.add(fixture.standby(restored.data, "restored-reader", upstream=restored, start=False),
                          restored)
    fixture.start(designated)
    for entry in schedule["reads"]:
        if entry["equal_history"] == 3:
            advance(designated, flushed(designated) + LOST_GAP * SEGMENT)
            lineages.capture(entry)
    before = identity(fixture, designated)
    fixture.stop(designated)
    fixture.start(restored)
    equal_histories(fixture, before, identity(fixture, restored))
    fixture.start(reader)
    fixture.ready(reader)
    lineages.follow(schedule)


SCENARIOS = {"siblings": siblings, "restore": restore}


def run(fixture, step, group, seed):
    """Record the seeded schedule of a group, then run it."""
    schedule = plan(step, group, seed)
    fixture.evidence.save("schedule", dict(step=step, group=group, seed=seed, plan=schedule))
    SCENARIOS[group](fixture, schedule)
