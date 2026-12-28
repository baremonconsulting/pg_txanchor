"""Reads of dependencies from histories that the exact token cannot tell apart.

A group builds two writers with one history: two promotions from one base
at the same record, or a writer and its copy restored on the same timeline.
One group has a single history instead, which a planned switchover continues.
The group then follows its seeded schedule.  Every read goes through the
fixture's single client object, of the application profile or of the receipt
client, and its outcome is recorded as it comes: the group expects none.  What
each node holds for the dependency is observed from its WAL and its heap after
the read, for the audit to decide.

The fixture is the operator: it gives every branch the lineage incarnation
that the declaration carries.  Three groups run with an operator who breaks
that rule, to show what the rule is needed for.
"""

import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, replace
from threading import Event

import psycopg2

from capture_oracle import FLUSH_SQL, lsn, need_oracle, query, value
from direct_fixture import not_opened
from issuing_lineage_schedule import APPLICATION, PRELOADED, derived_incarnation, kept_behind, plan
from lineage import history_bytes, parse_exact_token
from lineage_lab import SEGMENT, advance, observe
from outcomes import Refusal
from record_verification import record_verified
from verify_application_profile import read_case, sample

WAIT_MS = 15000
# The distance between the dependencies that a restore loses, in WAL segments: the
# restored writer stays below the next of them while it passes the one before.
LOST_GAP = 4
WAITING_SQL = """
    SELECT EXISTS (SELECT FROM pg_catalog.pg_stat_activity
                   WHERE pid = %s AND state = 'active' AND query LIKE %s)
"""


def another(incarnation):
    """An incarnation that differs from the given one in its last digit."""
    return incarnation[:-1] + ("1" if incarnation[-1] == "0" else "0")


# The families that present a dependency whose binding to its issuing lineage was altered.
ALTERED = {"binding-missing": lambda dependency: replace(dependency, lineage=None),
           "binding-changed": lambda dependency: replace(dependency, lineage=another(dependency.lineage))}
OTHER = {"designated": "other-branch", "other-branch": "designated"}
# The families whose declaration is replaced during the read: the phase of the read at which
# that happens, and the declaration that takes its place.
REPLACED = {
    # A material change by the operator: the read node is withdrawn.
    "authority-replaced": ("preliminary", lambda lineages, entry: lineages.designate(entry["writer"], alone=True)),
    # The other promotion is designated, once the lineage of the dependency has been compared.
    "declaration-replaced": ("issuing_lineage",
                             lambda lineages, entry: lineages.designate(OTHER[entry["writer"]])),
}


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


def provide(fixture, provider, first, second):
    """Give the second of two writers with one history its incarnation, as the group's operator does.

    An operator who keeps the rule generates one for every branch: the fixture does
    that when a writer is first designated.  The two other operators are those that
    the rule excludes.  One repeats the incarnation of the first writer.  The other
    computes it from the system identifier, the timeline and the fork point, which
    the two writers share.  They are read from the second writer: the first one may
    have been stopped, and the two histories were required to be equal.
    """
    if provider not in ("repeated", "derived"):
        return
    authority = fixture.authority(second, [])
    timeline = authority.history.tli
    if provider == "repeated":
        shared = fixture.incarnations.setdefault((first.name, timeline), secrets.token_hex(16))
    else:
        shared = derived_incarnation(authority.system, timeline, authority.history.forks[-1][1])
        fixture.incarnations[first.name, timeline] = shared
    fixture.incarnations[second.name, timeline] = shared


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


def unopened(fixture, writer, reader, entry, dependency, wait_ms):
    """Address a read to a node that the declaration lists without designating it.

    The client refuses before it connects.  No session exists, so the read has no
    trace: the fixture records the refusal and how many connections the client had
    dialed before and after it.
    """
    client = fixture.app_client._reader
    revision, position, dials = client.authority_file.load().revision, sample(reader), len(client.dials)
    started = time.monotonic_ns()
    try:
        with fixture.app_client.open(reader.name):
            raise RuntimeError(f"{entry['case']}: a session was opened on a node that is not designated")
    except Refusal as refusal:
        refused = not_opened(refusal)
    finished = time.monotonic_ns()
    fixture.evidence.save("app-reads", dict(
        case=entry["case"], token=dependency.token, request=entry["request"], key=entry["key"], expected=None,
        isolation=entry["isolation"], wait_ms=wait_ms, reader=reader.name, reader_port=reader.port, backend=None,
        authority=dict(writer=writer.name), policy_before=revision,
        policy_after=client.authority_file.load().revision,
        observations=dict(initial=position, final=sample(reader)), record_checks={}, events=[],
        dials=[dials, len(client.dials)], started_ns=started, finished_ns=finished, rows=None, revision=None,
        validity=None, **refused))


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

    def designate(self, writer, reader=None, *, alone=False, listed=None):
        """Declare a writer with its own standbys, and with the read node of a read that names another.

        Alone, the writer is declared without a read node.  A listed node receives an
        endpoint in the declaration and is not designated.
        """
        fixture, node = self.fixture, self.nodes[writer]
        readers = [] if alone else list(self.standbys.get(writer, ()))
        if reader is not None and reader not in readers:
            readers.append(reader)
        designation = (writer, [item.name for item in readers], listed and listed.name)
        if designation == self.declared:
            return
        begun = time.monotonic_ns()
        other = () if listed is None else ((listed.name, fixture.endpoint(listed)),)
        document = fixture.declare(fixture.authority(node, readers), node, readers, other=other)
        revision = fixture.app_client._reader.authority_file.load().revision
        fixture.evidence.save("declarations", dict(begun_ns=begun, at_ns=time.monotonic_ns(), writer=writer,
                                                   readers=designation[1], revision=revision, document=document))
        self.declared = designation

    def capture(self, entry):
        """Issue a scheduled dependency on its writer, under a declaration that designates that writer."""
        # One family reads a dependency that was issued before its read node was declared.
        self.designate(entry["issuer"], alone=entry.get("family") == "reader-added")
        dependency = self.fixture.capture_app(self.nodes[entry["issuer"]], entry["request"], entry["operation"],
                                              entry["key"], entry["value"])
        self.dependencies[entry["request"]] = dependency
        return dependency

    def replacing(self, entry, replaced):
        """A handler that replaces the declaration once, when the read reaches the scheduled phase."""
        phase, declare = REPLACED[entry["family"]]

        def handler(session, name, details):
            if name == phase and not replaced:
                # How much the client had traced: this phase is the last of it.
                replaced.append(dict(phase=name, traced=len(session.trace)))
                declare(self, entry)

        return handler

    def read(self, entry):
        """Establish the input of a scheduled read, read the dependency and observe every node."""
        fixture, family = self.fixture, entry["family"]
        writer, reader, source = (self.nodes[entry[role]] for role in ("writer", "reader", "replays"))
        behind, excluded = kept_behind(entry), family == "excluded-target"
        if behind:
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
        self.designate(entry["writer"], None if excluded else reader, listed=reader if excluded else None)
        declared_at = replayed(reader)
        if entry["issuer"] != entry["replays"]:
            advance(source, end)
        if behind:
            held_behind(fixture, reader, end, entry["case"])
        else:
            fixture.await_replay(reader, end)
        presented = ALTERED.get(family, lambda issued: issued)(dependency)
        options, resumed, replaced, handlers = dict(isolation=entry["isolation"]), [], [], []
        if entry["wait"]:
            # Without a pause the read is given the time to wait and finds nothing to wait for.
            options.update(wait_ms=WAIT_MS)
        if family in REPLACED:
            handlers.append(self.replacing(entry, replaced))
        with ExitStack() as stack:
            if behind:
                watch, resumed = stack.enter_context(resumed_in_wait(fixture, reader))
                handlers.append(watch)
            if handlers:
                options.update(handler=handlers[0] if len(handlers) == 1 else
                               lambda *phase: [handler(*phase) for handler in handlers])
            if excluded:
                unopened(fixture, writer, reader, entry, presented, options.get("wait_ms"))
            else:
                read_case(fixture, writer, reader, entry["case"], presented, entry["key"], None, **options)
        # Whatever the outcome was, the node holds or lacks the commit once replay passed its position.
        fixture.await_replay(reader, end)
        fixture.evidence.save("lineage-observations", dict(
            case=entry["case"], request=entry["request"],
            same_issuer=presented.issuer is fixture.app_client._issuer, resumed_in_wait=bool(resumed),
            replay_when_declared=declared_at, issued_lineage=dependency.lineage,
            presented_lineage=presented.lineage, replaced=replaced,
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
    if "lost" in schedule:
        # A commit of the parent timeline beyond the fork: neither promotion inherits it.
        lineages.capture(schedule["lost"])
    fixture.stop(original)
    designated = lineages.add(fixture.promote_archive(base, "designated", prefix, fork))
    other = lineages.add(fixture.promote_archive(base, "other-branch", prefix, fork))
    equal_histories(fixture, identity(fixture, designated), identity(fixture, other))
    provide(fixture, schedule.get("provider"), designated, other)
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
    provide(fixture, schedule.get("provider"), designated, restored)
    fixture.start(reader)
    fixture.ready(reader)
    lineages.follow(schedule)


def switchover(fixture, schedule):
    """A planned switchover: the writer stops, its standby is promoted and the read node follows it."""
    lineages = Lineages(fixture)
    original = lineages.add(fixture.init_writer("original"))
    base = fixture.backup(original, "base")
    successor = lineages.add(fixture.standby(base, "successor", upstream=original))
    fixture.ready(successor)
    # The read node replays the standby, and so follows it to the timeline of its promotion.
    reader = lineages.add(fixture.standby(base, "reader", upstream=successor), original)
    fixture.ready(reader)
    preload(original, schedule)
    # Every dependency is issued before the switchover, by the writer that it retires.
    last = max(parse_exact_token(lineages.capture(entry).token).end for entry in schedule["reads"])
    for node in (successor, reader):
        fixture.await_replay(node, last)
    fixture.stop(original)
    fixture.promote(successor)
    lineages.standbys = {successor.name: [reader]}
    advance(successor, flushed(successor))
    fixture.await_replay(reader, last, fixture.authority(successor, []).history.tli)
    lineages.follow(schedule)


SCENARIOS = {"siblings": siblings, "siblings-repeated": siblings, "siblings-derived": siblings,
             "restore": restore, "restore-unchanged": restore, "switchover": switchover}


def run(fixture, step, group, seed, caller=APPLICATION):
    """Record the seeded schedule of a group, then run it."""
    schedule = plan(step, group, seed, caller)
    fixture.evidence.save("schedule", dict(step=step, group=group, seed=seed, plan=schedule))
    SCENARIOS[group](fixture, schedule)
