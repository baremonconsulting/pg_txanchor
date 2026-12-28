"""The issuing-lineage driver (TXA-59): the parts that need no server.

A scheduled read runs its steps in the order that establishes its input, replay that was
paused for a waiting read is resumed only when the reading backend waits, and the run
directory is the one that the audit reads.
"""

import contextlib
import io
import json
import sys
import tempfile
import time
import unittest
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
sys.path.insert(0, str(ROOT / "lab"))

from test_txa27_overload import load_driver  # noqa: E402  (the psycopg2 stand-in loader)
from test_txa59_issuing_lineage_audit import Group, audit  # noqa: E402  (the model of a run's evidence)
from test_txa59_recorded_read import Answer, Evidence, Node, token  # noqa: E402

from issuing_lineage_schedule import (  # noqa: E402
    CALLERS, GROUPS, QUALIFICATION, SEEDS, SENSITIVITY, derived_incarnation, plan,
)

cases = load_driver("issuing_lineage_cases")
driver = load_driver("verify_issuing_lineage")

END = 0x3001070
INCARNATION = "ab" * 16


@dataclass(frozen=True)
class Dependency:
    """What the application profile hands out for a write, as far as the driver reads it."""

    token: str
    issuer: object
    lineage: str = INCARNATION


class Fixture:
    """Records what a scheduled read asks of the fixture, in order."""

    def __init__(self):
        self.log, self.evidence, self.running = [], Evidence(), {}
        self.revisions = iter(range(1, 100))
        self.revision = None
        self.app_client = SimpleNamespace(_issuer=object(), _reader=SimpleNamespace(dials=[], authority_file=(
            SimpleNamespace(load=lambda: SimpleNamespace(revision=(self.revision, "digest"))))))
        self.issuer = self.app_client._issuer
        self.incarnations = {}

    def node(self, name):
        self.running[name] = Node(name)
        return self.running[name]

    def pause(self, node):
        self.log.append(("pause", node.name))

    def resume(self, node):
        self.log.append(("resume", node.name))

    def authority(self, writer, readers):
        return SimpleNamespace(writer=writer.name)

    def endpoint(self, node):
        return dict(port=node.name)

    def declare(self, authority, writer, readers, *, other=()):
        self.revision = next(self.revisions)
        listed = [dict(other)] if other else []
        self.log.append(("declare", writer.name, [node.name for node in readers], *listed))
        return dict(writer=authority.writer, readers=[node.name for node in readers])

    def capture_app(self, writer, request, operation, key, amount=None):
        self.log.append(("capture", writer.name, request, operation, key, amount))
        return Dependency(token(request), self.issuer)

    def await_replay(self, node, end, tli=None):
        self.log.append(("replay", node.name, end))


def entry(family, case, *, wait=False, issuer="designated", writer="designated", reader="reader",
          replays="designated", request=None):
    """A scheduled read.  The family alone says whether a waiting read is kept behind its dependency."""
    return dict(case=case, family=family, kind="control", equal_history=None, issuer=issuer, writer=writer,
                reader=reader, replays=replays, isolation="repeatable read", wait=wait, request=request or case,
                operation="update", key=4711, value=815)


class ScheduledReadTests(unittest.TestCase):
    def setUp(self):
        self.fixture = Fixture()
        self.lineages = cases.Lineages(self.fixture)
        designated, other = (self.lineages.add(self.fixture.node(name)) for name in ("designated", "other-branch"))
        self.lineages.add(self.fixture.node("reader"), designated)
        self.lineages.add(self.fixture.node("sibling-reader"), other)
        log = self.fixture.log

        @contextlib.contextmanager
        def resumed_in_wait(fixture, reader):
            log.append(("watch", reader.name))
            yield self.watch, [1]
            log.append(("resume", reader.name))

        def read_case(fixture, writer, reader, case, dependency, key, expected, **options):
            log.append(("read", writer.name, reader.name, case, dependency.token, key, expected, options))
            self.presented.append(dependency)
            for phase in self.phases:
                options["handler"](SimpleNamespace(trace=self.phases[:self.phases.index(phase) + 1]), phase, {})

        def unopened(fixture, writer, reader, scheduled, dependency, wait_ms):
            log.append(("unopened", writer.name, reader.name, scheduled["case"], dependency.token, wait_ms))

        self.presented, self.phases, self.watch = [], [], "handler"
        patches = dict(
            unopened=unopened,
            replayed=lambda node: log.append(("sample", node.name)) or END - 0x20,
            advance=lambda node, end: log.append(("advance", node.name, end)),
            flushed=lambda node: {"designated": 0x5000000, "other-branch": 0x7000000}[node.name],
            held_behind=lambda fixture, reader, end, case: log.append(("behind", reader.name, end)),
            holding=lambda fixture, dependency, key: {name: dict(row=[]) for name in fixture.running},
            resumed_in_wait=resumed_in_wait, read_case=read_case)
        for name, replacement in patches.items():
            patcher = mock.patch.object(cases, name, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)

    def run_read(self, *args, **options):
        scheduled = entry(*args, **options)
        self.lineages.read(scheduled)
        return scheduled, self.fixture.log

    def test_a_dependency_of_the_replayed_writer_is_issued_and_replayed_before_the_read(self):
        scheduled, log = self.run_read("new-branch", "new-branch-rr")
        self.assertEqual(log, [
            ("declare", "designated", ["reader"]),
            ("capture", "designated", "new-branch-rr", "update", 4711, 815),
            ("sample", "reader"),
            ("replay", "reader", END),
            ("read", "designated", "reader", "new-branch-rr", token("new-branch-rr"), 4711, None,
             dict(isolation="repeatable read")),
            ("replay", "reader", END)])

    def test_a_dependency_of_the_other_writer_is_issued_ahead_and_passed_by_the_replayed_writer(self):
        # Steps 2 to 5 of the sibling-branch input, in their order: issued under the declaration of
        # the other branch; the declaration replaced; replay on the reader passes the token's end,
        # for which the designated branch is moved past it; the dependency read.
        scheduled, log = self.run_read("sibling-branch", "sibling-branch-rr", issuer="other-branch")
        self.assertEqual(log, [
            ("advance", "other-branch", 0x5000000),
            ("declare", "other-branch", ["sibling-reader"]),
            ("capture", "other-branch", "sibling-branch-rr", "update", 4711, 815),
            ("declare", "designated", ["reader"]),
            ("sample", "reader"),
            ("advance", "designated", END),
            ("replay", "reader", END),
            ("read", "designated", "reader", "sibling-branch-rr", token("sibling-branch-rr"), 4711, None,
             dict(isolation="repeatable read")),
            ("replay", "reader", END)])
        row, = self.fixture.evidence.saved["lineage-observations"]
        self.assertEqual(row["replay_when_declared"], END - 0x20)

    def test_a_waiting_read_finds_replay_paused_below_a_dependency_that_the_node_received(self):
        scheduled, log = self.run_read("sibling-branch", "sibling-branch-rr-wait", wait=True, issuer="other-branch")
        self.assertEqual(log, [
            ("pause", "reader"),
            ("advance", "other-branch", 0x5000000),
            ("declare", "other-branch", ["sibling-reader"]),
            ("capture", "other-branch", "sibling-branch-rr-wait", "update", 4711, 815),
            ("declare", "designated", ["reader"]),
            ("sample", "reader"),
            ("advance", "designated", END),
            ("behind", "reader", END),
            ("watch", "reader"),
            ("read", "designated", "reader", "sibling-branch-rr-wait", token("sibling-branch-rr-wait"), 4711, None,
             dict(isolation="repeatable read", wait_ms=15000, handler="handler")),
            ("resume", "reader"),
            ("replay", "reader", END)])

    def test_replay_is_paused_before_the_position_of_the_dependency_is_chosen(self):
        # Paused first, the node cannot have replayed what its writer flushes later.
        for options in (dict(issuer="other-branch"), dict()):
            self.fixture.log.clear()
            self.lineages.dependencies.clear()
            _, log = self.run_read("family", "case", wait=True, **options)
            self.assertEqual(log[0], ("pause", "reader"))
            self.assertLess(log.index(("pause", "reader")), min(
                index for index, step in enumerate(log) if step[0] in ("advance", "capture")))

    def test_a_read_node_of_another_writer_is_declared_for_the_read_only(self):
        scheduled, log = self.run_read("sibling-reader", "sibling-reader-rr", reader="sibling-reader",
                                       replays="other-branch")
        self.assertEqual(log, [
            ("advance", "designated", 0x7000000),
            ("declare", "designated", ["reader"]),
            ("capture", "designated", "sibling-reader-rr", "update", 4711, 815),
            ("declare", "designated", ["reader", "sibling-reader"]),
            ("sample", "sibling-reader"),
            ("advance", "other-branch", END),
            ("replay", "sibling-reader", END),
            ("read", "designated", "sibling-reader", "sibling-reader-rr", token("sibling-reader-rr"), 4711, None,
             dict(isolation="repeatable read")),
            ("replay", "sibling-reader", END)])

    def test_a_dependency_that_was_issued_before_is_read_again_without_a_new_write(self):
        self.lineages.dependencies["common"] = Dependency(token("common"), self.fixture.issuer)
        self.lineages.designate("designated")
        self.fixture.log.clear()
        for case in ("inherited-rc", "inherited-rr"):
            self.run_read("inherited", case, issuer="original", request="common")
        self.assertEqual([step[0] for step in self.fixture.log],
                         ["sample", "advance", "replay", "read", "replay"] * 2)
        self.assertEqual({step[1:] for step in self.fixture.log if step[0] == "advance"}, {("designated", END)})

    def test_a_new_dependency_is_kept_for_the_next_read_of_its_request(self):
        self.run_read("new-branch", "first", request="shared")
        self.fixture.log.clear()
        self.run_read("new-branch", "second", request="shared")
        self.assertNotIn("capture", [step[0] for step in self.fixture.log])
        self.assertEqual([step[4] for step in self.fixture.log if step[0] == "read"], [token("shared")])

    def test_the_observation_names_the_issuing_client_object_and_every_running_node(self):
        scheduled, _ = self.run_read("new-branch", "new-branch-rr")
        row, = self.fixture.evidence.saved["lineage-observations"]
        self.assertEqual((row["case"], row["request"], row["same_issuer"], row["resumed_in_wait"]),
                         ("new-branch-rr", "new-branch-rr", True, False))
        self.assertEqual(sorted(row["nodes"]), ["designated", "other-branch", "reader", "sibling-reader"])
        self.assertIsInstance(row["at_ns"], int)

    def test_a_dependency_of_another_client_object_is_recorded_as_such(self):
        self.lineages.dependencies["foreign"] = Dependency(token("foreign"), object())
        self.run_read("new-branch", "case", request="foreign")
        row, = self.fixture.evidence.saved["lineage-observations"]
        self.assertIs(row["same_issuer"], False)

    def test_a_waiting_read_records_whether_replay_was_resumed_in_its_wait(self):
        self.run_read("new-branch", "new-branch-rr-wait", wait=True)
        row, = self.fixture.evidence.saved["lineage-observations"]
        self.assertIs(row["resumed_in_wait"], True)

    def test_a_waiting_read_of_a_dependency_that_the_node_has_passed_is_given_the_time_only(self):
        self.lineages.dependencies["common"] = Dependency(token("common"), self.fixture.issuer)
        self.lineages.designate("designated")
        self.fixture.log.clear()
        _, log = self.run_read("inherited", "inherited-rr-wait", wait=True, issuer="original", request="common")
        self.assertEqual(log, [
            ("sample", "reader"),
            ("advance", "designated", END),
            ("replay", "reader", END),
            ("read", "designated", "reader", "inherited-rr-wait", token("common"), 4711, None,
             dict(isolation="repeatable read", wait_ms=15000)),
            ("replay", "reader", END)])
        row, = self.fixture.evidence.saved["lineage-observations"]
        self.assertIs(row["resumed_in_wait"], False)

    def test_a_dependency_is_issued_before_its_read_node_is_declared(self):
        _, log = self.run_read("reader-added", "reader-added-rr")
        self.assertEqual(log[:3], [
            ("declare", "designated", []),
            ("capture", "designated", "reader-added-rr", "update", 4711, 815),
            ("declare", "designated", ["reader"])])
        self.assertEqual([step[0] for step in log[3:]], ["sample", "replay", "read", "replay"])

    def test_a_read_is_addressed_to_a_node_that_the_declaration_lists_without_designating_it(self):
        for wait in (False, True):
            self.fixture.log.clear()
            self.lineages.dependencies.clear()
            _, log = self.run_read("excluded-target", "excluded-target-rr", wait=wait, reader="sibling-reader",
                                   replays="other-branch")
            self.assertEqual(log, [
                ("advance", "designated", 0x7000000),
                ("declare", "designated", ["reader"]),
                ("capture", "designated", "excluded-target-rr", "update", 4711, 815),
                ("declare", "designated", ["reader"], {"sibling-reader": dict(port="sibling-reader")}),
                ("sample", "sibling-reader"),
                ("advance", "other-branch", END),
                ("replay", "sibling-reader", END),
                ("unopened", "designated", "sibling-reader", "excluded-target-rr", token("excluded-target-rr"),
                 15000 if wait else None),
                ("replay", "sibling-reader", END)])

    def test_the_binding_of_a_dependency_is_removed_or_changed_before_it_is_presented(self):
        for family, presented in (("binding-missing", None), ("binding-changed", INCARNATION[:-1] + "0"),
                                  ("new-branch", INCARNATION)):
            with self.subTest(family=family):
                self.fixture.evidence.saved.clear()
                self.run_read(family, family)
                dependency = self.presented[-1]
                self.assertEqual((dependency.token, dependency.lineage), (token(family), presented))
                self.assertIs(dependency.issuer, self.fixture.issuer)
                row, = self.fixture.evidence.saved["lineage-observations"]
                self.assertEqual((row["issued_lineage"], row["presented_lineage"], row["same_issuer"]),
                                 (INCARNATION, presented, True))
        # The dependency that was issued is kept as it was.
        self.assertEqual(self.lineages.dependencies["binding-missing"].lineage, INCARNATION)

    def test_another_incarnation_differs_in_one_digit(self):
        for incarnation in ("ab" * 16, "0" * 32, "f" * 31 + "1"):
            changed = cases.another(incarnation)
            self.assertEqual((changed[:-1], len(changed)), (incarnation[:-1], 32))
            self.assertNotEqual(changed, incarnation)
            self.assertRegex(changed, r"\A[0-9a-f]{32}\Z")

    def test_the_declaration_is_replaced_once_at_the_scheduled_phase_of_the_read(self):
        self.phases = ["issuing_lineage", "before_history", "replay", "preliminary", "preliminary", "pre_snapshot"]
        for family, traced, replacement in (
                ("authority-replaced", 4, ("declare", "designated", [])),
                ("declaration-replaced", 1, ("declare", "other-branch", ["sibling-reader"]))):
            with self.subTest(family=family):
                self.fixture.log.clear()
                self.fixture.evidence.saved.clear()
                _, log = self.run_read(family, family)
                read = next(index for index, step in enumerate(log) if step[0] == "read")
                self.assertEqual(log[read + 1:], [replacement, ("replay", "reader", END)])
                self.assertEqual(log[read - 4], ("declare", "designated", ["reader"]))
                row, = self.fixture.evidence.saved["lineage-observations"]
                self.assertEqual(row["replaced"], [dict(phase=self.phases[traced - 1], traced=traced)])
                self.assertEqual(len(self.fixture.evidence.saved["declarations"]), 2)
        # The next read finds the declaration replaced and declares its own again.
        self.fixture.log.clear()
        self.phases = []
        _, log = self.run_read("new-branch", "next")
        self.assertEqual(log[0], ("declare", "designated", ["reader"]))

    def test_a_waiting_read_whose_declaration_is_replaced_is_also_watched_for_its_wait(self):
        self.phases, watched = ["issuing_lineage"], []
        self.watch = lambda session, phase, details: watched.append(phase)
        _, log = self.run_read("declaration-replaced", "declaration-replaced-rr-wait", wait=True)
        self.assertEqual(watched, ["issuing_lineage"])
        self.assertEqual([step[0] for step in log], ["pause", "declare", "capture", "sample", "behind", "watch",
                                                     "read", "declare", "resume", "replay"])
        row, = self.fixture.evidence.saved["lineage-observations"]
        self.assertEqual(row["replaced"], [dict(phase="issuing_lineage", traced=1)])

    def test_a_read_without_a_scheduled_replacement_records_none(self):
        self.run_read("new-branch", "new-branch-rr")
        row, = self.fixture.evidence.saved["lineage-observations"]
        self.assertEqual(row["replaced"], [])


class DeclarationTests(unittest.TestCase):
    def setUp(self):
        self.fixture = Fixture()
        self.lineages = cases.Lineages(self.fixture)
        designated = self.lineages.add(self.fixture.node("designated"))
        self.lineages.add(self.fixture.node("reader"), designated)
        self.other = self.lineages.add(self.fixture.node("sibling-reader"))

    def test_a_declaration_is_recorded_with_its_interval_and_revision(self):
        self.lineages.designate("designated")
        row, = self.fixture.evidence.saved["declarations"]
        self.assertLess(row["begun_ns"], row["at_ns"])
        self.assertEqual((row["writer"], row["readers"], row["revision"]), ("designated", ["reader"], (1, "digest")))
        self.assertEqual(row["document"], dict(writer="designated", readers=["reader"]))

    def test_an_unchanged_designation_keeps_the_declaration(self):
        for _ in range(3):
            self.lineages.designate("designated")
        self.assertEqual(self.fixture.log, [("declare", "designated", ["reader"])])
        self.assertEqual(len(self.fixture.evidence.saved["declarations"]), 1)

    def test_a_changed_reader_set_replaces_the_declaration(self):
        self.lineages.designate("designated")
        self.lineages.designate("designated", self.other)
        self.lineages.designate("designated", self.lineages.nodes["reader"])
        self.assertEqual(self.fixture.log, [("declare", "designated", ["reader"]),
                                            ("declare", "designated", ["reader", "sibling-reader"]),
                                            ("declare", "designated", ["reader"])])
        self.assertEqual([row["revision"][0] for row in self.fixture.evidence.saved["declarations"]], [1, 2, 3])


class WaitTests(unittest.TestCase):
    """Replay that was paused for a waiting read is resumed when, and only when, the read waits."""

    def setUp(self):
        self.reader = Node("reader")
        self.resumed, self.waiting, self.asked, self.patience = [], [], [], 10

        def wait(node, predicate, description, timeout=45):
            # The fixture's own polling: evaluate until the predicate answers.
            stop = time.monotonic() + self.patience
            while time.monotonic() < stop:
                answer = predicate(node)
                if answer:
                    return answer
                time.sleep(0.001)
            raise RuntimeError(f"BLOCKED: {node.name} did not reach {description}")

        def value(connection, sql, *parameters):
            self.asked.append(parameters)
            return bool(self.waiting)

        self.fixture = SimpleNamespace(wait=wait, resume=lambda node: self.resumed.append(node.name))
        patcher = mock.patch.object(cases, "value", value)
        patcher.start()
        self.addCleanup(patcher.stop)

    def session(self, backend=4242):
        return SimpleNamespace(_identity=(7, 5, backend, None, True))

    def test_replay_resumes_when_the_reading_backend_waits(self):
        with cases.resumed_in_wait(self.fixture, self.reader) as (handler, resumed):
            self.waiting.append(True)
            handler(self.session(), "before_history", {})
            handler(self.session(), "replay", {})
            stop = time.monotonic() + 10
            while not resumed and time.monotonic() < stop:
                time.sleep(0.001)
            self.assertEqual(self.resumed, ["reader"])
        self.assertEqual(len(resumed), 1)
        self.assertEqual(self.resumed, ["reader", "reader"])
        self.assertEqual(set(self.asked), {(4242, "WAIT FOR LSN%")})

    def test_a_read_that_never_waits_leaves_replay_paused_until_it_has_returned(self):
        with cases.resumed_in_wait(self.fixture, self.reader) as (handler, resumed):
            handler(self.session(), "before_history", {})
            self.assertEqual((self.resumed, resumed), ([], []))
        self.assertEqual((self.resumed, resumed), (["reader"], []))

    def test_a_read_that_is_refused_before_any_phase_leaves_replay_paused_until_it_has_returned(self):
        with cases.resumed_in_wait(self.fixture, self.reader) as (_, resumed):
            pass
        self.assertEqual((self.resumed, resumed, self.asked), (["reader"], [], []))

    def test_replay_is_resumed_when_the_read_fails(self):
        with self.assertRaisesRegex(RuntimeError, "read failed"):
            with cases.resumed_in_wait(self.fixture, self.reader):
                raise RuntimeError("read failed")
        self.assertEqual(self.resumed, ["reader"])

    def test_a_backend_that_cannot_be_observed_blocks_the_run_and_replay_is_resumed(self):
        self.patience = 0.01
        release = []
        with self.assertRaisesRegex(RuntimeError, "BLOCKED: reader did not reach"):
            with cases.resumed_in_wait(self.fixture, self.reader) as (handler, resumed):
                handler(self.session(), "before_history", {})
                stop = time.monotonic() + 10
                while not release and time.monotonic() < stop:
                    # The read is still running when the observation gives up.
                    time.sleep(0.05)
                    release.append(True)
        self.assertEqual((self.resumed, resumed), (["reader"], []))


class ScenarioTests(unittest.TestCase):
    def test_every_group_of_every_step_has_a_scenario(self):
        self.assertEqual({group for groups in GROUPS.values() for group in groups}, set(cases.SCENARIOS))

    def test_the_schedule_is_recorded_as_the_audit_recomputes_it(self):
        fixture = SimpleNamespace(evidence=Evidence())
        ran = []
        with mock.patch.dict(cases.SCENARIOS, restore=lambda fixture, schedule: ran.append(schedule)):
            cases.run(fixture, SENSITIVITY, "restore", 7)
        expected = plan(SENSITIVITY, "restore", 7)
        self.assertEqual(fixture.evidence.saved["schedule"],
                         [dict(step=SENSITIVITY, group="restore", seed=7, plan=expected)])
        self.assertEqual(ran, [expected])

    def test_the_rows_of_the_scheduled_updates_are_listed_once(self):
        schedule = plan(SENSITIVITY, "siblings", 7)
        keys = cases.updated_keys(schedule)
        self.assertEqual(keys, sorted({read["key"] for read in schedule["reads"] if read["operation"] == "update"}))
        self.assertEqual(len(keys), 6)


class Lab(Fixture):
    """Records, beside the steps of a read, how a scenario builds its nodes."""

    def __init__(self):
        super().__init__()
        self.path = Path("/nonexistent")

    def started(self, step, name, *details):
        self.log.append((step, name, *details))
        return self.node(name)

    def init_writer(self, name):
        return self.started("init", name)

    def backup(self, origin, name):
        self.log.append(("backup", origin.name, name))
        return name

    def seal(self, node, archive, timeline, end):
        self.log.append(("seal", node.name, archive.name, timeline, end))

    def stop(self, node):
        self.log.append(("stop", node.name))

    def start(self, node):
        self.log.append(("start", node.name))

    def ready(self, node):
        self.log.append(("ready", node.name))

    def promote_archive(self, base, name, archive, anchor):
        return self.started("promote", name, base, archive.name, anchor.end)

    def standby(self, base, name, upstream=None, start=True):
        return self.started("standby", name, getattr(base, "name", base), upstream.name, start)

    def copy_node(self, base, name):
        return self.started("copy", name, base.name)

    def promote(self, node):
        self.log.append(("promote-standby", node.name))

    def authority(self, writer, readers):
        return SimpleNamespace(writer=writer.name, system=7, history=SimpleNamespace(tli=2, forks=((1, END),)))

    def await_replay(self, node, end, tli=None):
        self.log.append(("replay", node.name, end, *([] if tli is None else [tli])))


class ScenarioOrderTests(unittest.TestCase):
    """A scenario builds the two equal histories before it follows its schedule."""

    def setUp(self):
        self.fixture = Lab()
        log = self.fixture.log

        def equal_histories(fixture, first, second):
            log.append(("equal", first, second))

        patches = dict(
            preload=lambda writer, schedule: log.append(("preload", writer.name)),
            identity=lambda fixture, writer: writer.name,
            equal_histories=equal_histories,
            provide=lambda fixture, provider, first, second: log.append(("provide", provider, first.name,
                                                                         second.name)),
            flushed=lambda node: 0x5000000,
            advance=lambda node, end: log.append(("advance", node.name, end)))
        for name, replacement in patches.items():
            patcher = mock.patch.object(cases, name, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.followed = []
        patcher = mock.patch.object(cases.Lineages, "follow", lambda lineages, schedule: (
            log.append(("follow",)), self.followed.append(lineages)))
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_two_promotions_from_one_base_at_the_record_of_the_shared_dependency(self):
        schedule = plan(SENSITIVITY, "siblings", 7)
        shared = schedule["shared"]
        cases.siblings(self.fixture, schedule)
        self.assertEqual(self.fixture.log, [
            ("init", "original"),
            ("declare", "original", []),
            ("backup", "original", "base"),
            ("preload", "original"),
            ("capture", "original", "common", "insert", shared["key"], shared["value"]),
            ("seal", "original", "prefix", 1, END),
            ("stop", "original"),
            ("promote", "designated", "base", "prefix", END),
            ("promote", "other-branch", "base", "prefix", END),
            ("equal", "designated", "other-branch"),
            ("provide", None, "designated", "other-branch"),
            ("backup", "designated", "reader-base"),
            ("standby", "reader", "reader-base", "designated", True),
            ("ready", "reader"),
            ("backup", "other-branch", "sibling-reader-base"),
            ("standby", "sibling-reader", "sibling-reader-base", "other-branch", True),
            ("ready", "sibling-reader"),
            ("follow",)])

    def test_a_writer_restored_from_a_copy_that_misses_the_later_dependencies(self):
        schedule = plan(SENSITIVITY, "restore", 7)
        shared = schedule["shared"]
        lost = [entry for entry in schedule["reads"] if entry["equal_history"] == 3]
        cases.restore(self.fixture, schedule)
        log = self.fixture.log
        self.assertEqual(log[:8], [
            ("init", "designated"),
            ("declare", "designated", []),
            ("preload", "designated"),
            ("capture", "designated", "retained", "insert", shared["key"], shared["value"]),
            # The copy is taken from the stopped writer, before the dependencies that it is to miss.
            ("stop", "designated"),
            ("copy", "restored", "designated"),
            ("standby", "restored-reader", "restored", "restored", False),
            ("start", "designated")])
        issued = log[8:8 + 2 * len(lost)]
        self.assertEqual(len(lost), 4)
        self.assertEqual(issued[0:None:2],
                         [("advance", "designated", 0x5000000 + cases.LOST_GAP * cases.SEGMENT)] * 4)
        self.assertEqual(issued[1:None:2], [("capture", "designated", entry["request"], entry["operation"],
                                             entry["key"], entry["value"]) for entry in lost])
        self.assertEqual(log[8 + 2 * len(lost):], [
            ("stop", "designated"),
            ("start", "restored"),
            ("equal", "designated", "restored"),
            ("provide", None, "designated", "restored"),
            ("start", "restored-reader"),
            ("ready", "restored-reader"),
            ("follow",)])

    def test_a_commit_beyond_the_fork_is_issued_before_the_two_promotions(self):
        schedule = plan(QUALIFICATION, "siblings", 7)
        shared, lost = schedule["shared"], schedule["lost"]
        cases.siblings(self.fixture, schedule)
        log = self.fixture.log
        sealed = log.index(("seal", "original", "prefix", 1, END))
        self.assertEqual(log[sealed - 1:sealed + 4], [
            ("capture", "original", "common", "insert", shared["key"], shared["value"]),
            ("seal", "original", "prefix", 1, END),
            # Neither promotion replays this commit: the archive ends at the shared one.
            ("capture", "original", "lost", "insert", lost["key"], lost["value"]),
            ("stop", "original"),
            ("promote", "designated", "base", "prefix", END)])
        self.assertEqual([step for step in log if step[0] == "declare"], [("declare", "original", [])])

    def test_the_operator_of_a_group_provides_for_the_second_writer_once_the_histories_are_equal(self):
        for group, scenario, provider, pair in (
                ("siblings", cases.siblings, "generated", ("designated", "other-branch")),
                ("siblings-repeated", cases.siblings, "repeated", ("designated", "other-branch")),
                ("siblings-derived", cases.siblings, "derived", ("designated", "other-branch")),
                ("restore", cases.restore, "generated", ("designated", "restored")),
                ("restore-unchanged", cases.restore, "repeated", ("designated", "restored"))):
            with self.subTest(group=group):
                self.fixture.log.clear()
                self.assertIs(cases.SCENARIOS[group], scenario)
                scenario(self.fixture, plan(QUALIFICATION, group, 7))
                log = self.fixture.log
                equal = log.index(("equal", *pair))
                self.assertEqual(log[equal + 1], ("provide", provider, *pair))
                self.assertEqual(log[-1], ("follow",))
                # No declaration of either writer precedes the operator's choice for the second.
                self.assertEqual({step[1] for step in log if step[0] == "declare"}, {log[0][1]})

    def test_a_planned_switchover_after_every_dependency_was_issued(self):
        schedule = plan(QUALIFICATION, "switchover", 7)
        cases.switchover(self.fixture, schedule)
        self.assertEqual(self.fixture.log, [
            ("init", "original"),
            ("backup", "original", "base"),
            ("standby", "successor", "base", "original", True),
            ("ready", "successor"),
            # The read node replays the standby that is promoted.
            ("standby", "reader", "base", "successor", True),
            ("ready", "reader"),
            ("preload", "original"),
            ("declare", "original", ["reader"]),
            *(("capture", "original", entry["request"], entry["operation"], entry["key"], entry["value"])
              for entry in schedule["reads"]),
            ("replay", "successor", END),
            ("replay", "reader", END),
            ("stop", "original"),
            ("promote-standby", "successor"),
            ("advance", "successor", 0x5000000),
            # The read node has followed the promoted writer to its timeline.
            ("replay", "reader", END, 2),
            ("follow",)])
        lineages, = self.followed
        self.assertEqual({writer: [node.name for node in nodes] for writer, nodes in lineages.standbys.items()},
                         {"successor": ["reader"]})
        self.assertEqual(sorted(lineages.dependencies), sorted(entry["request"] for entry in schedule["reads"]))
        self.assertIs(cases.SCENARIOS["switchover"], cases.switchover)


class ProviderTests(unittest.TestCase):
    """How the operator of a group gives two writers with one history their incarnations."""

    def setUp(self):
        self.asked = []
        self.fixture = SimpleNamespace(incarnations={}, authority=lambda writer, readers: (
            self.asked.append(writer.name),
            SimpleNamespace(system=7, history=SimpleNamespace(tli=2, forks=((1, 0x2000000), (1, END)))))[1])
        self.first, self.second = Node("designated"), Node("other-branch")

    def test_the_shared_identity_is_read_from_the_second_writer(self):
        # After a restore the first writer is stopped; the two histories were required to be equal.
        for provider in ("repeated", "derived"):
            cases.provide(self.fixture, provider, self.first, self.second)
        self.assertEqual(self.asked, ["other-branch"] * 2)

    def test_an_operator_who_keeps_the_rule_leaves_each_branch_to_receive_its_own(self):
        for provider in (None, "generated"):
            cases.provide(self.fixture, provider, self.first, self.second)
        self.assertEqual(self.fixture.incarnations, {})

    def test_a_repeated_incarnation_is_the_one_of_the_first_writer(self):
        cases.provide(self.fixture, "repeated", self.first, self.second)
        generated = self.fixture.incarnations["designated", 2]
        self.assertRegex(generated, r"\A[0-9a-f]{32}\Z")
        self.assertEqual(self.fixture.incarnations, {("designated", 2): generated, ("other-branch", 2): generated})
        self.fixture.incarnations = {("designated", 2): "cd" * 16, ("designated", 1): "ef" * 16}
        cases.provide(self.fixture, "repeated", self.first, self.second)
        self.assertEqual(self.fixture.incarnations, {("designated", 2): "cd" * 16, ("designated", 1): "ef" * 16,
                                                     ("other-branch", 2): "cd" * 16})

    def test_a_derived_incarnation_follows_from_the_system_the_timeline_and_the_fork_point(self):
        self.fixture.incarnations = {("designated", 2): "cd" * 16}
        cases.provide(self.fixture, "derived", self.first, self.second)
        derived = derived_incarnation(7, 2, END)
        self.assertEqual(self.fixture.incarnations, {("designated", 2): derived, ("other-branch", 2): derived})


class UnopenedReadTests(unittest.TestCase):
    """A read that the client refuses before it connects is recorded by the fixture."""

    def attempt(self, *, opened=False, wait_ms=None, refusal="AUTHORITY_UNKNOWN", dialed=False):
        evidence, dials, revisions = Evidence(), ["designated"], iter([(1, "digest"), (2, "digest")])

        @contextlib.contextmanager
        def open_session(label):
            self.addressed.append(label)
            if opened or dialed:
                dials.append(label)
            if not opened:
                raise cases.Refusal(refusal)
            yield object()

        self.addressed = []
        fixture = SimpleNamespace(evidence=evidence, app_client=SimpleNamespace(open=open_session, _reader=(
            SimpleNamespace(dials=dials, authority_file=SimpleNamespace(
                load=lambda: SimpleNamespace(revision=next(revisions)))))))
        samples = iter([dict(completed=dict(end=END)), dict(completed=dict(end=END + 8))])
        with mock.patch.object(cases, "sample", lambda node: dict(next(samples), node=node.name)):
            cases.unopened(fixture, Node("designated"), Node("sibling-reader", 27004),
                           entry("excluded-target", "excluded-target-rr", reader="sibling-reader"),
                           Dependency(token("excluded-target-rr"), object()), wait_ms)
        return evidence.saved

    def test_the_refusal_is_recorded_with_the_connections_that_the_client_had_dialed(self):
        for wait_ms in (None, 15000):
            row, = self.attempt(wait_ms=wait_ms)["app-reads"]
            self.assertEqual(self.addressed, ["sibling-reader"])
            self.assertLess(row.pop("started_ns"), row.pop("finished_ns"))
            self.assertEqual(row, dict(
                case="excluded-target-rr", token=token("excluded-target-rr"), request="excluded-target-rr", key=4711,
                expected=None, isolation="repeatable read", wait_ms=wait_ms, reader="sibling-reader",
                reader_port=27004, backend=None, authority=dict(writer="designated"), policy_before=(1, "digest"),
                policy_after=(2, "digest"),
                observations=dict(initial=dict(completed=dict(end=END), node="sibling-reader"),
                                  final=dict(completed=dict(end=END + 8), node="sibling-reader")),
                record_checks={}, events=[], dials=[1, 1], outcome="AUTHORITY_UNKNOWN", rows=None, reason=None,
                revision=None, validity=None,
                # No cycle ran for this read, so it has no decision of one.
                core=None, in_time=None, binding=None, state=None, warnings=[], incarnation=None))

    def test_the_outcome_and_the_connections_are_recorded_as_they_were(self):
        row, = self.attempt(refusal="TOPOLOGY_CHANGED", dialed=True)["app-reads"]
        self.assertEqual((row["outcome"], row["dials"], row["rows"]), ("TOPOLOGY_CHANGED", [1, 2], None))

    def test_a_session_on_a_node_that_is_not_designated_fails_the_run(self):
        with self.assertRaisesRegex(RuntimeError, "excluded-target-rr: a session was opened"):
            self.attempt(opened=True)


class ObservationTests(unittest.TestCase):
    """What the fixture requires and records about the nodes of a group."""

    def patch(self, **patches):
        for name, replacement in patches.items():
            patcher = mock.patch.object(cases, name, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_equal_histories_are_required_and_recorded(self):
        fixture = SimpleNamespace(evidence=Evidence())
        first = dict(node="designated", system=7, database=5, timeline=2, history="1\t0/3000070\n")
        cases.equal_histories(fixture, first, dict(first, node="other-branch"))
        self.assertEqual(fixture.evidence.saved["equal-history"],
                         [dict(histories=[first, dict(first, node="other-branch")])])
        for field, other in (("system", 8), ("database", 6), ("timeline", 3), ("history", "")):
            with self.subTest(field=field), self.assertRaisesRegex(RuntimeError, "BLOCKED: .*same history"):
                cases.equal_histories(fixture, first, dict(first, node="other-branch", **{field: other}))
        self.assertEqual(len(fixture.evidence.saved["equal-history"]), 1)

    def test_the_identity_of_a_writer_is_what_a_declaration_and_a_token_carry(self):
        authority = SimpleNamespace(system=7, database=5, history=SimpleNamespace(tli=2))
        fixture = SimpleNamespace(authority=lambda writer, readers: authority)
        asked = []
        self.patch(history_bytes=lambda directory, timeline: asked.append((directory, timeline)) or b"1\t0/3000070\n")
        writer = Node("designated")
        self.assertEqual(cases.identity(fixture, writer), dict(node="designated", system=7, database=5, timeline=2,
                                                               history="1\t0/3000070\n"))
        self.assertEqual(asked, [(writer.data / "pg_wal", 2)])

    def test_the_rows_of_the_scheduled_updates_are_inserted_before_the_histories_separate(self):
        schedule = plan(SENSITIVITY, "siblings", 7)
        sent = []
        self.patch(query=lambda conn, sql, *parameters: sent.append((conn.name, parameters)))
        cases.preload(Node("original"), schedule)
        self.assertEqual(sent, [("original", (cases.PRELOADED, cases.updated_keys(schedule)))])

    def test_a_paused_read_node_has_received_the_dependency_and_has_not_replayed_it(self):
        reader = Node("reader")
        waited = []

        def wait(node, predicate, description, timeout=45):
            waited.append(predicate(node))

        fixture = SimpleNamespace(wait=wait)
        for received, replayed, passes in ((END, END - 8, True), (END + 8, END - 8, True), (END, END, False)):
            self.patch(value=lambda conn, sql, *parameters, received=received: f"0/{received:X}",
                       observe=lambda node, conn, replayed=replayed: SimpleNamespace(
                           completed=SimpleNamespace(end=replayed)))
            with self.subTest(received=received, replayed=replayed):
                if passes:
                    cases.held_behind(fixture, reader, END, "case")
                else:
                    with self.assertRaisesRegex(RuntimeError, "BLOCKED: case: paused replay passed"):
                        cases.held_behind(fixture, reader, END, "case")
                self.assertIs(waited[-1], True)
        # The wait goes on while the node has received less than the dependency, or nothing.
        for received in (None, f"0/{END - 8:X}"):
            self.patch(value=lambda conn, sql, *parameters, received=received: received)
            with contextlib.suppress(RuntimeError):
                cases.held_behind(fixture, reader, END, "case")
            self.assertFalse(waited[-1])

    def observed(self, status):
        """holding() on one primary and one standby; the transaction status is an answer or an error."""
        nodes = dict(designated=Node("designated"), reader=Node("reader"))
        fixture = SimpleNamespace(running=nodes, row=lambda conn, key: [[key, conn.name]])
        record = Answer("VERIFIED")

        def value(conn, sql, *parameters):
            if "pg_is_in_recovery" in sql:
                return conn.name == "reader"
            if "pg_xact_status" in sql:
                if isinstance(status, Exception):
                    raise status
                return status
            return "0/3002000" if "replay" in sql else "0/3003000"

        self.patch(value=value, record_verified=lambda conn, anchor: record)
        return cases.holding(fixture, SimpleNamespace(token=token("dependency")), 4711)

    def test_every_running_node_is_observed_at_the_dependency(self):
        nodes = self.observed("committed")
        self.assertEqual(sorted(nodes), ["designated", "reader"])
        self.assertEqual(nodes["reader"], dict(recovery=True, position=0x3002000, row=[[4711, "reader"]],
                                               xact="committed", record=dict(outcome="VERIFIED", rows=None,
                                                                             revision=None, validity=None)))
        self.assertEqual((nodes["designated"]["recovery"], nodes["designated"]["position"]), (False, 0x3003000))

    def test_a_transaction_id_that_a_node_has_not_assigned_is_no_status(self):
        def error(code):
            return type("ScriptedError", (cases.psycopg2.Error,), {"pgcode": code})("scripted")

        self.assertEqual({node["xact"] for node in self.observed(error("22023")).values()}, {None})
        with self.assertRaises(cases.psycopg2.Error):
            self.observed(error("42501"))


class DriverTests(unittest.TestCase):
    """The run directory that the driver leaves is the one that the audit accepts."""

    def run_driver(self, *arguments, scenario=None, running=False, ports=None):
        launched = []

        def run_group(root, port, group_scenario, *, barrier=False, source_hash=None, make):
            root.mkdir()
            fixture = SimpleNamespace(running={"left": 1} if running else {}, root=root, source_hash=source_hash,
                                      made=make)
            launched.append((root, port, barrier))
            group_scenario(fixture)

        def run(fixture, step, group, seed, caller):
            self.assertIs(fixture.made, driver.FIXTURES[caller])
            if scenario is not None:
                scenario(group, seed)
            Group(group, seed, fixture.source_hash, step=step, caller=caller).write(fixture.root)

        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "source.sha256"
            manifest.write_text("0" * 64 + "  lab/verify_issuing_lineage.py\n")
            root = Path(directory) / "run"
            output = io.StringIO()
            with mock.patch.object(driver, "run_group", run_group), mock.patch.object(driver, "run", run), \
                    mock.patch.object(driver, "check_loopback_ports", ports or (lambda first, runs: None)), \
                    contextlib.redirect_stderr(output), contextlib.redirect_stdout(output):
                status = driver.main(["--root", str(root), "--port", "27000", "--source-manifest", str(manifest),
                                      *arguments])
                result = json.loads((root / "result.json").read_text())
                audited = io.StringIO()
                with contextlib.redirect_stdout(audited):
                    verdict = audit.main(["--root", str(root), "--source-manifest", str(manifest)])
        return status, result, launched, (verdict, json.loads(audited.getvalue())), output.getvalue()

    def test_a_complete_run_is_audited(self):
        status, result, launched, (verdict, report), _ = self.run_driver()
        self.assertEqual((status, result["result"], result["step"], result["callers"], result["seeds"]),
                         (0, "COMPLETE", QUALIFICATION, list(CALLERS), list(SEEDS)))
        order = [(caller, seed, group) for caller in CALLERS for seed in SEEDS for group in GROUPS[QUALIFICATION]]
        self.assertEqual(result["groups"], [dict(caller=caller, seed=seed, group=group, cleanup="complete")
                                            for caller, seed, group in order])
        self.assertEqual([(*root.parts[-3:], port, barrier) for root, port, barrier in launched],
                         [(caller, str(seed), group, 27000, False) for caller, seed, group in order])
        # The model answers as the client with the binding does: the audit runs and passes.
        self.assertEqual((verdict, report["result"], report["step"]), (0, "PASS", QUALIFICATION))
        self.assertEqual((report["false_satisfied"], report["gaps"], list(report["callers"])), (0, [], list(CALLERS)))

    def test_the_seeds_and_the_callers_are_those_of_the_command_line(self):
        for chosen in (CALLERS[1:], CALLERS[:1]):
            status, result, launched, (verdict, report), _ = self.run_driver(
                "--seed", "7", "--seed", "9", "--caller", *chosen)
            self.assertEqual((status, result["seeds"], report["seeds"]), (0, [7, 9], [7, 9]))
            self.assertEqual((result["callers"], list(report["callers"])), (list(chosen), list(chosen)))
            self.assertEqual((verdict, report["reads"]), (0, 2 * 76))
            self.assertEqual(len(launched), 2 * len(GROUPS[QUALIFICATION]))

    def test_the_step_that_ran_before_the_binding_is_not_offered(self):
        # Its plans are kept for the audit of its recorded run; the driver runs the qualification only.
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            driver.main(["--root", "/nonexistent/run", "--port", "27000", "--source-manifest", "/nonexistent",
                         "--step", SENSITIVITY])

    def test_a_failed_group_ends_the_run_and_the_audit_blocks(self):
        def scenario(group, seed):
            if (group, seed) == ("restore", SEEDS[0]):
                raise RuntimeError("sibling-branch-rc: refusal released data")

        status, result, launched, (verdict, report), output = self.run_driver(scenario=scenario)
        self.assertEqual((status, result["result"], len(launched)), (1, "FAIL", 3))
        self.assertIn("refusal released data", output)
        self.assertEqual((verdict, report["result"]), (2, "BLOCKED"))

    def test_an_observation_that_the_fixture_could_not_make_blocks_the_run(self):
        def scenario(group, seed):
            raise RuntimeError("BLOCKED: reader did not reach paused replay")

        status, result, launched, (verdict, report), _ = self.run_driver(scenario=scenario)
        self.assertEqual((status, result["result"], len(launched)), (2, "BLOCKED", 1))
        self.assertEqual((verdict, report["result"]), (2, "BLOCKED"))

    def test_a_server_left_running_fails_the_run(self):
        status, result, _, (verdict, report), output = self.run_driver(running=True)
        self.assertEqual((status, result["result"]), (1, "FAIL"))
        self.assertEqual(result["groups"], [dict(caller=CALLERS[0], seed=SEEDS[0], group="siblings",
                                                 cleanup="failed")])
        self.assertIn("fixture still running after cleanup", output)
        self.assertEqual((verdict, report["result"]), (2, "BLOCKED"))

    def test_unavailable_ports_block_the_run_before_any_server_starts(self):
        def ports(first, runs):
            raise RuntimeError("BLOCKED: loopback port 27000 is unavailable")

        status, result, launched, _, _ = self.run_driver(ports=ports)
        self.assertEqual((status, result["result"], result["groups"], launched), (2, "BLOCKED", [], []))

    def test_the_ports_of_one_fixture_are_checked(self):
        checked = []
        self.run_driver(ports=lambda first, runs: checked.append((first, runs)))
        self.assertEqual(checked, [(27000, 1)])

    def test_a_repeated_seed_or_caller_or_a_relative_root_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "source.sha256"
            manifest.write_text("")
            for arguments in (["--root", str(Path(directory) / "run"), "--seed", "7", "--seed", "7"],
                              ["--root", str(Path(directory) / "run"), "--caller", "receipt", "--caller", "receipt"],
                              ["--root", "run"]):
                with self.assertRaisesRegex(RuntimeError, "invalid run identity"):
                    driver.main([*arguments, "--port", "27000", "--source-manifest", str(manifest)])
            self.assertEqual(sorted(path.name for path in Path(directory).iterdir()), ["source.sha256"])


if __name__ == "__main__":
    unittest.main()
