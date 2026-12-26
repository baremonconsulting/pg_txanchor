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
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test"))
sys.path.insert(0, str(ROOT / "lab"))

from test_txa27_overload import load_driver  # noqa: E402  (the psycopg2 stand-in loader)
from test_txa59_issuing_lineage_audit import Group, audit  # noqa: E402  (the model of a run's evidence)
from test_txa59_recorded_read import Evidence, Node, token  # noqa: E402

from issuing_lineage_schedule import GROUPS, SEEDS, SENSITIVITY, plan  # noqa: E402

cases = load_driver("issuing_lineage_cases")
driver = load_driver("verify_issuing_lineage")

END = 0x3001070


class Fixture:
    """Records what a scheduled read asks of the fixture, in order."""

    def __init__(self):
        self.log, self.evidence, self.running = [], Evidence(), {}
        self.revisions = iter(range(1, 100))
        self.revision = None
        self.app_client = SimpleNamespace(_issuer=object(), _reader=SimpleNamespace(
            authority_file=SimpleNamespace(load=lambda: SimpleNamespace(revision=(self.revision, "digest")))))
        self.issuer = self.app_client._issuer

    def node(self, name):
        self.running[name] = Node(name)
        return self.running[name]

    def pause(self, node):
        self.log.append(("pause", node.name))

    def resume(self, node):
        self.log.append(("resume", node.name))

    def authority(self, writer, readers):
        return SimpleNamespace(writer=writer.name)

    def declare(self, authority, writer, readers):
        self.revision = next(self.revisions)
        self.log.append(("declare", writer.name, [node.name for node in readers]))
        return dict(writer=authority.writer, readers=[node.name for node in readers])

    def capture_app(self, writer, request, operation, key, amount=None):
        self.log.append(("capture", writer.name, request, operation, key, amount))
        return SimpleNamespace(token=token(request), issuer=self.issuer)

    def await_replay(self, node, end, tli=None):
        self.log.append(("replay", node.name, end))


def entry(family, case, *, wait=False, issuer="designated", writer="designated", reader="reader",
          replays="designated", request=None):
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
            yield "handler", [1]
            log.append(("resume", reader.name))

        def read_case(fixture, writer, reader, case, dependency, key, expected, **options):
            log.append(("read", writer.name, reader.name, case, dependency.token, key, expected, options))

        patches = dict(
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
        self.lineages.dependencies["common"] = SimpleNamespace(token=token("common"), issuer=self.fixture.issuer)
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
        self.lineages.dependencies["foreign"] = SimpleNamespace(token=token("foreign"), issuer=object())
        self.run_read("new-branch", "case", request="foreign")
        row, = self.fixture.evidence.saved["lineage-observations"]
        self.assertIs(row["same_issuer"], False)

    def test_a_waiting_read_records_whether_replay_was_resumed_in_its_wait(self):
        self.run_read("new-branch", "new-branch-rr-wait", wait=True)
        row, = self.fixture.evidence.saved["lineage-observations"]
        self.assertIs(row["resumed_in_wait"], True)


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


class DriverTests(unittest.TestCase):
    """The run directory that the driver leaves is the one that the audit accepts."""

    def run_driver(self, *arguments, scenario=None, running=False, ports=None):
        launched = []

        def run_group(root, port, group_scenario, *, barrier=False, source_hash=None):
            root.mkdir()
            fixture = SimpleNamespace(running={"left": 1} if running else {}, root=root, source_hash=source_hash)
            launched.append((root, port, barrier))
            group_scenario(fixture)

        def run(fixture, step, group, seed):
            if scenario is not None:
                scenario(group, seed)
            Group(group, seed, fixture.source_hash).write(fixture.root)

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
        self.assertEqual((status, result["result"], result["step"], result["seeds"]),
                         (0, "COMPLETE", SENSITIVITY, list(SEEDS)))
        self.assertEqual(result["groups"], [dict(seed=seed, group=group, cleanup="complete")
                                            for seed in SEEDS for group in GROUPS[SENSITIVITY]])
        self.assertEqual([(root.parent.name, root.name, port, barrier) for root, port, barrier in launched],
                         [(str(seed), group, 27000, False) for seed in SEEDS for group in GROUPS[SENSITIVITY]])
        # The model answers as today's client does: the audit runs and reports the false SATISFIED.
        self.assertEqual((verdict, report["result"], report["false_satisfied"]), (1, "FAIL", 4 * len(SEEDS)))
        self.assertEqual(report["gaps"], [])

    def test_the_seeds_and_the_step_are_those_of_the_command_line(self):
        status, result, launched, (verdict, report), _ = self.run_driver("--seed", "7", "--seed", "9",
                                                                         "--step", SENSITIVITY)
        self.assertEqual((status, result["seeds"], report["seeds"]), (0, [7, 9], [7, 9]))
        self.assertEqual(report["false_satisfied"], 8)
        self.assertEqual(len(launched), 2 * len(GROUPS[SENSITIVITY]))

    def test_a_failed_group_ends_the_run_and_the_audit_blocks(self):
        def scenario(group, seed):
            if (group, seed) == ("restore", SEEDS[0]):
                raise RuntimeError("sibling-branch-rc: refusal released data")

        status, result, launched, (verdict, report), output = self.run_driver(scenario=scenario)
        self.assertEqual((status, result["result"], len(launched)), (1, "FAIL", 2))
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
        self.assertEqual(result["groups"], [dict(seed=SEEDS[0], group="siblings", cleanup="failed")])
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

    def test_a_repeated_seed_or_a_relative_root_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "source.sha256"
            manifest.write_text("")
            for arguments in (["--root", str(Path(directory) / "run"), "--seed", "7", "--seed", "7"],
                              ["--root", "run"]):
                with self.assertRaisesRegex(RuntimeError, "invalid run identity"):
                    driver.main([*arguments, "--port", "27000", "--source-manifest", str(manifest)])
            self.assertEqual(sorted(path.name for path in Path(directory).iterdir()), ["source.sha256"])


if __name__ == "__main__":
    unittest.main()
