"""What the documents say about the shared protected cycle, compared with the code.

A reader acts on the names, options, limits and case names of these texts, so each test takes them
from the text and looks for them in the code, or the other way round."""

import ast
import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))

import scripted_backend as sb  # noqa: E402
import shared_core_plan as plan  # noqa: E402
from outcomes import READ_OUTCOMES, WRITE_STATES  # noqa: E402

DOCUMENTS = ("README.md", "CHANGELOG.md", "TESTING.md", "SECURITY.md", "lab/README.md", "docs/architecture.md",
             "docs/consistency-contract.md", "docs/validation.md")


def read(name):
    return (ROOT / name).read_text(encoding="utf-8")


def squeeze(text):
    return re.sub(r"\s+", " ", text)


def part(text, start, end):
    return squeeze(text.split(start, 1)[1].split(end, 1)[0])


def constants(name):
    """The numbers that a module of the client assigns at its top level."""
    found = {}
    for node in ast.parse(read(f"lab/{name}.py")).body:
        if isinstance(node, ast.Assign):
            target = node.targets[0]
            pairs = (zip(target.elts, node.value.elts) if isinstance(target, ast.Tuple) and
                     isinstance(node.value, ast.Tuple) else [(target, node.value)])
            found.update({key.id: value.value for key, value in pairs
                          if isinstance(key, ast.Name) and isinstance(value, ast.Constant)})
    return found


class Guide(unittest.TestCase):
    def setUp(self):
        self.raw = read("lab/README.md").split("## Validate TXA-61\n", 1)[1].split("\n## ", 1)[0]
        self.text = squeeze(self.raw)

    def test_the_modules_of_the_table_are_the_ones_the_client_consists_of(self):
        table = self.raw.split("| --- | --- |\n", 1)[1].split("\n\n", 1)[0]
        named = {name for row in table.splitlines() for name in re.findall(r"`(\w+\.py)`", row.split("|")[1])}
        for name in named:
            self.assertTrue((ROOT / "lab" / name).is_file(), name)
        # Nothing that the client imports of the laboratory is missing, except the token parser, the queue,
        # the report value and the timeout record, which other sections describe.  The caller hands the
        # provider to the client.
        found, wanted = set(), ["direct_client", "receipt_workload", "application_profile"]
        while wanted:
            module = wanted.pop()
            if module in found or not (ROOT / "lab" / f"{module}.py").is_file():
                continue
            found.add(module)
            for node in ast.walk(ast.parse(read(f"lab/{module}.py"))):
                if isinstance(node, ast.ImportFrom):
                    wanted.append(node.module)
                elif isinstance(node, ast.Import):
                    wanted += [alias.name for alias in node.names]
        self.assertEqual(named - {"direct_authority.py"}, {f"{name}.py" for name in found} -
                         {"lineage.py", "admission_gate.py", "token_report.py", "timeout_diagnostics.py",
                          "timeout_record.py", "outcomes.py"})

    def test_the_core_knows_only_what_the_guide_says(self):
        self.assertIn("It knows no driver, connection, address, certificate, statement text or transaction placement, "
                      "and no deadline, queue or diagnostics", self.text)
        imported = {node.module for node in ast.walk(ast.parse(read("lab/protected_cycle.py")))
                    if isinstance(node, ast.ImportFrom)}
        self.assertFalse(imported & {"psycopg2", "backend_lease", "direct_transport", "direct_client", "contract_sql",
                                     "direct_authority", "request_bounds", "admission_gate", "timeout_diagnostics",
                                     "registered_read", "receipt_workload", "application_profile", "cycle_counters"})

    def test_the_states_of_a_write_are_the_closed_set(self):
        for state in WRITE_STATES:
            self.assertIn(f"`{state}`", self.text)

    def test_the_commands_name_real_scripts_and_options(self):
        commands = self.raw.split("```bash\n", 1)[1].split("```", 1)[0].replace("\\\n", " ")
        for script in ("verify_shared_core", "audit_shared_core", "scan_server_logs"):
            line = next(line for line in commands.splitlines() if f"lab/{script}.py" in line)
            source = read(f"lab/{script}.py")
            for option in re.findall(r" (--[a-z-]+)", line.split(f"{script}.py", 1)[1]):
                self.assertIn(f'"{option}"', source, f"{script}: {option}")

    def test_the_size_of_the_port_block(self):
        source = read("lab/verify_shared_core.py")
        parts = len(re.search(r"PARTS = \{([^}]*)\}", read("lab/shared_core_cases.py")).group(1).split(","))
        self.assertIn("PORTS_PER_SEED", source)
        self.assertIn(f"a free block of {parts * constants('lineage_lab')['PORTS_PER_SEED']} loopback ports", self.text)

    def test_every_limitation_witness_is_described(self):
        """Seven witnesses of three kinds on the write path, and one of a promotion."""
        self.assertEqual(set(plan.WITNESSES), {"witness-write-lost", "witness-other-commits", "witness-twin",
                                               "witness-twin-without-id"})
        for words in ("commits there on its own, and its answer is lost",
                      "another client that receives this backend commits it",
                      "runs in another transaction that armed the same request",
                      "without the query of the transaction ID",
                      "A standby that the operator did not designate is promoted with the same history"):
            self.assertIn(words, self.text)
        for name in ("lab/README.md", "docs/validation.md", "docs/architecture.md"):
            self.assertIn("imitation witness", read(name), name)

    def test_both_moments_of_a_promotion_are_described(self):
        self.assertEqual(set(plan.MOMENTS), {"during", "at-release"})
        self.assertIn("promoted before the read, once the read has proved its coverage, or while the read holds "
                      "its row", self.text)


class Bounds(unittest.TestCase):
    def setUp(self):
        self.section = part(read("lab/README.md"), "## End-to-end deadline and bounded reads", "\n## ")

    def test_default_limits(self):
        limits = constants("direct_client")
        for words in (f"at most `read_limit` reader sessions at a time, {limits['READ_LIMIT']} by default",
                      f"at most `read_queue` more in arrival order, {limits['READ_QUEUE']} by default",
                      f"`connection_limit`, {limits['CONNECTION_LIMIT']} by default"):
            self.assertIn(words, self.section)
        self.assertIn(f"at most {constants('request_bounds')['MAX_BUDGET_S']} seconds", self.section)

    def test_the_answers_that_a_caller_gets(self):
        module, = sb.load("direct_client")
        client = module.DirectClient("unused", user="writer", passfile="unused")
        self.addCleanup(client.close)
        with self.assertRaises(module.Refusal) as refused, client.open("reader"):
            pass
        self.assertEqual(refused.exception.outcome, "UNSUPPORTED:DEADLINE_REQUIRED")
        for outcome in (refused.exception.outcome, "REJECTED:CONNECTION_LIMIT"):
            self.assertIn(f"`{outcome}`", self.section)
            self.assertIn(f'"{outcome}"', read("lab/direct_client.py"))

    def test_nothing_is_left_of_the_optional_bounds(self):
        for words in ("without a deadline never queues", "writer sessions are not limited", "Optional limits",
                      "An optional, experimental deadline"):
            for name in ("README.md", "lab/README.md"):
                self.assertNotIn(words, squeeze(read(name)), f"{name}: {words}")


class Workloads(unittest.TestCase):
    """Both workloads run through one cycle, and no text says that one of them does less."""

    def test_outdated_statements_are_gone(self):
        gone = ("The receipt client does not use the incarnation", "The receipt client reads such a file as before",
                "sends the negotiation as the first statement of every session",
                "The token report of the reference client is still negotiated with",
                "after its one negotiation statement",
                "still negotiates the experimental token report", "front of the unchanged reference client",
                "ran only against scripted answers", "has not been qualified across the laboratory suites")
        for name in DOCUMENTS:
            text = squeeze(read(name))
            for words in gone:
                self.assertNotIn(words, text, name)

    def test_every_suite_with_two_callers_says_so(self):
        guide = squeeze(read("lab/README.md"))
        for script in ("verify_issuing_lineage", "verify_deadline", "verify_overload", "verify_timeout_record"):
            self.assertIn('"--caller"', read(f"lab/{script}.py"), script)
        for section in ("## Validate TXA-59", "## End-to-end deadline and bounded reads",
                        "## Waiting protected reads under overload (O2)", "## Timeout cause record (O3)"):
            self.assertIn(section.lstrip("# "), guide)
            self.assertIn("--caller", part(read("lab/README.md"), section, "\n## "), section)

    def test_the_contract_lists_every_outcome_of_a_read(self):
        table = read("docs/consistency-contract.md").split("| Outcome |", 1)[1].split("\n\n", 1)[0]
        named = {name for row in table.splitlines()[2:] for name in re.findall(r"`([A-Z_]+)`", row.split("|")[1])}
        self.assertEqual(named, set(READ_OUTCOMES))

    def test_the_contract_says_when_an_acknowledged_commit_is_unknown(self):
        self.assertIn("because no transaction was open, and a COMMIT after which the backend knows no result of the "
                      "request, yield `COMMIT_UNKNOWN` as well", squeeze(read("docs/consistency-contract.md")))

    def test_the_changelog_names_what_a_caller_sees_change(self):
        text = part(read("CHANGELOG.md"), "## 0.7.0 — unreleased", "\n## ")
        for words in ("one shared protected cycle", "`UNSUPPORTED:DEADLINE_REQUIRED`", "`AUTHORITY_UNKNOWN`",
                      "`INVALID_TOKEN`", "`READER_ROLE`", "`UNSUPPORTED:RESULT_LIMIT`", "`REJECTED`",
                      "`COMMIT_UNKNOWN` instead of `COMMITTED_NO_TOKEN`", "`COMMIT_UNKNOWN` instead of `WRITE_FAILED`",
                      "`TOPOLOGY_CHANGED`", "`lab/verify_shared_core.py`", "`txanchor_reader`",
                      "The extension, its SQL interface and the token do not change"):
            self.assertIn(words, text)


class Plan(unittest.TestCase):
    """The table of the validation plan names cases that exist, and the suites that run them."""

    def setUp(self):
        self.section = read("docs/validation.md").split("## Shared protected cycle checks\n", 1)[1].split("\n## ", 1)[0]
        self.rows = [row for row in self.section.split("| --- | --- |\n", 1)[1].split("\n\n", 1)[0].splitlines()]

    def test_scripts_exist(self):
        for path in re.findall(r"`((?:lab|test)/[\w*]+\.py)`", self.section):
            self.assertTrue(list(ROOT.glob(path)), path)

    def test_cases_exist(self):
        shared = {*plan.TOPOLOGY, plan.EQUAL_HISTORY, *plan.UNPROVED}
        lineage = read("lab/issuing_lineage_cases.py") if (ROOT / "lab/issuing_lineage_cases.py").is_file() else ""
        lineage += read("lab/verify_issuing_lineage.py")
        found = 0
        for row in self.rows:
            for script, names in re.findall(r"`lab/(\w+)\.py` \(([^)]*)\)", row):
                for name in re.findall(r"`([\w-]+)`", names):
                    found += 1
                    if script == "verify_shared_core":
                        self.assertIn(name, shared, row)
                    else:
                        self.assertIn(f'"{name}"', lineage, row)
        self.assertGreater(found, 8)

    def test_every_topology_case_of_the_suite_is_in_the_plan_table(self):
        table = squeeze(" ".join(self.rows))
        for words in ("Direct primary and physical standby", "Planned switchover", "Unplanned promotion",
                      "Selection among several standbys", "diverged and has reached a higher position",
                      "An address that leads to another node", "at any step of a write or a read",
                      "after the read and before its release", "A cascading standby"):
            self.assertIn(words, table)

    def test_the_kept_result_refers_to_the_new_checks(self):
        checks = part(read("docs/validation.md"), "## Contract negotiation checks", "\n## ")
        self.assertIn("covered by the [shared protected cycle checks](#shared-protected-cycle-checks)", checks)

    def test_the_testing_guide_gives_the_command_of_ci(self):
        step = read(".github/workflows/ci.yml").split("id: txa61_checks", 1)[1].split("- name:", 1)[0]
        port = re.search(r"--port (\d+)", step).group(1)
        testing = read("TESTING.md")
        self.assertRegex(testing, rf"lab/verify_shared_core\.py --root \"\$LAB_ROOT/shared-core\" --port {port} ")
        self.assertIn("lab/audit_shared_core.py", testing)


if __name__ == "__main__":
    unittest.main()
