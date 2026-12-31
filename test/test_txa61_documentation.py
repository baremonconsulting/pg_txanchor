"""What the documents say about the shared protected cycle, compared with the code.

A reader acts on the names, options, limits and case names of these texts, so each test takes them
from the text and looks for them in the code, or the other way round."""

import ast
import os
import re
import sys
import unittest
import unittest.mock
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

    def test_the_order_in_which_a_result_is_decided(self):
        """The code is held to it by test_txa68_request_ownership.py."""
        self.assertIn("A result is decided in this order: the cycle, the workload's own check, the last look at the "
                      "deadline. The last two can only refuse.", self.text)
        for name in DOCUMENTS:
            self.assertNotIn("the cycle, the deadline, the workload's own check", squeeze(read(name)), name)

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
        """Seven witnesses of four kinds on the write path, and one of a promotion."""
        self.assertEqual(set(plan.WITNESSES), {"witness-write-lost", "witness-other-commits", "witness-twin",
                                               "witness-twin-without-id", "witness-take-lost"})
        self.assertEqual(7, sum(len(plan.witness_cases(caller)) for caller in plan.CALLERS))
        for words in ("commits there on its own, and its answer is lost",
                      "another client that receives this backend commits it",
                      "runs in another transaction that armed the same request",
                      "without the query of the transaction ID",
                      "`COMMIT` reaches a backend with a transaction of its own, which acknowledges it, and the answer "
                      "that delivers the token is lost",
                      "A standby that the operator did not designate is promoted with the same history"):
            self.assertIn(words, self.text)
        for name in ("lab/README.md", "docs/validation.md", "docs/architecture.md"):
            self.assertIn("imitation witness", read(name), name)

    def test_the_groups_of_the_suite_are_described(self):
        self.assertEqual(plan.EXPIRED, 30)
        self.assertIn("Thirty writes wait behind one lock when their deadline passes", self.text)
        self.assertEqual({*plan.LOGIN_SETTINGS, *plan.READER_SETTINGS},
                         {"DateStyle", "client_encoding", "statement_timeout", "default_transaction_isolation"})
        self.assertIn("a date style, a client encoding, a time zone, a statement timeout or, for a reader, a default "
                      "isolation level", self.text)
        self.assertEqual(plan.USERS["writer-user-able"], plan.EXACT)
        self.assertIn("for a write also to a user with every privilege that the write needs", self.text)
        self.assertEqual({(stop.fixed, stop.ends) for stop in plan.STOPPED.values()},
                         {(False, False), (False, True), (True, True)})
        self.assertIn("stands still before its last look at the deadline, with its time ending meanwhile or not, or "
                      "right after that look until its time is over", self.text)
        self.assertEqual((plan.QUEUE_LIMITS, set(plan.QUEUED)),
                         (dict(read_limit=1, read_queue=3), {"expired-in-queue", "interrupted-in-queue"}))
        self.assertIn("one reader session at a time and a queue of three", self.text)
        self.assertIn("runs out of time or is interrupted", self.text)

    def test_what_the_check_of_the_role_does_not_see(self):
        self.assertEqual(plan.ROLES[plan.SWITCH], "SATISFIED")
        roles = part(read("lab/README.md"), "The two logins cannot be one.", "## ")
        for words in ("a role that the login may only switch to or administer", "an owner whose own privileges were "
                      "revoked", "a view or a `SECURITY DEFINER` function that writes for the login"):
            self.assertIn(words, roles)

    def test_which_answers_carry_the_incarnation(self):
        """Every other statement of a cycle is one that the guide names as without it."""
        sql, = sb.load("contract_sql")
        text = squeeze(read("lab/README.md"))
        self.assertIn("The statement that checks the role, every observation and the protected read return the "
                      "document as well", text)
        self.assertIn("`arm`, the query of the transaction ID and the delivery of the token do not return the document",
                      text)
        for statement in (sql.ARM_SQL, sql.REPORT_ARM_SQL, sql.TRANSACTION_ID_SQL, sql.TAKE_SQL):
            self.assertNotIn("txanchor.negotiate()", statement)
        for statement in (sql.OBSERVE_SQL, sb.receipts.READER_ROLE_SQL, sb.receipts.ReceiptRead.statement):
            self.assertIn("txanchor.negotiate()", statement)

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

    def test_what_the_client_counts_at_its_limits(self):
        """The table has each value of the counter `admission` with the answers that the caller gets for it."""
        table = read("lab/README.md").split("| Value of `admission` |", 1)[1].split("\n\n", 1)[0].splitlines()[2:]
        documented = {row.split("|")[1].strip(" `"): set(re.findall(r"`([A-Z]+:[A-Z_]+)`", row)) for row in table}
        gate, client = sb.load("admission_gate", "direct_client")
        answers = {"admitted": set()}
        for counted, part, answer, left in (("rejected", "admission.enter", gate.Admission("rejected", 0.0), 30),
                                            ("expired", "admission.enter", gate.Admission("expired", 0.0), 30),
                                            ("late", "admission.enter", gate.Admission("late", 0.0), 30),
                                            ("late", "admission.enter", gate.Admission("late", 0.0), 0),
                                            ("connection_limit", "connections.take", False, 30)):
            clock = sb.Clock()
            deadline = sb.Deadline(60, clock=clock)
            clock.now = deadline.at - left
            direct = sb.Client()
            owner, name = part.split(".")
            with unittest.mock.patch.object(getattr(direct, owner), name, return_value=answer), \
                    unittest.mock.patch.object(direct.admission, "leave"), \
                    self.assertRaises(client.Refusal) as refused, direct.open("reader", deadline=deadline):
                pass
            outcome, reason = refused.exception.outcome, refused.exception.reason
            answers.setdefault(counted, set()).add(outcome if ":" in outcome else f"{outcome}:{reason}")
            self.assertEqual(1, direct.counters.snapshot()["admission", counted])
        self.assertEqual(answers, documented)

    def test_when_the_time_of_a_read_ends_at_the_gate(self):
        self.assertIn("ends `read_reserve_s` before its deadline, at a free slot as in the queue", self.section)

    def test_the_deadline_is_no_promise_of_a_response_time(self):
        for words in ("The last look at the deadline decides the request", "not when the caller gets it",
                      "Nothing interrupts the workload's own check"):
            self.assertIn(words, self.section)

    def test_the_limits_that_the_server_applies(self):
        """They travel as startup options, so no statement of a connection runs without them."""
        sql, client = sb.load("contract_sql", "direct_client")
        for seconds, words in ((sql.STATEMENT_TIMEOUT_S, "after 65 seconds"),
                               (client.CANCEL_LIMIT_S, "after one second on the connection of a cancel")):
            self.assertIn(words, self.section)
            options = sql.startup_options(seconds, isolation=False)
            self.assertIn({"after 65 seconds": "statement_timeout=65s"}.get(words, "statement_timeout=1s"), options)
            self.assertIn("client_connection_check_interval=500ms", options)
        self.assertIn("checks every half second whether the client of a running statement has gone", self.section)

    def test_a_date_style_that_the_client_refuses(self):
        self.assertIn("`UNSUPPORTED:ENVIRONMENT` unless the variable `PGDATESTYLE` is unset, empty or `default`, or "
                      "begins with `ISO`", self.section)
        module, authority = sb.load("direct_client", "direct_authority")
        # With an accepted value the client goes on to the authority file, which does not exist.
        client = module.DirectClient(authority.AuthorityFile(ROOT / "no such file", operator_uid=os.getuid()),
                                     user="writer", passfile="unused")
        self.addCleanup(client.close)
        for style, reason in (("German", "ENVIRONMENT"), ("DMY", "ENVIRONMENT"), ("", "DECLARATION"),
                              ("default", "DECLARATION"), ("ISO, DMY", "DECLARATION"), (None, "DECLARATION")):
            with self.subTest(style=style), unittest.mock.patch.dict(os.environ):
                os.environ.pop("PGDATESTYLE", None)
                if style is not None:
                    os.environ["PGDATESTYLE"] = style
                with self.assertRaises(module.Refusal) as refused, client.open("reader", deadline=module.Deadline(1)):
                    pass
                self.assertEqual(reason, refused.exception.reason)

    def test_connections_that_no_bound_counts(self):
        self.assertIn("neither are the connections of the diagnostics sampler", self.section)
        self.assertIn("at most one connection to the writer and one to the reader at a time",
                      part(read("lab/README.md"), "## Timeout cause record (O3)", "\n## "))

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
                "ran only against scripted answers", "has not been qualified across the laboratory suites",
                "the receipt client captures as before")
        for name in DOCUMENTS:
            text = squeeze(read(name))
            for words in gone:
                self.assertNotIn(words, text, name)

    def test_a_file_without_lineage_stops_both(self):
        """What the clients answer is in LineageTests of test_txa61_client.py."""
        self.assertIn("A file without `lineage` stops both clients, which cannot tell two branches apart without it: a "
                      "capture, and a read of a dependency that carries an incarnation, answer `AUTHORITY_UNKNOWN`",
                      part(read("lab/README.md"), "## Validate TXA-59", "\n## "))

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

    def test_the_contract_says_when_a_result_is_determined(self):
        self.assertIn("One logical request owns each reference-client session until its result is determined. That "
                      "is the last look at its deadline, after every check that can refuse the result.",
                      squeeze(read("docs/consistency-contract.md")))

    def test_the_contract_says_when_an_acknowledged_commit_is_unknown(self):
        self.assertIn("because no transaction was open, and a COMMIT after which the backend knows no result of the "
                      "request, yield `COMMIT_UNKNOWN` as well", squeeze(read("docs/consistency-contract.md")))

    def test_the_changelog_names_what_a_caller_sees_change(self):
        text = part(read("CHANGELOG.md"), "## 0.7.0 — unreleased", "\n## ")
        for words in ("one shared protected cycle", "`UNSUPPORTED:DEADLINE_REQUIRED`", "`AUTHORITY_UNKNOWN`",
                      "`INVALID_TOKEN`", "`READER_ROLE`", "`UNSUPPORTED:RESULT_LIMIT`", "`REJECTED`",
                      "`COMMIT_UNKNOWN` instead of `COMMITTED_NO_TOKEN`", "`COMMIT_UNKNOWN` instead of `WRITE_FAILED`",
                      "`TOPOLOGY_CHANGED`", "`lab/verify_shared_core.py`", "`txanchor_reader`",
                      "A read whose deadline passes during that check is `TIMEOUT`", "`TIMEOUT:RESERVE`",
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
        shared = {*plan.TOPOLOGY, plan.EQUAL_HISTORY, *plan.UNPROVED, *plan.STOPPED, *plan.QUEUED}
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

    def test_the_results_that_are_kept_without_their_steps(self):
        """Each audit that accepts such results says so with a marker."""
        groups = dict(audit_direct_protocol="the thousand transport reads of the direct protocol suite",
                      audit_timeout_record="the writes of the timeout-record suite",
                      audit_shared_core="the writes of the shared-core suite that expire behind one lock")
        self.assertEqual(set(groups), {path.stem for path in (ROOT / "lab").glob("audit_*.py")
                                       if "UNTRACED" in path.read_text(encoding="utf-8")} - {"audit_core"})
        listed = part(self.section, "Three groups of results are kept without their steps:", ".")
        for group in groups.values():
            self.assertIn(group, listed)

    def test_the_cases_of_an_owned_session_and_of_the_queue_are_in_the_plan_table(self):
        for name in (*plan.STOPPED, *plan.QUEUED):
            self.assertIn(f"`{name}`", " ".join(self.rows))

    def test_every_topology_case_of_the_suite_is_in_the_plan_table(self):
        table = squeeze(" ".join(self.rows))
        for words in ("Direct primary and physical standby", "Planned switchover", "Unplanned promotion",
                      "Selection among several standbys", "diverged and has reached a higher position",
                      "An address that leads to another node", "at each statement of a write, from `BEGIN` to the "
                      "delivery of the token, and at each statement of a read",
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
