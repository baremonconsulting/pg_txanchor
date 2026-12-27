import importlib.util
import pathlib
import re
import unittest


ROOT = pathlib.Path(__file__).resolve().parents[1]


def lab_module(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "lab" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Txa44ReportContractTests(unittest.TestCase):
    """The packaging of report-mode delivery (extension version 0.6.0)."""

    def test_update_script_adds_arm_with_delivery(self):
        script = (ROOT / "sql/pg_txanchor--0.5.0--0.6.0.sql").read_text(encoding="utf-8")
        self.assertIn('ALTER EXTENSION pg_txanchor UPDATE TO \'0.6.0\'', script)
        self.assertIn("CREATE FUNCTION txanchor.arm(request_id pg_catalog.text, "
                      "delivery pg_catalog.text)", script)
        self.assertIn("'MODULE_PATHNAME', 'pg_txanchor_arm_report'", script)
        self.assertIn("CREATE OR REPLACE FUNCTION txanchor.capabilities()", script)
        self.assertIn("'MODULE_PATHNAME', 'pg_txanchor_capabilities_0_6'", script)
        self.assertIn("REVOKE ALL ON FUNCTION txanchor.arm(pg_catalog.text, pg_catalog.text) "
                      "FROM PUBLIC;", script)
        self.assertIn("COMMENT ON FUNCTION txanchor.arm(pg_catalog.text, pg_catalog.text) IS",
                      script)
        # The update grants nothing: an administrator grants the new function.
        self.assertNotIn("GRANT", script)

    def test_package_and_schedule(self):
        control = (ROOT / "pg_txanchor.control").read_text(encoding="utf-8")
        self.assertIn("default_version = '0.7.0'", control)
        makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
        self.assertIn("sql/pg_txanchor--0.5.0--0.6.0.sql", makefile)
        schedule = (ROOT / "test/serial_schedule").read_text(encoding="utf-8")
        self.assertIn("test: pg_txanchor_report", schedule)
        for path in ["test/sql/pg_txanchor_report.sql", "test/expected/pg_txanchor_report.out"]:
            self.assertTrue((ROOT / path).is_file(), path)

    def test_capability_symbols_keep_their_versions(self):
        source = (ROOT / "src/txa_validation.c").read_text(encoding="utf-8")
        old = re.search(r"pg_txanchor_capabilities\(PG_FUNCTION_ARGS\)\s*\{(.*?)\}", source, re.S)
        new = re.search(r"pg_txanchor_capabilities_0_6\(PG_FUNCTION_ARGS\)\s*\{(.*?)\}", source,
                        re.S)
        self.assertIsNotNone(old)
        self.assertIsNotNone(new)
        self.assertIn('"pg_txanchor/0.5.0 txa-v2-exact direct-physical"', old.group(1))
        self.assertIn('"pg_txanchor/0.6.0 txa-v2-exact direct-physical token-report"',
                      new.group(1))



def workflow_steps():
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    return {step.splitlines()[0]: step for step in re.split(r"(?m)^      - ", ci)[1:]}


class ReportLabContractTests(unittest.TestCase):
    """T27 and the reference client: report delivery runs in the lab and in CI
    next to the unchanged TXA-2 matrix."""

    def setUp(self):
        self.steps = workflow_steps()

    def step(self, name):
        step = self.steps.get("name: " + name)
        self.assertIsNotNone(step, name)
        return step

    def test_txa2_matrix_step_is_unchanged(self):
        self.assertEqual(self.step("Run TXA-2 exact capture matrix"),
                         "name: Run TXA-2 exact capture matrix\n"
                         "        id: txa2\n"
                         "        run: |\n"
                         "          PG_CONFIG=\"$PG_PREFIX/bin/pg_config\" \\\n"
                         "            CLIENTS=32 TRANSACTIONS_PER_CLIENT=313 \\\n"
                         "            ./lab/verify_exact_capture.sh\n\n")
        script = (ROOT / "lab/verify_exact_capture.sh").read_text(encoding="utf-8")
        self.assertIn('"$PYTHON" "$LAB_DIR/capture_matrix.py" |& tee', script)

    def test_report_matrix_runs_in_ci_with_the_txa2_sample(self):
        names = list(self.steps)
        step = self.step("Run TXA-44 capture matrix with report delivery")
        self.assertIn("CLIENTS=32 TRANSACTIONS_PER_CLIENT=313", step)
        self.assertIn("./lab/verify_report_capture.sh", step)
        scan = self.step("Scan server logs after the TXA-44 report matrix")
        self.assertIn("steps.txa44.outcome != 'skipped'", scan)
        # On the lab that the TXA-2 matrix used, before the regression run stops it.
        self.assertLess(names.index("name: Run TXA-2 exact capture matrix"),
                        names.index("name: Run TXA-44 capture matrix with report delivery"))
        self.assertLess(names.index("name: Run TXA-44 capture matrix with report delivery"),
                        names.index("name: Stop physical replication lab"))
        script = (ROOT / "lab/verify_report_capture.sh").read_text(encoding="utf-8")
        self.assertIn('"$PYTHON" "$LAB_DIR/capture_matrix.py" report |& tee', script)
        self.assertIn("printf 'result=PASS\\n'", script)

    def test_reference_client_runs_in_ci_with_report_delivery(self):
        step = self.step("Run the TXA-44 reference client with report delivery")
        self.assertIn("lab/verify_report_client.py", step)
        self.assertIn("--cycles", step)
        self.step("Scan server logs after the TXA-44 reference client")

    def test_matrix_and_client_follow_the_client_rules(self):
        oracle = (ROOT / "lab/capture_oracle.py").read_text(encoding="utf-8")
        client = (ROOT / "lab/direct_client.py").read_text(encoding="utf-8")
        for source in (oracle, client):
            self.assertIn("token_report.NEGOTIATE_SQL", source)
            self.assertIn("token_report.armed_sequence(", source)
            self.assertIn("token_report.reported_outcome(", source)
            self.assertIn("get_parameter_status(token_report.PARAMETER)", source)
        fixture = (ROOT / "lab/direct_fixture.py").read_text(encoding="utf-8")
        self.assertIn("txanchor.arm(text, text)", fixture)

    def test_reference_client_stays_with_take_when_negotiation_fails(self):
        """Rule 1: a negotiation that fails for a missing privilege or a function
        the session's library lacks leaves the client with take."""
        client = (ROOT / "lab/direct_client.py").read_text(encoding="utf-8")
        body = client.split("def _report_delivery(self):", 1)[1].split("\n    def ", 1)[0]
        self.assertIn("except psycopg2.Error as error:", body)
        self.assertIn("token_report.negotiation_refused(error.pgcode)", body)
        cases = (ROOT / "lab/direct_report_cases.py").read_text(encoding="utf-8")
        self.assertIn("REVOKE EXECUTE ON FUNCTION txanchor.capabilities() FROM txanchor_client", cases)

    def test_install_check_follows_the_control_file(self):
        """The TXA-7 installation check expects the default version of the
        control file, so a version step cannot leave it failing."""
        tool = (ROOT / "lab/verify_candidate.py").read_text(encoding="utf-8")
        self.assertIn("pg_txanchor.control", tool)
        self.assertIn("default_version", tool)
        for version in ("0.5.0", "0.6.0"):
            self.assertNotIn(version, tool)
        self.assertIn("txanchor.arm(text, text)", tool)
        guide = read("lab/README.md")
        self.assertNotIn("install candidate 0.5.0", guide)


def read(path):
    return (ROOT / path).read_text(encoding="utf-8")


def squeeze(text):
    return " ".join(text.split())


class ReportDocumentationTests(unittest.TestCase):
    """The repository documents report delivery as experimental, with the upgrade
    steps and the visible changes that come with version 0.6.0."""

    def test_changelog_names_the_upgrade_steps_and_visible_changes(self):
        changelog = read("CHANGELOG.md")
        section = changelog.split("## 0.6.0 — unreleased", 1)[1].split("\n## ", 1)[0]
        for fact in ("experimental", "`txanchor.arm(text, text)`", "`shared_preload_libraries`",
                     "restart", "`pg_txanchor` prefix", "ParameterStatus", "token-report"):
            self.assertIn(fact, squeeze(section), fact)

    def test_readme_presents_report_delivery_as_experimental(self):
        readme = squeeze(read("README.md"))
        self.assertIn("SQL extension version 0.6.0", readme)
        self.assertIn("**Experimental token report.**", readme)
        self.assertIn("`pg_txanchor.commit_token`", readme)
        self.assertIn("lab/README.md#token-report-experimental", readme)

    def test_lab_guide_gives_the_negotiation_query_and_the_grant(self):
        token_report = lab_module("token_report")
        guide = read("lab/README.md")
        section = guide.split("### Token report (experimental)", 1)[1].split("\n## ", 1)[0]
        self.assertIn(squeeze(token_report.NEGOTIATE_SQL), squeeze(section))
        self.assertIn("R1:<seq>:<request-id>:<outcome>", section)
        grant = guide.split("CREATE ROLE txanchor_client NOLOGIN;", 1)[1].split("```", 1)[0]
        self.assertIn("txanchor.arm(text, text)", grant)

    def test_testing_guide_and_validation_plan_list_the_report_checks(self):
        testing = read("TESTING.md")
        for name in ("pg_txanchor_report", "./lab/verify_report_capture.sh", "lab/verify_report_client.py"):
            self.assertIn(name, testing)
        self.assertIn("## Token report checks", read("docs/validation.md"))
        self.assertIn("`txanchor.arm(request_id, 'report')`", read("docs/architecture.md"))

    def test_visibility_needs_pg_read_all_settings_and_the_arming_identity(self):
        changelog = squeeze(read("CHANGELOG.md").split("## 0.6.0 — unreleased", 1)[1].split("\n## ", 1)[0])
        architecture = squeeze(read("docs/architecture.md"))
        for name, text in (("CHANGELOG.md", changelog), ("docs/architecture.md", architecture)):
            with self.subTest(document=name):
                self.assertIn("`pg_read_all_settings`", text)
                self.assertIn("role and session user that armed", text)
                self.assertNotIn("only to the role that armed", text)

    def test_one_owner_until_the_value_is_read_and_clear_before_handing_over(self):
        readme = squeeze(read("README.md"))
        owner = readme.split("**One owner per session.**", 1)[1].split(" - **", 1)[0]
        self.assertIn("until the client has read the value after the ReadyForQuery of its `COMMIT`", owner)
        report = readme.split("**Token report.**", 1)[1].split(" - **", 1)[0]
        guide = squeeze(read("lab/README.md").split("### Token report (experimental)", 1)[1].split("\n## ", 1)[0])
        for name, text in (("README.md", report), ("lab/README.md", guide)):
            with self.subTest(document=name):
                self.assertIn("until the next value or clear", text)
                self.assertIn("run `DISCARD ALL` before the connection passes to another application user", text)
        self.assertIn("until the client has read the value after the ReadyForQuery of the `COMMIT`", guide)

    def test_upgrade_notes_cover_the_negotiation_privilege_and_old_libraries(self):
        changelog = squeeze(read("CHANGELOG.md").split("## 0.6.0 — unreleased", 1)[1].split("\n## ", 1)[0])
        guide = squeeze(read("lab/README.md").split("### Token report (experimental)", 1)[1].split("\n## ", 1)[0])
        for name, text in (("CHANGELOG.md", changelog), ("lab/README.md", guide)):
            with self.subTest(document=name):
                self.assertIn("EXECUTE on `txanchor.capabilities()`", text)
                self.assertIn("must reconnect", text)
        self.assertIn("42501", guide)
        self.assertIn("42883", guide)

    def test_validation_plan_names_the_startup_value_under_preload(self):
        validation = squeeze(read("docs/validation.md"))
        self.assertIn("including a logical replication connection, receives the empty value at startup",
                      validation)
        self.assertIn("A role without EXECUTE on `arm(text, text)` or on `capabilities()`", validation)


class ReportClientRuleTests(unittest.TestCase):
    """The client rules of report delivery in the reference client (design 4.8)."""

    def setUp(self):
        self.rules = lab_module("token_report")

    def test_negotiation_needs_the_capability_word_and_the_privilege(self):
        supported = self.rules.report_supported
        word = "pg_txanchor/0.6.0 txa-v2-exact direct-physical token-report"
        self.assertTrue(supported(word, True))
        self.assertFalse(supported(word, False))
        self.assertFalse(supported(word, None))
        # 0.5.0: no word, and to_regprocedure finds no arm(text, text).
        self.assertFalse(supported("pg_txanchor/0.5.0 txa-v2-exact direct-physical", None))
        self.assertFalse(supported("pg_txanchor/0.7.0 token-reporting", True))
        self.assertFalse(supported(None, True))

    def test_a_negotiation_refused_by_privilege_or_function_means_take(self):
        """Rule 1: insufficient privilege on capabilities() (42501) and a
        function the session's library lacks (42883) offer no token report;
        any other error stays an error."""
        refused = self.rules.negotiation_refused
        self.assertTrue(refused("42501"))
        self.assertTrue(refused("42883"))
        for code in (None, "", "08006", "57014", "57P01", "40001", "42P01", "XX000"):
            with self.subTest(code=code):
                self.assertFalse(refused(code))

    def test_only_armed_with_a_sequence_number_arms(self):
        sequence = self.rules.armed_sequence
        self.assertEqual(sequence("ARMED:0"), "0")
        self.assertEqual(sequence("ARMED:4503599627370495"), "4503599627370495")
        for reply in ["ARMED", "ARMED:", "ARMED:007", "ARMED:12x", "ARMED:-1", " ARMED:1",
                      "UNSUPPORTED:TOKEN_DELIVERY", "UNSUPPORTED:ALREADY_ARMED", None]:
            with self.subTest(reply=reply):
                self.assertIsNone(sequence(reply))

    def test_sequence_numbers_pair_as_strings_never_as_floats(self):
        """T8: 2^53 + 1 and 2^53 are one double, so a client that converted the
        sequence number would take the token of another arm for its own."""
        outcome = self.rules.reported_outcome
        self.assertEqual(float("9007199254740993"), float("9007199254740992"))
        value = "R1:9007199254740992:rp-1:TXA1:v2:exact:1:2:3:4:0/1:0/2:5:" + "0" * 32 + ":rp-1"
        self.assertIsNone(outcome(value, "9007199254740993", "rp-1"))
        self.assertEqual(outcome(value, "9007199254740992", "rp-1"),
                         "TXA1:v2:exact:1:2:3:4:0/1:0/2:5:" + "0" * 32 + ":rp-1")

    def test_only_an_own_value_carries_an_outcome(self):
        outcome = self.rules.reported_outcome
        self.assertEqual(outcome("R1:7:rp-1:UNAVAILABLE:ABORTED", "7", "rp-1"), "UNAVAILABLE:ABORTED")
        for value, sequence, request in [
                ("", "7", "rp-1"), (None, "7", "rp-1"), ("R1:7:rp-1:UNAVAILABLE:ABORTED", None, "rp-1"),
                ("R1:7:rp-2:UNAVAILABLE:ABORTED", "7", "rp-1"), ("R1:8:rp-1:UNAVAILABLE:ABORTED", "7", "rp-1"),
                ("R1:07:rp-1:UNAVAILABLE:ABORTED", "7", "rp-1"), ("R2:7:rp-1:UNAVAILABLE:ABORTED", "7", "rp-1"),
                ("R1:7:rp-1", "7", "rp-1")]:
            with self.subTest(value=value, sequence=sequence, request=request):
                self.assertIsNone(outcome(value, sequence, request))


if __name__ == "__main__":
    unittest.main()
