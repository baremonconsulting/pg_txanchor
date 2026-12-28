import hashlib
import pathlib
import re
import unittest


ROOT = pathlib.Path(__file__).resolve().parents[1]

# The install and update scripts of the versions that earlier revisions of
# main carried.  A database that ran one of them holds what it created, so a
# later change of the script would make a fresh installation differ from an
# existing one.
EARLIER_SCRIPTS = {
    "pg_txanchor--0.1.0.sql": "991e2d11891e8cc3c8367aa137e88436065a9355fc8bf84eb419097eb6391e49",
    "pg_txanchor--0.1.0--0.2.0.sql": "31cf4e7f1cc08bcff3978a26dd407b23b50e7adac87cc854b5b2e89344c38b05",
    "pg_txanchor--0.2.0.sql": "69e2a3463c0dce320de14b85da29787e920a9e7b2eb7488721480c3f61f0c2ad",
    "pg_txanchor--0.2.0--0.3.0.sql": "522cff002b5395f1616ac5f483fe440d88fd5efa4020903147aedfaba8797a12",
    "pg_txanchor--0.3.0.sql": "b9e5abb27d46526e762dfb10bfb67873bd044276f88b77c702715ab8c86b1afb",
    "pg_txanchor--0.3.0--0.4.0.sql": "25ab04f9e8dd525375a830cd05b3741c606cf32d4c3035ff9bd5b6881afe7dd2",
    "pg_txanchor--0.4.0.sql": "879d0657ea74a9f659455ff21ed31acece7f3b58f31111e0b131206c8da30e89",
    "pg_txanchor--0.4.0--0.5.0.sql": "9dd4baca70707fe1194e58e54f8e22b38ec9ce19e41e7623b5b88947e29700b3",
    "pg_txanchor--0.5.0--0.6.0.sql": "f13e0bb3da99361553ee084e8a80afe42386502375eee4da6b59a9555d5a0c0c",
}

SCRIPT = "pg_txanchor--0.6.0--0.7.0.sql"


def read(path):
    return (ROOT / path).read_text(encoding="utf-8")


def squeeze(text):
    return " ".join(text.split())


def statements(script):
    """The SQL statements of a script without its comments and psql lines."""
    lines = [line for line in script.splitlines()
             if not line.startswith(("--", "\\"))]
    return [squeeze(part) for part in "\n".join(lines).split(";\n") if part.strip()]


class NegotiationPackagingTests(unittest.TestCase):
    """Extension version 0.7.0 adds txanchor.negotiate() with an update script
    of its own and a C symbol of its own."""

    def test_earlier_scripts_are_unchanged(self):
        found = {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
                 for path in (ROOT / "sql").glob("*.sql") if path.name != SCRIPT}
        self.assertEqual(EARLIER_SCRIPTS, found)

    def test_update_script_adds_one_function_and_nothing_else(self):
        found = statements(read("sql/" + SCRIPT))
        self.assertEqual([
            "CREATE FUNCTION txanchor.negotiate() RETURNS pg_catalog.text "
            "AS 'MODULE_PATHNAME', 'pg_txanchor_negotiate_0_7' "
            "LANGUAGE C SECURITY INVOKER STABLE PARALLEL RESTRICTED",
            "REVOKE ALL ON FUNCTION txanchor.negotiate() FROM PUBLIC",
        ], found[:2])
        self.assertEqual(3, len(found))
        self.assertTrue(found[2].startswith("COMMENT ON FUNCTION txanchor.negotiate() IS '"))
        # The comment says what a caller must know before it places the call.
        for words in ("Experimental", "Not a capture call"):
            self.assertIn(words, found[2])

    def test_update_script_refuses_to_run_outside_alter_extension(self):
        first = read("sql/" + SCRIPT).splitlines()[0]
        self.assertEqual("\\echo Use \"ALTER EXTENSION pg_txanchor UPDATE TO '0.7.0'\" "
                         "to load this file. \\quit", first)

    def test_package_names_the_version_and_the_script(self):
        self.assertIn("default_version = '0.7.0'", read("pg_txanchor.control"))
        makefile = read("Makefile")
        data = makefile.split("DATA =", 1)[1].split("\n\n", 1)[0]
        self.assertIn("sql/" + SCRIPT, data)
        for name in EARLIER_SCRIPTS:
            self.assertIn("sql/" + name, data)
        schedule = read("test/serial_schedule").split()
        self.assertEqual("pg_txanchor_negotiate", schedule[-1])
        for path in ("test/sql/pg_txanchor_negotiate.sql",
                     "test/expected/pg_txanchor_negotiate.out"):
            self.assertTrue((ROOT / path).is_file(), path)

    def test_library_defines_every_symbol_that_a_script_binds(self):
        """A database keeps the objects of the version it has installed, so the
        library keeps the symbol of every function of every version."""
        defined = set()
        for path in (ROOT / "src").glob("*.c"):
            defined.update(re.findall(r"^PG_FUNCTION_INFO_V1\((\w+)\);$",
                                      path.read_text(encoding="utf-8"), re.M))
        bound = set()
        for path in (ROOT / "sql").glob("*.sql"):
            bound.update(re.findall(r"'MODULE_PATHNAME',\s*'(\w+)'",
                                    path.read_text(encoding="utf-8")))
        self.assertIn("pg_txanchor_negotiate_0_7", bound)
        self.assertEqual(set(), bound - defined)

    def test_library_version_is_the_default_version(self):
        control = re.search(r"^default_version = '([^']+)'$", read("pg_txanchor.control"), re.M)
        library = re.search(r'^#define TXA_LIBRARY_VERSION "([^"]+)"$',
                            read("src/pg_txanchor.c"), re.M)
        self.assertIsNotNone(control)
        self.assertIsNotNone(library)
        self.assertEqual(control.group(1), library.group(1))

    def test_existing_identifiers_keep_their_answers(self):
        """capabilities() and probe_version() answer as they did before."""
        script = read("sql/" + SCRIPT)
        for name in ("capabilities", "probe_version"):
            self.assertNotIn(name, script)
        validation = read("src/txa_validation.c")
        self.assertIn('"pg_txanchor/0.6.0 txa-v2-exact direct-physical token-report"', validation)
        self.assertIn('"pg_txanchor/0.5.0 txa-v2-exact direct-physical"', validation)
        self.assertIn('"pg_txanchor/0.4.0 pg19-exact-capture-probe"', read("src/pg_txanchor.c"))

    def test_install_check_identifies_the_library_by_the_negotiation_diagnostics(self):
        """capabilities() keeps the identifier of 0.6.0, so the installation check of
        the candidate reads the library's own version from the diagnostics of
        negotiate()."""
        tool = read("lab/verify_candidate.py")
        self.assertNotIn("txanchor.capabilities()", tool)
        self.assertIn('"SELECT txanchor.negotiate()"', tool)
        for member in ('"extension_version"', '"library_version"'):
            self.assertIn(member, tool)

    def test_capture_matrix_accepts_the_default_version(self):
        control = re.search(r"^default_version = '([^']+)'$", read("pg_txanchor.control"), re.M)
        oracle = read("lab/capture_oracle.py")
        accepted = re.search(r"extension in \{([^}]*)\}", oracle)
        self.assertIsNotNone(accepted)
        self.assertIn(control.group(1), re.findall(r'"([^"]+)"', accepted.group(1)))


def part(text, start, end):
    """The text between a heading or a marker and the next end marker, with white space collapsed."""
    return squeeze(text.split(start, 1)[1].split(end, 1)[0])


class NegotiationDocumentationTests(unittest.TestCase):
    """What the repository says about txanchor.negotiate() and about the negotiation
    of the laboratory client.  Each test names facts that a reader acts on."""

    STATES = ("SERVER_VERSION_UNQUALIFIED", "BACKEND_INCARNATION_UNAVAILABLE", "PROTOCOL_UNPROVED")

    def guide(self):
        return part(read("lab/README.md"), "### Contract negotiation (experimental)", "\n### ")

    def architecture(self):
        return part(read("docs/architecture.md"), "## Contract negotiation (experimental)", "\n## ")

    def changelog(self):
        return part(read("CHANGELOG.md"), "## 0.7.0 — unreleased", "\n## ")

    def checks(self):
        return part(read("docs/validation.md"), "## Contract negotiation checks", "\n## ")

    def function_comment(self):
        """The comment in front of the C function, as running text."""
        comment = read("src/pg_txanchor.c").split("/*\n * negotiate() of version 0.7.0:", 1)[1]
        return squeeze(re.sub(r"(?m)^ \*", "", comment.split(" */\nDatum\npg_txanchor_negotiate_0_7(", 1)[0]))

    def parser_comment(self):
        """What the parser of the laboratory client says about the answer that it accepts."""
        return squeeze(read("lab/negotiation.py").split("def parse(row):", 1)[1].split('"""', 2)[1])

    def test_guide_lists_the_new_grant(self):
        grant = part(read("lab/README.md"), "CREATE ROLE txanchor_client NOLOGIN;", "```")
        self.assertIn("txanchor.negotiate()", grant)
        self.assertIn("Versions before 0.7.0 have no `txanchor.negotiate()`", squeeze(read("lab/README.md")))
        for name, text in (("lab/README.md", self.guide()), ("CHANGELOG.md", self.changelog()),
                           ("README.md", part(read("README.md"), "**Upgrade.**", "**Check.**"))):
            with self.subTest(document=name):
                self.assertIn("EXECUTE on `txanchor.negotiate()`", text)
                # A session that only reads negotiates as well.
                self.assertRegex(text, "writer and (the )?reader")

    def test_readme_names_the_versions_that_a_database_reports(self):
        readme = squeeze(read("README.md"))
        self.assertIn("Version 0.7.0 on `main`", readme)
        self.assertIn("`v0.6.0-preview.1`", readme)
        self.assertIn("`pg_extension.extversion` is `0.7.0`", readme)
        self.assertIn("should return `0.7.0`", readme)
        self.assertIn("UPDATE TO '0.7.0'", readme)
        # The two older identifiers answer as before.
        self.assertIn("`pg_txanchor/0.4.0 pg19-exact-capture-probe`", readme)
        self.assertIn("`pg_txanchor/0.6.0 txa-v2-exact direct-physical token-report`", readme)

    def test_guide_gives_the_statement_and_the_members_of_the_document(self):
        guide = self.guide()
        self.assertIn("SELECT txanchor.negotiate();", guide)
        for member in ("contracts", "capabilities", "arming_modes", "incarnation", "diagnostics",
                       "system_identifier", "database_oid", "backend_pid", "backend_start_us", "random",
                       "extension_version", "library_version", "library_server_version_num"):
            self.assertIn(f"`{member}`", guide, member)
        for value in ("`txa-physical/1`", "`explicit`", "`token-report`"):
            self.assertIn(value, guide)
        self.assertIn("database in which it is called", guide)
        self.assertIn("standalone", guide)
        self.assertIn("outside a transaction block", guide)
        self.assertIn("simple query protocol", guide)

    def test_documents_name_the_closed_list_of_states_in_the_order_of_their_precedence(self):
        guide, architecture = self.guide(), self.architecture()
        # The rows of the state table follow the order in which the function reports.
        rows = [guide.index(f"| `{state}` |") for state in self.STATES]
        self.assertEqual(sorted(rows), rows)
        self.assertIn("reports the first in this order", guide)
        self.assertIn("first `SERVER_VERSION_UNQUALIFIED`, then `BACKEND_INCARNATION_UNAVAILABLE`, "
                      "then `PROTOCOL_UNPROVED`", architecture)
        for name, text in (("lab/README.md", guide), ("docs/architecture.md", architecture)):
            with self.subTest(document=name):
                self.assertIn("`ready`", text)
                self.assertIn("closed for contract major 1", text)
        self.assertIn("never reports `LATE_LOAD`", guide)
        self.assertIn("never as an error", guide)

    def test_guide_says_what_can_be_null_and_that_no_node_identifier_is_returned(self):
        for name, text in (("lab/README.md", self.guide()), ("docs/architecture.md", self.architecture())):
            with self.subTest(document=name):
                self.assertIn("only member that can be null", text)
                self.assertIn("no node identifier", text)

    def test_every_description_says_when_the_incarnation_is_null(self):
        """Null exactly when the random value could not be drawn.  The state is then
        BACKEND_INCARNATION_UNAVAILABLE, or SERVER_VERSION_UNQUALIFIED, which is reported first."""
        for name, text in (("lab/README.md", self.guide()), ("docs/architecture.md", self.architecture()),
                           ("src/pg_txanchor.c", self.function_comment()),
                           ("lab/negotiation.py", self.parser_comment())):
            with self.subTest(document=name):
                self.assertRegex(text, r"null exactly when [^.]*could not [^.]*\. The state is then "
                                       r"`?BACKEND_INCARNATION_UNAVAILABLE`?, or `?SERVER_VERSION_UNQUALIFIED`?")
                # No description limits a null incarnation to one state.
                self.assertNotRegex(text, r"null,? (and )?only (in|with)")
                self.assertNotIn("null, in the state", text)
        # The row of the first state says so as well.
        row = part(read("lab/README.md"), "| `SERVER_VERSION_UNQUALIFIED` |", "\n")
        self.assertIn("`incarnation` is null", row)
        # The order of the two states on a server of another release rests on the code.
        self.assertIn("null incarnation in that state", self.checks())

    def test_descriptions_say_which_calls_protocol_unproved_can_answer(self):
        """A standalone negotiation statement in the simple protocol is never answered
        PROTOCOL_UNPROVED.  The reason is not limited to the extended protocol: it also answers a
        FunctionCall message, and it can answer a call that loads the library in a portal of its
        own inside a statement of the simple protocol.  As the comment of the function says, the
        portal that is active when the library loads decides, not the kind of statement: the
        EXECUTE case of the suite is an example, not the rule."""
        guide, comment, checks = self.guide(), self.function_comment(), self.checks()
        capture = part(read("lab/README.md"), "## Exact capture protocol", "\n### ")
        self.assertNotIn("answers only a call that arrives in the extended query protocol", guide)
        self.assertNotIn("only to a call that arrives with the extended protocol", comment)
        self.assertNotIn("only to statements in the extended protocol", checks)
        self.assertIn("never answered `PROTOCOL_UNPROVED`", guide)
        self.assertIn("never answered PROTOCOL_UNPROVED", comment)
        for name, text in (("lab/README.md", guide), ("src/pg_txanchor.c", comment), ("docs/validation.md", checks)):
            with self.subTest(document=name):
                self.assertIn("FunctionCall message", text)
                self.assertIn("EXECUTE", text)
                self.assertIn("portal of its own", text)
        self.assertIn("A load in a FunctionCall message is answered `PROTOCOL_UNPROVED` as well", checks)
        for name, text in (("lab/README.md", guide), ("src/pg_txanchor.c", comment)):
            with self.subTest(document=name):
                self.assertIn("It can also answer a call that loads the library in a portal of its own", text)
        # No description makes the EXECUTE case of the suite the rule for every EXECUTE.
        for name, text in (("lab/README.md", guide), ("lab/README.md, capture protocol", capture),
                           ("docs/validation.md", checks)):
            with self.subTest(document=name):
                self.assertIn("the portal that is active when the library loads", text)
                self.assertIn("the kind of statement", text)
                self.assertNotIn("from inside `EXECUTE`", text)
        # The guide names a load in a portal of its own that EXECUTE does not make, and the
        # negotiation statement as a statement that needs nothing more.
        for name, text in (("lab/README.md", guide), ("lab/README.md, capture protocol", capture)):
            with self.subTest(document=name):
                self.assertIn("calls the function directly", text)
                self.assertIn("the portal in which `EXECUTE` runs a prepared statement", text)
                self.assertIn("the cursor portal in which a PL/pgSQL `FOR` loop runs its query", text)
        # The capture protocol no longer exempts every other simple-query statement, and a load in
        # a portal of its own still needs one more.
        self.assertNotIn("a load by a plain simple-query statement need nothing more", capture)
        self.assertIn("one more simple-query statement", capture)
        # The suite case calls the function in the target list of its prepared statement.
        self.assertIn("target list of a prepared statement", checks)
        # What ends the state, and what the client sends, stay as they were.
        self.assertIn("One top-level statement in the simple query protocol", guide)
        self.assertIn("The repetition rule of the client therefore runs live only in a case of the shared "
                      "protected cycle checks", checks)

    def test_guide_says_what_the_capability_word_means(self):
        """The word is about the backend that answers, and about publishing: the server does not
        know whether a published value reaches the client."""
        guide = self.guide()
        self.assertIn("`token-report` says that this backend can publish", guide)
        self.assertNotIn("can deliver a result", guide)
        self.assertIn("A regular backend offers the word", guide)
        self.assertIn("logical replication connection (`replication=database`)", guide)
        self.assertIn("`UNSUPPORTED:TOKEN_DELIVERY`", guide)
        self.assertIn("depends on the route", guide)
        # The function keeps the experimental identifier of the validator unchanged.
        self.assertIn("`txanchor.capabilities()`", guide)

    def test_validation_plan_records_the_checks_of_the_capability_word(self):
        checks = self.checks()
        for fact in ("| Capability word |", "`ARMED:`", "`UNSUPPORTED:TOKEN_DELIVERY`",
                     "logical replication connection", "`shared_preload_libraries`",
                     "A server of another minor release offers no word", "background worker"):
            self.assertIn(fact, checks, fact)

    def test_validation_plan_says_how_each_preload_case_shows_its_preload(self):
        checks = self.checks()
        for fact in ("an answer that a backend without the preload does not give", "`UNSUPPORTED:LATE_LOAD`",
                     "which the check requires", "shows the preload itself with a first block that arms"):
            self.assertIn(fact, checks, fact)

    def test_validation_plan_records_the_check_of_the_statement_under_a_search_path(self):
        checks = self.checks()
        for fact in ("| Statement and `search_path` |", "names its schema", "in front of `pg_catalog`",
                     "keeps the bound"):
            self.assertIn(fact, checks, fact)

    def test_durability_settings_are_named_as_outside_the_state(self):
        readme = part(read("README.md"), "**Contract negotiation.**", "\n- **")
        for name, text in (("lab/README.md", self.guide()), ("README.md", readme),
                           ("docs/architecture.md", self.architecture())):
            with self.subTest(document=name):
                for setting in ("`fsync`", "`wal_level`", "`synchronous_commit`"):
                    self.assertIn(setting, text)
                self.assertIn("`COMMITTED_NO_TOKEN`", text)
                self.assertIn("`UNAVAILABLE:DURABILITY_UNPROVED`", text)
                self.assertIn("role of the node", text)

    def test_guide_says_that_capture_does_not_recognise_the_call(self):
        guide = self.guide()
        self.assertIn("not one of the calls that capture recognises", guide)
        for outcome in ("`UNAVAILABLE:UNSUPPORTED_EFFECT`", "`UNAVAILABLE:NO_TOKEN`",
                        "`UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS`"):
            self.assertIn(outcome, guide)
        readme = part(read("README.md"), "**Contract negotiation.**", "\n- **")
        self.assertIn("leaves the transaction without a token", readme)

    def test_architecture_states_the_result_shape_and_the_symbol_rule(self):
        architecture = self.architecture()
        for words in ("one `text` value", "never changes", "no check of a row type",
                      "`pg_txanchor_negotiate_0_7`", "symbol of its own", "keeps every earlier symbol",
                      "`STABLE`", "`PARALLEL RESTRICTED`", "privileges of the caller", "revoked from `PUBLIC`",
                      "parallel worker", "without hooks", "`DISCARD ALL`", "`RESET ALL`", "drawn once",
                      "not a configuration parameter", "must not branch"):
            self.assertIn(words, architecture, words)
        table = part(read("docs/architecture.md"), "| Interface | Purpose |", "\n\n")
        self.assertIn("`txanchor.negotiate()`", table)

    def test_guide_gives_the_rules_of_the_laboratory_client(self):
        guide = self.guide()
        for words in ("42883", "3F000", "42501", "`UNSUPPORTED`", "`CANCELLED`", "`TOPOLOGY_CHANGED`",
                      "`TIMEOUT`", "8192", "repeats the negotiation once", "ignores",
                      "session user and the current user", "`lab/negotiation.py`"):
            self.assertIn(words, guide, words)

    def test_documents_say_for_what_the_kept_result_is_used(self):
        for name, text in (("lab/README.md", self.guide()), ("CHANGELOG.md", self.changelog()),
                           ("docs/validation.md", self.checks()),
                           ("README.md", part(read("README.md"), "**Contract negotiation.**", "\n- **"))):
            with self.subTest(document=name):
                self.assertIn("for the life of one session", text)
        # The checks of the negotiation alone do not show that later cycles may use the result.
        self.assertIn("not by the checks above", self.checks())

    def test_the_earlier_functions_are_described_as_unchanged_and_unused(self):
        # The reference client reads neither string, also not for the token report.
        for name, text in (("lab/README.md", self.guide()), ("CHANGELOG.md", self.changelog())):
            with self.subTest(document=name):
                self.assertIn("`txanchor.capabilities()`", text)
                self.assertIn("`txanchor.probe_version()`", text)
        for name in ("direct_client", "backend_lease", "protected_cycle", "contract_sql", "receipt_workload",
                     "application_profile"):
            code = re.sub(r'""".*?"""|#[^\n]*', "", read(f"lab/{name}.py"), flags=re.S)
            self.assertNotRegex(code, r"txanchor\.(capabilities|probe_version)\(", name)

    def test_changelog_names_the_upgrade_steps_and_the_visible_changes(self):
        changelog = self.changelog()
        for fact in ("experimental", "`txanchor.negotiate()`", "ALTER EXTENSION pg_txanchor UPDATE",
                     "42883", "must reconnect", "`shared_preload_libraries`", "restart",
                     "sends the negotiation in every session", "`lab/verify_negotiation.py`"):
            self.assertIn(fact, changelog, fact)
        self.assertLess(read("CHANGELOG.md").index("## 0.7.0 — unreleased"),
                        read("CHANGELOG.md").index("## Unreleased — laboratory qualification (SQL version 0.6.0)"))

    def test_validation_plan_records_what_the_checks_observed_and_where_evidence_ends(self):
        checks = self.checks()
        for fact in ("`pg_txanchor_negotiate`", "`lab/verify_negotiation.py`", "`lab/verify_unqualified_server.sh`",
                     "`test/test_txa60_negotiation.py`", "42883", "3F000", "42501", "58P01", "pg_upgrade",
                     "`PROTOCOL_UNPROVED`", "`BACKEND_INCARNATION_UNAVAILABLE`", "`SERVER_VERSION_UNQUALIFIED`",
                     "`SET LOCAL synchronous_commit = off`", "`COMMITTED_NO_TOKEN`", "injection points",
                     "not run in CI", "`dynamic_library_path`", "scripted"):
            self.assertIn(fact, checks, fact)

    def test_testing_guide_lists_the_suite_and_the_checks(self):
        testing = read("TESTING.md")
        self.assertIn("runs eight suites one at a time", testing)
        for name in ("`pg_txanchor_negotiate`", "lab/verify_negotiation.py", "test_txa60_negotiation"):
            self.assertIn(name, testing)

    def test_user_documents_do_not_present_the_test_hook_as_a_feature(self):
        # A build with injection points can make the random draw fail in a test.
        for name in ("README.md", "CHANGELOG.md", "docs/architecture.md", "SECURITY.md", "docs/scope.md"):
            with self.subTest(document=name):
                self.assertNotIn("pg-txanchor-incarnation-random", read(name))
                self.assertNotIn("injection", read(name).lower())

    def test_example_loads_the_library_with_the_negotiation_statement(self):
        example = part(read("README.md"), "## Example", "```sql")
        self.assertIn("`SELECT txanchor.negotiate()`", example)
        capture = part(read("lab/README.md"), "## Exact capture protocol", "Send each command")
        self.assertIn("`SELECT txanchor.negotiate()`", capture)


class NegotiationWorkflowTests(unittest.TestCase):
    """CI runs the check of the mixed upgrade states with a port block of its own, scans
    the server logs of its clusters and keeps its evidence."""

    PREVIOUS = "5c5203e8dd0c6d076f7605f28cc09fbed1ce7fe4"

    def setUp(self):
        self.ci = read(".github/workflows/ci.yml")

    def step(self, name):
        return self.ci.split(f"      - name: {name}\n", 1)[1].split("\n      - name: ", 1)[0]

    def test_ci_installs_the_previous_version_into_a_copy_of_the_installation(self):
        step = self.step("Install the previous extension version into a copy of the PostgreSQL installation")
        self.assertIn('cp -a "$PG_PREFIX" "$TXA60_PREVIOUS_PREFIX"', step)
        # The copy first loses the files of this version, then receives the previous ones.
        uninstall = step.index('make PG_CONFIG="$TXA60_PREVIOUS_PREFIX/bin/pg_config" uninstall')
        install = step.index('make -C "$TXA60_PREVIOUS_SRC" PG_CONFIG="$TXA60_PREVIOUS_PREFIX/bin/pg_config" install')
        self.assertLess(uninstall, install)
        self.assertIn(f"git archive {self.PREVIOUS} | tar -x -C \"$TXA60_PREVIOUS_SRC\"", step)
        self.assertRegex(step, r"(?m)^        shell: bash$")
        for variable in ("TXA60_ROOT", "TXA60_PREVIOUS_SRC", "TXA60_PREVIOUS_PREFIX"):
            self.assertIn(f'echo "{variable}=$RUNNER_TEMP/', self.ci)

    def test_ci_runs_the_check_with_both_installations(self):
        step = self.step("Check contract negotiation on mixed upgrade states and library loads")
        self.assertIn("id: txa60_checks", step)
        self.assertRegex(step, r'PG_CONFIG="\$PG_PREFIX/bin/pg_config" python3 -B lab/verify_negotiation\.py \\\n'
                               r' +--root "\$TXA60_ROOT" --port [0-9]+ \\\n'
                               r' +--old-pg-config "\$TXA60_PREVIOUS_PREFIX/bin/pg_config"')
        self.assertLess(self.ci.index("lab/verify_history_cache.py"), self.ci.index("lab/verify_negotiation.py"))

    def test_the_check_has_a_port_block_of_its_own(self):
        first = int(re.search(r"--root \"\$TXA60_ROOT\" --port ([0-9]+)", self.ci).group(1))
        per_seed = int(re.search(r"(?m)^PORTS_PER_SEED = ([0-9]+)$", read("lab/lineage_lab.py")).group(1))
        block = set(range(first, first + per_seed))
        others = set()
        for other in re.findall(r"--port ([0-9]+)", self.ci):
            if int(other) != first:
                others.update(range(int(other), int(other) + per_seed))
        lineage = read("lab/verify_lineage.sh")
        txa3 = int(re.search(r"PORT=\$\{TXA3_PORT:-([0-9]+)\}", lineage).group(1))
        runs = int(re.search(r"RUNS=\$\{TXA3_RUNS:-([0-9]+)\}", lineage).group(1))
        others.update(range(txa3, txa3 + runs * per_seed))
        others.update(range(15491, 15491 + 100))
        self.assertEqual(4, len(re.findall(r"--port ([0-9]+)", self.ci)) - 1)
        self.assertFalse(block & others, sorted(block & others))
        self.assertTrue(max(block) < 32768)

    def test_server_logs_of_the_check_are_scanned_and_its_evidence_is_kept(self):
        condition = "        if: always() && steps.txa60_checks.outcome != 'skipped'\n"
        scan = self.step("Scan server logs after the TXA-60 checks")
        self.assertIn(condition, scan)
        self.assertIn('--pg-ref "$PG_TAG" --label "TXA-60 checks" "$TXA60_ROOT"', scan)
        upload = self.step("Upload the TXA-60 check evidence")
        self.assertIn(condition, upload)
        self.assertIn("name: pg-txanchor-txa60-evidence${{ matrix.artifact_suffix }}", upload)
        for pattern in ("${{ env.TXA60_ROOT }}/*.jsonl", "${{ env.TXA60_ROOT }}/*.log",
                        "${{ env.TXA60_ROOT }}/result.json"):
            self.assertIn(pattern, upload)
        self.assertIn("if-no-files-found: error", upload)
        self.assertLess(self.ci.index("lab/verify_negotiation.py"), self.ci.index('--label "TXA-60 checks"'))


if __name__ == "__main__":
    unittest.main()
