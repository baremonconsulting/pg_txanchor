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


if __name__ == "__main__":
    unittest.main()
