import os
import pathlib
import subprocess
import tempfile
import unittest


ROOT = pathlib.Path(__file__).resolve().parents[1]


class Txa1RepositoryContractTests(unittest.TestCase):
    def test_pg19_lab_and_pgxs_probe_contract(self):
        required = [
            "README.md",
            ".github/workflows/ci.yml",
            "docs/scope.md",
            "docs/architecture.md",
            "docs/validation.md",
            "evidence/TXA-1/result.md",
            "Makefile",
            "pg_txanchor.control",
            "sql/pg_txanchor--0.1.0.sql",
            "src/pg_txanchor.c",
            "test/sql/pg_txanchor.sql",
            "test/expected/pg_txanchor.out",
            "lab/build_pg19.sh",
            "lab/start_lab.sh",
            "lab/verify_replay.sh",
            "lab/stop_lab.sh",
            "lab/README.md",
        ]
        missing = [path for path in required if not (ROOT / path).is_file()]
        self.assertEqual([], missing)

        build = (ROOT / "lab/build_pg19.sh").read_text()
        self.assertIn("REL_19_0", build)
        self.assertIn("--enable-tap-tests", build)
        self.assertIn("--with-openssl", build)

        start_lab = (ROOT / "lab/start_lab.sh").read_text()
        self.assertIn("lab.conf", start_lab)
        self.assertIn("SHOW data_directory", start_lab)
        self.assertIn("REFUSE", start_lab)

        ci = (ROOT / ".github/workflows/ci.yml").read_text()
        self.assertNotIn("${{ runner.temp }}", ci)
        self.assertIn("$RUNNER_TEMP", ci)
        self.assertIn("libipc-run-perl", ci)
        self.assertIn("python3 -B lab/verify_repository.py", ci)
        self.assertRegex(ci, r"(?m)^[ \t]+- uses: actions/checkout@[0-9a-f]{40}[ \t]+# v5$")
        self.assertNotIn("actions/checkout@v4", ci)
        self.assertIn("./lab/start_lab.sh", ci)
        self.assertIn("./lab/verify_replay.sh", ci)
        self.assertIn("./lab/stop_lab.sh", ci)

        control = (ROOT / "pg_txanchor.control").read_text()
        self.assertIn("relocatable = false", control)
        self.assertIn("trusted = false", control)

        install_sql = (ROOT / "sql/pg_txanchor--0.1.0.sql").read_text()
        self.assertNotIn("CREATE SCHEMA pg_", install_sql)
        self.assertIn("CREATE SCHEMA txanchor", install_sql)

    def test_shell_scripts_are_syntactically_valid(self):
        for path in sorted((ROOT / "lab").glob("*.sh")):
            subprocess.run(["bash", "-n", str(path)], check=True)

    def test_existing_unidentified_lab_is_refused_before_sql(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            primary = root / "lab" / "primary"
            primary.mkdir(parents=True)
            (primary / "PG_VERSION").write_text("19\n")
            pg_config = root / "pg_config"
            pg_config.write_text("#!/bin/sh\nprintf '%s\\n' /nonexistent\n")
            pg_config.chmod(0o755)
            env = os.environ | {
                "LAB_ROOT": str(root / "lab"),
                "PG_CONFIG": str(pg_config),
            }
            result = subprocess.run(
                [str(ROOT / "lab/start_lab.sh")],
                env=env,
                text=True,
                capture_output=True,
            )
            self.assertEqual(2, result.returncode)
            self.assertIn("REFUSE: existing clusters lack lab.conf", result.stderr)


if __name__ == "__main__":
    unittest.main()
