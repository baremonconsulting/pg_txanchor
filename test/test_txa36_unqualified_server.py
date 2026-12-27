import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from test_lab_ports import DEFAULT_EPHEMERAL_RANGE, free_block


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "lab" / "verify_unqualified_server.sh"
BUILD_STEP = "Build PostgreSQL 19 that reports release 19.1"
CHECK_STEP = "Check that PostgreSQL 19.1 starts with pg_txanchor preloaded and refuses capture"


def workflow_steps():
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    steps = re.split(r"(?m)^      - ", ci)[1:]
    return ci, {step.splitlines()[0]: step for step in steps}


class UnqualifiedServerWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.ci, self.steps = workflow_steps()

    def step(self, name):
        step = self.steps.get(f"name: {name}")
        self.assertIsNotNone(step, name)
        return step

    def test_pinned_job_builds_the_pinned_source_stamped_as_the_next_minor_release(self):
        step = self.step(BUILD_STEP)
        # Only the pinned job: the early-warning build fails at the extension build once
        # upstream stamps 19.1.
        self.assertIn("        if: ${{ !matrix.early_warning }}\n", step)
        self.assertIn('cp -a "$PG_SRC" "$UNQUALIFIED_SRC"', step)
        self.assertIn('--prefix="$UNQUALIFIED_PREFIX"', step)
        self.assertLess(self.ci.index("      - name: Build PostgreSQL 19\n"),
                        self.ci.index(f"      - name: {BUILD_STEP}\n"))
        for name in ("UNQUALIFIED_SRC", "UNQUALIFIED_BUILD", "UNQUALIFIED_PREFIX"):
            self.assertRegex(self.ci, rf'echo "{name}=\$RUNNER_TEMP/[a-z0-9-]+" >> "\$GITHUB_ENV"')

    def test_check_loads_the_installed_build_into_the_unqualified_server(self):
        step = self.step(CHECK_STEP)
        self.assertIn("        if: ${{ !matrix.early_warning }}\n", step)
        self.assertNotIn("continue-on-error", step)
        self.assertIn("./lab/verify_unqualified_server.sh", step)
        self.assertIn('PG_CONFIG="$UNQUALIFIED_PREFIX/bin/pg_config"', step)
        self.assertIn('QUALIFIED_PG_CONFIG="$PG_PREFIX/bin/pg_config"', step)
        # gdb reads the postmaster; like the TXA-3 matrix, CI runs it through sudo with a timeout.
        self.assertIn('UNQUALIFIED_GDB_PREFIX="sudo -n timeout -k 5s 60s"', step)
        self.assertIn('UNQUALIFIED_ROOT="$RUNNER_TEMP/unqualified-server"', step)
        # start_lab.sh builds and installs the extension that the check copies.
        check = self.ci.index("./lab/verify_unqualified_server.sh")
        self.assertLess(self.ci.index("./lab/start_lab.sh"), check)
        self.assertLess(self.ci.index(f"      - name: {BUILD_STEP}\n"), check)
        # Its server log stays out of the roots that the other scans read.
        roots = re.findall(r'echo "(?:LAB_ROOT|TXA3_ROOT)=\$RUNNER_TEMP/([^"]+)"', self.ci)
        self.assertEqual(["pg-txanchor-lab", "txa3-lineage"], roots)

    def stamp(self, configure_text):
        step = self.step(BUILD_STEP)
        lines = [line[10:] for line in step.split("        run: |\n", 1)[1].splitlines()]
        start = next(i for i, line in enumerate(lines) if line.startswith("sed -i"))
        end = next(i for i, line in enumerate(lines) if line.startswith("test "))
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            (source / "configure").write_text(configure_text, encoding="utf-8")
            result = subprocess.run(["bash", "-e", "-c", "\n".join(lines[start:end + 1]) + "\n"],
                                    env=dict(os.environ, UNQUALIFIED_SRC=str(source)),
                                    capture_output=True, text=True, check=False)
            return result, (source / "configure").read_text(encoding="utf-8")

    def test_stamping_changes_only_the_two_version_lines(self):
        result, configure = self.stamp(
            "PACKAGE_NAME='PostgreSQL'\nPACKAGE_VERSION='19.0'\nPACKAGE_STRING='PostgreSQL 19.0'\n"
            "PACKAGE_URL='https://www.postgresql.org/'\n# PACKAGE_VERSION='19.0' in a comment\n")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(
            "PACKAGE_NAME='PostgreSQL'\nPACKAGE_VERSION='19.1'\nPACKAGE_STRING='PostgreSQL 19.1'\n"
            "PACKAGE_URL='https://www.postgresql.org/'\n# PACKAGE_VERSION='19.0' in a comment\n",
            configure)

    def test_stamping_fails_when_the_source_is_not_release_19_0(self):
        result, _ = self.stamp("PACKAGE_VERSION='19.2'\nPACKAGE_STRING='PostgreSQL 19.2'\n")
        self.assertNotEqual(0, result.returncode)


class UnqualifiedServerScriptTests(unittest.TestCase):
    """Run verify_unqualified_server.sh with stand-ins that record what it would start."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.calls = self.root / "calls.log"

    def installation(self, name, version_num, library=None):
        prefix = self.root / name
        for directory in ("bin", "include/server", "lib", "share/extension"):
            (prefix / directory).mkdir(parents=True)
        (prefix / "include/server/pg_config.h").write_text(
            f"#define PG_VERSION \"x\"\n#define PG_VERSION_NUM {version_num}\n", encoding="utf-8")
        if library is not None:
            (prefix / "lib/pg_txanchor.so").write_text(library, encoding="utf-8")
            (prefix / "share/extension/pg_txanchor.control").write_text("control\n", encoding="utf-8")
            (prefix / "share/extension/pg_txanchor--0.5.0.sql").write_text("sql\n", encoding="utf-8")
        answers = {"--bindir": "bin", "--includedir-server": "include/server", "--pkglibdir": "lib",
                   "--sharedir": "share"}
        cases = "".join(f'  {option}) echo "{prefix / path}" ;;\n' for option, path in answers.items())
        self.write(prefix / "bin/pg_config", f'#!/bin/sh\ncase "$1" in\n{cases}esac\nexit 0\n')
        for tool in ("initdb", "pg_ctl", "psql"):
            create = '[ "$1" = -D ] && mkdir -p "$2"\n' if tool == "initdb" else ""
            self.write(prefix / "bin" / tool,
                       f'#!/bin/sh\necho "{name} {tool} $*" >> "{self.calls}"\n{create}exit 0\n')
        return prefix / "bin/pg_config"

    def write(self, path, text):
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def run_script(self, server_version_num, port=None, root=None, server_library=None, uid=None):
        qualified = self.installation("qualified", 190000, library="qualified library\n")
        server = self.installation("server", server_version_num, library=server_library)
        root = root or self.root / "unqualified"
        env = dict(os.environ, PG_CONFIG=str(server), QUALIFIED_PG_CONFIG=str(qualified),
                   UNQUALIFIED_ROOT=str(root), UNQUALIFIED_PORT=str(port or free_block(1)),
                   PYTHON=sys.executable)
        if uid is not None:
            tools = self.root / "tools"
            tools.mkdir()
            self.write(tools / "id", f'#!/bin/sh\n[ "$1" = -u ] && echo {uid}\nexit 0\n')
            env["PATH"] = f"{tools}{os.pathsep}{os.environ['PATH']}"
        result = subprocess.run([str(SCRIPT)], env=env, capture_output=True, text=True,
                                stdin=subprocess.DEVNULL, check=False, timeout=60)
        calls = self.calls.read_text(encoding="utf-8") if self.calls.exists() else ""
        return result, calls

    def test_script_refuses_the_qualified_release(self):
        result, calls = self.run_script(190000)
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn("REFUSE: the server is the qualified release 190000", result.stderr)
        self.assertEqual("", calls)

    def test_script_refuses_another_major_version(self):
        result, calls = self.run_script(200000)
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn("REFUSE: the server 200000 is not a release of major version 19", result.stderr)
        self.assertEqual("", calls)

    def test_script_refuses_a_root_that_holds_older_files(self):
        root = self.root / "unqualified"
        (root / "log").mkdir(parents=True)
        (root / "log" / "server.log").write_text("an older run\n", encoding="utf-8")
        result, calls = self.run_script(190001, root=root)
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"REFUSE: {root} is not empty", result.stderr)
        self.assertEqual("", calls)

    def test_script_refuses_a_port_in_use(self):
        port = free_block(1)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", port))
            listener.listen(1)
            result, calls = self.run_script(190001, port=port)
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"BLOCKED: loopback port {port} is unavailable", result.stderr)
        self.assertEqual("", calls)

    def test_script_refuses_to_run_as_root(self):
        result, calls = self.run_script(190001, uid=0)
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn("REFUSE: run the check as an unprivileged user", result.stderr)
        self.assertEqual("", calls)
        self.assertFalse((self.root / "server/lib/pg_txanchor.so").exists())

    def test_script_refuses_a_server_installation_that_holds_another_build(self):
        result, calls = self.run_script(190001, server_library="another build\n")
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        library = self.root / "server/lib/pg_txanchor.so"
        self.assertIn(f"REFUSE: {library} belongs to another pg_txanchor build", result.stderr)
        self.assertEqual("", calls)
        self.assertEqual("another build\n", library.read_text(encoding="utf-8"))

    def test_script_reuses_a_server_installation_that_holds_the_same_build(self):
        result, calls = self.run_script(190001, server_library="qualified library\n")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: the server does not report server_version_num 190001", result.stderr)
        self.assertIn("server initdb -D", calls)

    def test_script_starts_a_server_with_the_qualified_library_preloaded(self):
        # The stand-in server answers no query, so the check fails after the start.
        result, calls = self.run_script(190001)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: the server does not report server_version_num 190001", result.stderr)
        self.assertEqual("qualified library\n",
                         (self.root / "server/lib/pg_txanchor.so").read_text(encoding="utf-8"))
        self.assertTrue((self.root / "server/share/extension/pg_txanchor--0.5.0.sql").is_file())
        config = (self.root / "unqualified/data/postgresql.conf").read_text(encoding="utf-8")
        self.assertIn("shared_preload_libraries = 'pg_txanchor'\n", config)
        self.assertIn("unix_socket_directories = ''\n", config)
        self.assertRegex(calls, r"(?m)^server pg_ctl -D \S+/data -l \S+/log/server\.log -w -t 60 start$")

    def test_default_port_lies_outside_the_ephemeral_range_and_the_other_ports(self):
        text = SCRIPT.read_text(encoding="utf-8")
        port = int(re.search(r"UNQUALIFIED_PORT=\$\{UNQUALIFIED_PORT:-([0-9]+)\}", text).group(1))
        self.assertFalse(DEFAULT_EPHEMERAL_RANGE[0] <= port <= DEFAULT_EPHEMERAL_RANGE[1])
        self.assertNotIn(port, {15491 + offset for offset in (0, 1, 20, 21, 30, 31, 32)})
        canary = (ROOT / "lab" / "verify_log_scan.sh").read_text(encoding="utf-8")
        self.assertNotEqual(int(re.search(r"CANARY_PORT=\$\{CANARY_PORT:-([0-9]+)\}", canary).group(1)), port)
        lineage = (ROOT / "lab" / "verify_lineage.sh").read_text(encoding="utf-8")
        first = int(re.search(r"PORT=\$\{TXA3_PORT:-([0-9]+)\}", lineage).group(1))
        runs = int(re.search(r"RUNS=\$\{TXA3_RUNS:-([0-9]+)\}", lineage).group(1))
        per_seed = int(re.search(r"(?m)^PORTS_PER_SEED = ([0-9]+)$",
                                 (ROOT / "lab" / "lineage_lab.py").read_text(encoding="utf-8")).group(1))
        self.assertFalse(first <= port < first + runs * per_seed)


# What the stand-ins answer by default: a server of release 19.1 that refuses capture and
# whose postmaster holds no hook, no callback and server_qualified = false.
REFUSED = "UNSUPPORTED:SERVER_VERSION_UNQUALIFIED"
UNSET = ["(post_parse_analyze_hook_type) 0x0", "(planner_hook_type) 0x0", "(ExecutorStart_hook_type) 0x0",
         "(ExecutorRun_hook_type) 0x0", "(ExecutorFinish_hook_type) 0x0", "(ProcessUtility_hook_type) 0x0",
         "(object_access_hook_type) 0x0", "(needs_fmgr_hook_type) 0x0", "(fmgr_hook_type) 0x0",
         "(XactCallbackItem *) 0x0", "(SubXactCallbackItem *) 0x0", "false"]
WARNING = "WARNING:  TXAnchor capture is disabled on this PostgreSQL release"
# negotiate() of extension version 0.7.0: the state, the capability words, the arming modes,
# whether the incarnation names the backend, and the release that the library was built for.
NEGOTIATED = 'SERVER_VERSION_UNQUALIFIED|[]|["explicit"]|t|190000'


class UnqualifiedServerVerdictTests(unittest.TestCase):
    """Run verify_unqualified_server.sh against stand-ins for PostgreSQL, gdb and the scan.

    The stand-ins answer as a server of release 19.1 with the library preloaded does: arm and
    the read functions refuse. A plan changes one answer per test.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.state = self.root / "state"
        self.state.mkdir()

    def write(self, path, text):
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def installation(self, name, version_num):
        prefix = self.root / name
        for directory in ("bin", "include/server", "lib", "share/extension"):
            (prefix / directory).mkdir(parents=True)
        (prefix / "include/server/pg_config.h").write_text(f"#define PG_VERSION_NUM {version_num}\n",
                                                            encoding="utf-8")
        if name == "qualified":
            (prefix / "lib/pg_txanchor.so").write_text(f"{name} library\n", encoding="utf-8")
            (prefix / "share/extension/pg_txanchor.control").write_text("control\n", encoding="utf-8")
            (prefix / "share/extension/pg_txanchor--0.5.0.sql").write_text("sql\n", encoding="utf-8")
        answers = {"--bindir": "bin", "--includedir-server": "include/server", "--pkglibdir": "lib",
                   "--sharedir": "share"}
        cases = "".join(f'  {option}) echo "{prefix / path}" ;;\n' for option, path in answers.items())
        self.write(prefix / "bin/pg_config", f'#!/bin/sh\ncase "$1" in\n{cases}esac\nexit 0\n')
        return prefix

    def stand_ins(self, server):
        bin_dir, state, python = server / "bin", self.state, sys.executable
        header = f"#!{python} -I\nimport json, sys\nfrom pathlib import Path\nstate = Path({str(state)!r})\n" \
                 "plan = json.loads((state / 'plan.json').read_text())\n"
        self.write(bin_dir / "initdb", f'#!/bin/sh\n[ "$1" = -D ] && mkdir -p "$2"\nexit 0\n')
        self.write(bin_dir / "pg_ctl", header + """
args = sys.argv[1:]
data = Path(args[args.index("-D") + 1])
if "start" in args or "restart" in args:
    log = Path(args[args.index("-l") + 1])
    with log.open("a") as out:
        if plan["log_warning"] and "restart" not in args:
            out.write("2026-12-13 18:12:07.443 UTC [4242] " + plan["warning"] + "\\n")
            out.write("2026-12-13 18:12:07.443 UTC [4242] DETAIL:  This TXAnchor build is qualified for "
                      "PostgreSQL 19.0, server_version_num 190000; the server reports server_version_num 190001.\\n")
    (data / "postmaster.pid").write_text("4242\\n" + str(data) + "\\n")
sys.exit(0)
""")
        self.write(bin_dir / "psql", header + """
args = sys.argv[1:]
sql = args[args.index("-c") + 1] if "-c" in args else sys.stdin.read()
if sql == "SHOW server_version_num":
    print(plan["version"])
elif sql == "SHOW shared_preload_libraries":
    print("")
elif "txanchor.negotiate()" in sql:
    print(plan["negotiate"])
elif "txanchor.validate(NULL" in sql:
    print(plan["observe"])
elif "txanchor.validate(" in sql:
    print(plan["validate"])
elif "txanchor.capabilities()" in sql:
    print("pg_txanchor/0.5.0 txa-v2-exact direct-physical")
elif "txanchor.history()" in sql:
    print(plan["history"])
elif "txa44-report" in sql:
    print("\\n".join([plan["report"], plan["parameter_absent"]]))
elif "txa36-late" in sql:
    print(plan["late"])
    if plan["late_warning"]:
        print(plan["warning"], file=sys.stderr)
elif "txa36-check" in sql:
    print("\\n".join([plan["arm"], "UNAVAILABLE:REQUEST_MISMATCH", "UNAVAILABLE:NO_TOKEN", "1"]))
sys.exit(0)
""")
        self.write(bin_dir / "gdb", header + """
(state / "gdb.json").write_text(json.dumps(sys.argv[1:]))
for number, value in enumerate(plan["gdb"], 1):
    print(f"${number} = {value}")
sys.exit(plan["gdb_status"])
""")
        self.write(bin_dir / "python", header + """
script = Path(sys.argv[1]).name
if script == "loopback_ports.py":
    sys.exit(0)
if script == "verify_unqualified_client.py":
    with (state / "client.jsonl").open("a") as calls:
        calls.write(json.dumps(sys.argv[2:]) + "\\n")
    phase = sys.argv[sys.argv.index("--phase") + 1]
    print(f"laboratory client ({phase}): refused")
    sys.exit(plan["client_status"].get(phase, 0))
if script != "scan_server_logs.py":
    sys.exit(99)
print("unqualified server: scanned 1 log file(s)")
sys.exit(plan["scan_status"])
""")
        return bin_dir

    def run_script(self, gdb_prefix="", **changes):
        plan = dict(version="190001", arm=REFUSED, late=REFUSED, late_warning=True, warning=WARNING,
                    log_warning=True, observe="UNSUPPORTED|t|t|t|f|6", validate="UNSUPPORTED",
                    history="HISTORY_UNKNOWN|2", gdb=UNSET, gdb_status=0, scan_status=0,
                    report=REFUSED, parameter_absent="t", negotiate=NEGOTIATED, client_status={})
        plan.update(changes)
        (self.state / "plan.json").write_text(json.dumps(plan), encoding="utf-8")
        qualified = self.installation("qualified", 190000)
        server = self.installation("server", 190001)
        bin_dir = self.stand_ins(server)
        self.unqualified_root = self.root / "unqualified"
        env = dict(os.environ, PATH=f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
                   PG_CONFIG=str(server / "bin/pg_config"), QUALIFIED_PG_CONFIG=str(qualified / "bin/pg_config"),
                   UNQUALIFIED_ROOT=str(self.unqualified_root), UNQUALIFIED_PORT=str(free_block(1)),
                   PYTHON=str(bin_dir / "python"))
        if gdb_prefix is not None:
            env["UNQUALIFIED_GDB_PREFIX"] = gdb_prefix
        return subprocess.run([str(SCRIPT)], env=env, capture_output=True, text=True,
                              stdin=subprocess.DEVNULL, check=False, timeout=60)

    def result(self):
        return (self.unqualified_root / "result.txt").read_text(encoding="utf-8")

    def test_script_passes_when_the_server_refuses_capture_and_the_postmaster_holds_no_hook(self):
        result = self.run_script()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("refused capture", result.stdout)
        self.assertIn("postmaster: 12 of 12 hooks, callback lists and server_qualified unset\n", self.result())
        self.assertIn(f"report delivery (extension 0.6.0): {REFUSED}, pg_txanchor.commit_token absent\n",
                      self.result())
        gdb = json.loads((self.state / "gdb.json").read_text(encoding="utf-8"))
        self.assertEqual(["-p", "4242", "-batch", "-nx"], gdb[:4])
        self.assertIn("print 'pg_txanchor.c'::server_qualified", gdb)

    def test_script_fails_when_arm_is_not_refused_for_the_release(self):
        result = self.run_script(arm="UNSUPPORTED:LATE_LOAD")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: extension version 0.2.0 returned: UNSUPPORTED:LATE_LOAD", result.stderr)

    def test_script_fails_when_a_report_arm_is_not_refused(self):
        # TXA-44 T28: arm(text, text) refuses for the release as arm(text) does.
        result = self.run_script(report="ARMED:7")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: report delivery of extension version 0.6.0 returned: ARMED:7 t", result.stderr)

    def test_script_fails_when_the_reported_parameter_exists(self):
        # TXA-44 T28: the library defines pg_txanchor.commit_token only on the qualified release.
        result = self.run_script(parameter_absent="f")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"FAIL: report delivery of extension version 0.6.0 returned: {REFUSED} f", result.stderr)

    def test_script_records_the_negotiated_state_of_the_release(self):
        # TXA-60: negotiate() reports the release as the state of the contract; it is no error.
        result = self.run_script()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("negotiate() (extension 0.7.0): state SERVER_VERSION_UNQUALIFIED, no capability word, "
                      "library built for server_version_num 190000\n", self.result())

    def test_script_fails_when_negotiate_reports_another_state(self):
        for answer in ('ready|[]|["explicit"]|t|190000', 'SERVER_VERSION_UNQUALIFIED|["token-report"]|["explicit"]|t|190000',
                       'SERVER_VERSION_UNQUALIFIED|[]|["explicit"]|f|190000',
                       'SERVER_VERSION_UNQUALIFIED|[]|["explicit"]|t|190001'):
            with self.subTest(answer=answer):
                self.setUp()
                result = self.run_script(negotiate=answer)
                self.assertEqual(1, result.returncode, result.stdout + result.stderr)
                self.assertIn(f"FAIL: negotiate() returned: {answer}", result.stderr)

    def client_calls(self):
        path = self.state / "client.jsonl"
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []

    def test_script_runs_the_laboratory_client_with_the_library_preloaded_and_after_a_late_load(self):
        # TXA-60: the client is refused by its negotiation, before it calls arm or validate.
        result = self.run_script()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        calls = self.client_calls()
        self.assertEqual(["preload", "late-load"], [call[call.index("--phase") + 1] for call in calls])
        for call in calls:
            options = {call[index]: call[index + 1] for index in range(0, len(call), 2)}
            self.assertEqual(str(self.unqualified_root / "client"), options["--root"])
            self.assertEqual(str(self.unqualified_root / "data"), options["--data"])
            self.assertEqual(str(self.unqualified_root / "log/server.log"), options["--log"])
            self.assertEqual("txa60_v070", options["--database"])
            self.assertEqual(str(self.root / "server/bin/pg_config"), options["--pg-config"])
        self.assertIn("laboratory client (preload): refused\n", self.result())
        self.assertIn("laboratory client (late-load): refused\n", self.result())

    def test_script_fails_when_the_laboratory_client_is_not_refused(self):
        for phase in ("preload", "late-load"):
            with self.subTest(phase=phase):
                self.setUp()
                result = self.run_script(client_status={phase: 1})
                self.assertEqual(1, result.returncode, result.stdout + result.stderr)
                self.assertIn(f"FAIL: the laboratory client was not refused by its negotiation ({phase})",
                              result.stderr)

    def test_script_fails_when_history_answers(self):
        result = self.run_script(history="OBSERVED|0")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: history() returned: OBSERVED|0", result.stderr)

    def test_script_fails_when_an_observation_is_not_refused(self):
        result = self.run_script(observe="TOPOLOGY_CHANGED|t|t|t|f|6")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: validate(NULL) returned: TOPOLOGY_CHANGED|t|t|t|f|6", result.stderr)

    def test_script_fails_when_an_observation_reports_replay_or_history(self):
        result = self.run_script(observe="UNSUPPORTED|t|t|t|f|4")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: validate(NULL) returned: UNSUPPORTED|t|t|t|f|4", result.stderr)

    def test_script_fails_when_validate_answers_a_token(self):
        result = self.run_script(validate="CLUSTER_MISMATCH")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: validate() of a token returned: CLUSTER_MISMATCH", result.stderr)

    def test_script_fails_when_the_postmaster_holds_a_hook(self):
        hooks = list(UNSET)
        hooks[2] = "(ExecutorStart_hook_type) 0x7f0012345678 <txa_executor_start>"
        result = self.run_script(gdb=hooks)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: the postmaster holds a hook, a callback or capture state", result.stderr)
        self.assertIn("<txa_executor_start>", result.stderr)

    def test_script_fails_when_the_library_reports_a_qualified_release(self):
        result = self.run_script(gdb=UNSET[:-1] + ["true"])
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: the postmaster holds a hook, a callback or capture state", result.stderr)

    def test_script_fails_when_gdb_cannot_read_the_postmaster(self):
        result = self.run_script(gdb=[], gdb_status=1)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: gdb could not read the postmaster", result.stderr)

    def test_script_fails_without_the_startup_warning(self):
        result = self.run_script(log_warning=False)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"FAIL: the server did not log: {WARNING}", result.stderr)

    def test_script_fails_when_a_late_load_does_not_warn_its_client(self):
        result = self.run_script(late_warning=False)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: a late load did not warn its client", result.stderr)

    def test_script_fails_when_the_log_scan_reports_a_finding(self):
        result = self.run_script(scan_status=1)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: the server log scan reported a finding", result.stderr)

    def test_script_without_a_gdb_prefix_records_that_it_did_not_read_the_postmaster(self):
        result = self.run_script(gdb_prefix=None)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("postmaster: not read (UNQUALIFIED_GDB_PREFIX unset)\n", self.result())
        self.assertFalse((self.state / "gdb.json").exists())


if __name__ == "__main__":
    unittest.main()
