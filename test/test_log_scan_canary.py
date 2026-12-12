import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from test_lab_ports import DEFAULT_EPHEMERAL_RANGE, free_block


ROOT = Path(__file__).resolve().parents[1]
CANARY = ROOT / "lab" / "verify_log_scan.sh"
STEP = "Check that the server log scan reports deliberate crashes"


class LogScanCanaryWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")

    def test_ci_crashes_a_throwaway_server_after_the_build_and_before_the_lab(self):
        steps = re.split(r"(?m)^      - ", self.ci)[1:]
        step = next((step for step in steps if step.startswith(f"name: {STEP}\n")), "")
        self.assertIn("./lab/verify_log_scan.sh", step)
        # The step fails the job of each PostgreSQL ref like any other step.
        self.assertNotIn("if:", step)
        self.assertNotIn("continue-on-error", step)
        canary = self.ci.index("./lab/verify_log_scan.sh")
        self.assertLess(self.ci.index("make install-world-bin"), canary)
        self.assertLess(canary, self.ci.index("./lab/start_lab.sh"))
        # The deliberate crashes stay out of the roots that the other scans read.
        self.assertIn('CANARY_ROOT="$RUNNER_TEMP/log-scan-canary"', step)
        roots = re.findall(r'echo "(?:LAB_ROOT|TXA3_ROOT)=\$RUNNER_TEMP/([^"]+)"', self.ci)
        self.assertEqual(["pg-txanchor-lab", "txa3-lineage"], roots)

    def test_canary_port_lies_outside_the_ephemeral_range_and_the_lab_ports(self):
        port = int(re.search(r"CANARY_PORT=\$\{CANARY_PORT:-([0-9]+)\}", CANARY.read_text(encoding="utf-8")).group(1))
        self.assertFalse(DEFAULT_EPHEMERAL_RANGE[0] <= port <= DEFAULT_EPHEMERAL_RANGE[1])
        self.assertNotIn(port, {15491 + offset for offset in (0, 1, 20, 21, 30, 31, 32)})
        lineage = (ROOT / "lab" / "verify_lineage.sh").read_text(encoding="utf-8")
        first = int(re.search(r"PORT=\$\{TXA3_PORT:-([0-9]+)\}", lineage).group(1))
        runs = int(re.search(r"RUNS=\$\{TXA3_RUNS:-([0-9]+)\}", lineage).group(1))
        per_seed = int(re.search(r"(?m)^PORTS_PER_SEED = ([0-9]+)$",
                                 (ROOT / "lab" / "lineage_lab.py").read_text(encoding="utf-8")).group(1))
        self.assertFalse(first <= port < first + runs * per_seed)


class LogScanCanaryScriptTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        bin_dir = self.root / "bin"
        bin_dir.mkdir()
        self.calls = self.root / "calls.log"
        for name in ("pg_config", "initdb", "pg_ctl", "psql"):
            path = bin_dir / name
            answer = f'[ "$1" = --bindir ] && echo "{bin_dir}"\n' if name == "pg_config" else ""
            path.write_text(f'#!/bin/sh\necho "{name} $*" >> "{self.calls}"\n{answer}exit 0\n', encoding="utf-8")
            path.chmod(0o755)
        self.pg_config = bin_dir / "pg_config"

    def run_canary(self, canary_root, port):
        env = dict(os.environ, PG_CONFIG=str(self.pg_config), CANARY_ROOT=str(canary_root),
                   CANARY_PORT=str(port), PYTHON=sys.executable)
        result = subprocess.run([str(CANARY)], env=env, capture_output=True, text=True,
                                stdin=subprocess.DEVNULL, check=False)
        commands = self.calls.read_text(encoding="utf-8") if self.calls.exists() else ""
        return result, commands

    def test_canary_refuses_a_root_that_holds_older_files(self):
        canary_root = self.root / "canary"
        (canary_root / "log").mkdir(parents=True)
        (canary_root / "log" / "server.log").write_text("an older run\n", encoding="utf-8")
        result, commands = self.run_canary(canary_root, free_block(1))
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"REFUSE: {canary_root} is not empty", result.stderr)
        self.assertNotIn("initdb", commands)

    def test_canary_refuses_a_port_in_use(self):
        port = free_block(1)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", port))
            listener.listen(1)
            result, commands = self.run_canary(self.root / "canary", port)
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"BLOCKED: loopback port {port} is unavailable", result.stderr)
        self.assertNotIn("initdb", commands)


# Unknown findings as lab/scan_server_logs.py prints them; {segv} and {quit} stand for the
# PIDs of the two victims.
SEGV_FINDING = ("server.log:5: UNKNOWN: 2026-12-12 13:14:08.494 UTC [2723011] LOG:  "
                "client backend (PID {segv}) was terminated by signal 11: Segmentation fault")
QUIT_FINDING = ("server.log:18: UNKNOWN: 2026-12-12 13:14:08.654 UTC [2723011] LOG:  "
                "client backend (PID {quit}) exited with exit code 2")
OTHER_FINDING = ("server.log:30: UNKNOWN: 2026-12-12 13:14:09.001 UTC [2723011] LOG:  "
                 "checkpointer process (PID 2723012) exited with exit code 2")


class LogScanCanaryVerdictTests(unittest.TestCase):
    """Run verify_log_scan.sh with stand-ins for PostgreSQL and for the scan.

    The stand-in psql runs each victim as a sleeping process that the script crashes, and
    reports a new checkpointer once a victim is gone, as the postmaster does after a
    crash. The stand-in scan prints the given findings with the PIDs of the victims.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.state = self.root / "state"
        self.state.mkdir()
        self.addCleanup(self.stop_victims)

    def stop_victims(self):
        for path in self.state.glob("*-victim.pid"):
            try:
                os.kill(int(path.read_text(encoding="utf-8")), signal.SIGKILL)
            except (ValueError, ProcessLookupError):
                pass

    def write(self, path, text):
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def run_canary(self, findings, status, restarts=True):
        bin_dir = self.root / "bin"
        bin_dir.mkdir()
        sleep = shutil.which("sleep")
        state = self.state
        self.write(bin_dir / "pg_config", f'#!/bin/sh\n[ "$1" = --bindir ] && echo "{bin_dir}"\nexit 0\n')
        self.write(bin_dir / "initdb", '#!/bin/sh\n[ "$1" = -D ] && mkdir -p "$2"\nexit 0\n')
        self.write(bin_dir / "pg_ctl", "#!/bin/sh\nexit 0\n")
        # A victim that is gone stands for a crash that the postmaster has handled.
        checkpointer = (f'dead=0\nfor f in "{state}"/*-victim.pid; do\n'
                        '  [ -e "$f" ] || continue\n'
                        '  kill -0 "$(cat "$f")" 2>/dev/null || dead=$((dead + 1))\n'
                        'done\necho $((1000 + dead))' if restarts else "echo 1000")
        self.write(bin_dir / "psql", f"""#!/bin/sh
sql=
while [ $# -gt 0 ]; do
  [ "$1" = -c ] && {{ sql=$2; shift; }}
  shift
done
# An asynchronous command of a non-interactive shell starts with SIGQUIT ignored. The victim
# restores it like a server backend and only then shows its PID.
victim='import os, signal, sys, time
signal.signal(signal.SIGQUIT, signal.SIG_DFL)
with open(sys.argv[1] + ".new", "w") as pid:
    pid.write(str(os.getpid()))
os.rename(sys.argv[1] + ".new", sys.argv[1])
time.sleep(60)'
case "$sql" in
  "SELECT pg_sleep(60)")
    exec {sys.executable} -I -c "$victim" "{state}/$PGAPPNAME.pid" ;;
  *"backend_type = 'checkpointer'"*)
    {checkpointer} ;;
  *"application_name = "*)
    name=$(printf '%s' "$sql" | sed "s/.*application_name = '\\(.*\\)'/\\1/")
    [ -f "{state}/$name.pid" ] && cat "{state}/$name.pid" ;;
esac
exit 0
""")
        # The polls of the script need not wait a tenth of a second here.
        self.write(bin_dir / "sleep", f"#!/bin/sh\nexec {sleep} 0.003\n")
        (self.state / "plan.json").write_text(json.dumps(dict(findings=findings, status=status)),
                                              encoding="utf-8")
        python = bin_dir / "python"
        self.write(python, f"""#!{sys.executable} -I
import json, os, sys
from pathlib import Path
state = Path({str(state)!r})
script = Path(sys.argv[1]).name
if script == "loopback_ports.py":
    sys.exit(0)
if script != "scan_server_logs.py":
    sys.exit(99)
github = [name for name in ("GITHUB_ACTIONS", "GITHUB_STEP_SUMMARY") if name in os.environ]
(state / "scan.json").write_text(json.dumps(dict(argv=sys.argv[2:], github=github)))
victim = {{name: (state / f"{{name}}-victim.pid").read_text().strip() for name in ("segv", "quit")}}
plan = json.loads((state / "plan.json").read_text())
for finding in plan["findings"]:
    print(finding.format(**victim))
print("deliberate crashes: scanned 1 log file(s)")
sys.exit(plan["status"])
""")
        self.canary_root = self.root / "canary"
        env = dict(os.environ, PATH=f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
                   PG_CONFIG=str(bin_dir / "pg_config"), CANARY_ROOT=str(self.canary_root),
                   CANARY_PORT=str(free_block(1)), PG_TAG="REL_19_0", PYTHON=str(python),
                   GITHUB_ACTIONS="true", GITHUB_STEP_SUMMARY=str(self.root / "summary.md"))
        return subprocess.run([str(CANARY)], env=env, capture_output=True, text=True,
                              stdin=subprocess.DEVNULL, check=False, timeout=120)

    def victim(self, name):
        return (self.state / f"{name}-victim.pid").read_text(encoding="utf-8").strip()

    def test_canary_passes_when_the_scan_reports_exactly_both_crashes(self):
        result = self.run_canary([SEGV_FINDING, QUIT_FINDING], 1)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("The server log scan reported both deliberate crashes: "
                      f"client backend (PID {self.victim('segv')}) was terminated by signal 11; "
                      f"client backend (PID {self.victim('quit')}) exited with exit code 2",
                      result.stdout)
        scan = json.loads((self.state / "scan.json").read_text(encoding="utf-8"))
        self.assertEqual(["--known-issues", str(ROOT / "lab" / "known_server_log_issues.json"),
                          "--pg-ref", "REL_19_0", "--label", "deliberate crashes",
                          str(self.canary_root / "log")], scan["argv"])
        # The expected findings must not become GitHub annotations of the run.
        self.assertEqual([], scan["github"])

    def test_canary_fails_when_the_scan_misses_a_crash(self):
        result = self.run_canary([SEGV_FINDING], 1)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: the scan reported 1 unknown line(s), not 2", result.stderr)

    def test_canary_fails_when_the_scan_reports_another_unknown_line(self):
        result = self.run_canary([SEGV_FINDING, QUIT_FINDING, OTHER_FINDING], 1)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: the scan reported 3 unknown line(s), not 2", result.stderr)

    def test_canary_fails_when_a_reported_crash_is_not_a_victim(self):
        result = self.run_canary([SEGV_FINDING, QUIT_FINDING.replace("{quit}", "{segv}")], 1)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"FAIL: the scan did not report: client backend (PID {self.victim('quit')}) "
                      "exited with exit code 2", result.stderr)

    def test_canary_fails_when_the_scan_passes(self):
        result = self.run_canary([SEGV_FINDING, QUIT_FINDING], 0)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: the scan exited with status 0, not 1", result.stderr)

    def test_canary_fails_when_the_server_does_not_restart_after_a_crash(self):
        result = self.run_canary([SEGV_FINDING, QUIT_FINDING], 1, restarts=False)
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("FAIL: the server did not restart after the segv-victim crash", result.stderr)
        self.assertFalse((self.state / "scan.json").exists())


if __name__ == "__main__":
    unittest.main()
