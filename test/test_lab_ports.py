import contextlib
import importlib.util
import os
import re
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
LAB = ROOT / "lab"
CHECKER = LAB / "loopback_ports.py"
DEFAULT_EPHEMERAL_RANGE = (32768, 60999)
HAVE_PSYCOPG2 = importlib.util.find_spec("psycopg2") is not None


def ephemeral_range():
    try:
        low, high = map(int, Path("/proc/sys/net/ipv4/ip_local_port_range").read_text().split())
    except (OSError, ValueError):
        raise unittest.SkipTest("the Linux ephemeral port range is not readable")
    return low, high


def usable(port):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def free_block(width, start=20000, stop=30000):
    """First port of `width` consecutive free loopback ports outside the ephemeral range."""
    low, high = ephemeral_range()
    for first in range(start, stop - width, width):
        block = range(first, first + width)
        if all(not low <= port <= high for port in block) and all(usable(port) for port in block):
            return first
    raise unittest.SkipTest("no free loopback port block outside the ephemeral range")


@contextlib.contextmanager
def outgoing_connection_from(port):
    """Hold `port` the way the failed CI run saw it: as the local port of a client connection."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server, \
            socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        client.bind(("127.0.0.1", port))
        client.connect(server.getsockname())
        accepted, _ = server.accept()
        with accepted:
            yield


def load_checker():
    spec = importlib.util.spec_from_file_location("loopback_ports", CHECKER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class LoopbackPortCheckTests(unittest.TestCase):
    def run_checker(self, *args):
        return subprocess.run([sys.executable, str(CHECKER), *map(str, args)],
                              capture_output=True, text=True, check=False)

    def test_port_held_by_a_client_connection_is_refused(self):
        port = free_block(1)
        with outgoing_connection_from(port):
            result = self.run_checker(port)
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"BLOCKED: loopback port {port} is unavailable", result.stderr)

    def test_port_with_a_listener_is_refused(self):
        port = free_block(1)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", port))
            listener.listen(1)
            result = self.run_checker(port)
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"BLOCKED: loopback port {port} is unavailable", result.stderr)

    def test_free_ports_outside_the_ephemeral_range_pass(self):
        first = free_block(2)
        result = self.run_checker(first, first + 1)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"{first}, {first + 1}", result.stdout)

    def test_port_inside_the_ephemeral_range_is_refused(self):
        checker = load_checker()
        with self.assertRaisesRegex(RuntimeError, r"BLOCKED: lab port 55512 lies in the Linux ephemeral port "
                                                  r"range 32768-60999"):
            checker.check_ports([15491, 55512], port_range=DEFAULT_EPHEMERAL_RANGE)

    def test_range_only_check_accepts_a_port_in_use(self):
        port = free_block(1)
        with outgoing_connection_from(port):
            result = self.run_checker("--range-only", port)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_unreadable_range_and_invalid_ports_are_refused(self):
        checker = load_checker()
        with self.assertRaisesRegex(RuntimeError, "cannot read the Linux ephemeral port range"):
            checker.ephemeral_range(Path("/nonexistent/ip_local_port_range"))
        for port in (0, 1023, 65536):
            with self.assertRaisesRegex(RuntimeError, f"BLOCKED: invalid lab port {port}"):
                checker.check_ports([port], free=False, port_range=DEFAULT_EPHEMERAL_RANGE)


class LabScriptPortTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def fake_postgres(self):
        """pg_config, pg_ctl and initdb stand-ins that record what start_lab.sh runs."""
        bin_dir = self.root / "bin"
        bin_dir.mkdir()
        calls = self.root / "calls.log"
        scripts = {
            "pg_config": f'#!/bin/sh\necho "pg_config $*" >> "{calls}"\n'
                         f'[ "$1" = --bindir ] && echo "{bin_dir}"\nexit 0\n',
            # No lab server runs: "pg_ctl status" reports a stopped server.
            "pg_ctl": f'#!/bin/sh\necho "pg_ctl $*" >> "{calls}"\n[ "$3" = status ] && exit 3\nexit 0\n',
            "initdb": f'#!/bin/sh\necho "initdb $*" >> "{calls}"\nexit 0\n',
        }
        for name, text in scripts.items():
            path = bin_dir / name
            path.write_text(text, encoding="utf-8")
            path.chmod(0o755)
        return bin_dir / "pg_config", calls

    def start_lab(self, primary, standby):
        pg_config, calls = self.fake_postgres()
        env = dict(os.environ, LAB_ROOT=str(self.root / "lab"), PG_CONFIG=str(pg_config),
                   PRIMARY_PORT=str(primary), STANDBY_PORT=str(standby), PYTHON=sys.executable)
        result = subprocess.run([str(LAB / "start_lab.sh")], env=env, capture_output=True, text=True,
                                check=False)
        commands = calls.read_text(encoding="utf-8") if calls.exists() else ""
        return result, commands

    def test_start_lab_refuses_an_occupied_port_before_it_creates_a_cluster(self):
        first = free_block(2)
        with outgoing_connection_from(first + 1):
            result, commands = self.start_lab(first, first + 1)
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"BLOCKED: loopback port {first + 1} is unavailable", result.stderr)
        self.assertNotIn("initdb", commands)
        self.assertNotIn(" start", commands)

    def test_start_lab_refuses_a_port_in_the_ephemeral_range(self):
        low, high = ephemeral_range()
        first = free_block(1)
        result, commands = self.start_lab(first, low)
        self.assertEqual(2, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"BLOCKED: lab port {low} lies in the Linux ephemeral port range {low}-{high}",
                      result.stderr)
        self.assertNotIn("initdb", commands)

    def run_control(self, script, primary):
        env = dict(os.environ, PRIMARY_PORT=str(primary), LAB_ROOT=str(self.root / "lab"),
                   TXA2_RUN_DIR=str(self.root / "run"), PG_CONFIG=str(self.root / "missing-pg_config"))
        (self.root / "lab").mkdir()
        (self.root / "run").mkdir()
        return subprocess.run([sys.executable, str(LAB / script)], env=env, capture_output=True, text=True,
                              check=False)

    @unittest.skipUnless(HAVE_PSYCOPG2, "the TXA-2 controls import psycopg2")
    def test_durability_controls_refuse_an_occupied_port_before_they_create_a_cluster(self):
        primary = free_block(40) - 20
        with outgoing_connection_from(primary + 21):
            result = self.run_control("capture_durability.py", primary)
        self.assertNotEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"BLOCKED: loopback port {primary + 21} is unavailable", result.stderr)
        self.assertEqual([], list((self.root / "lab").iterdir()))

    @unittest.skipUnless(HAVE_PSYCOPG2, "the TXA-2 controls import psycopg2")
    def test_boundary_controls_refuse_an_occupied_port_before_they_create_a_cluster(self):
        primary = free_block(40) - 30
        with outgoing_connection_from(primary + 32):
            result = self.run_control("capture_boundaries.py", primary)
        self.assertNotEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn(f"BLOCKED: loopback port {primary + 32} is unavailable", result.stderr)
        self.assertEqual([], list((self.root / "lab").iterdir()))


class LabPortAssignmentTests(unittest.TestCase):
    TXA2_OFFSETS = (0, 20, 21, 30, 31, 32)
    RUNNERS = ("start_lab.sh", "verify_exact_capture.sh", "verify_wal_boundaries.sh",
               "verify_durability_rejection.sh", "verify_replay.sh")

    def outside_default_range(self, port):
        return not DEFAULT_EPHEMERAL_RANGE[0] <= port <= DEFAULT_EPHEMERAL_RANGE[1]

    def test_txa2_lab_ports_lie_outside_the_default_ephemeral_range(self):
        primaries, standbys = set(), set()
        for name in self.RUNNERS:
            text = (LAB / name).read_text(encoding="utf-8")
            primaries.update(map(int, re.findall(r"PRIMARY_PORT=\$\{PRIMARY_PORT:-([0-9]+)\}", text)))
            standbys.update(map(int, re.findall(r"STANDBY_PORT=\$\{STANDBY_PORT:-([0-9]+)\}", text)))
        ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        primaries.update(map(int, re.findall(r'(?m)^ +PRIMARY_PORT: "([0-9]+)"$', ci)))
        standbys.update(map(int, re.findall(r'(?m)^ +STANDBY_PORT: "([0-9]+)"$', ci)))
        readme = (LAB / "README.md").read_text(encoding="utf-8")
        primaries.update(map(int, re.findall(r"PRIMARY_PORT=([0-9]+) ", readme)))
        standbys.update(map(int, re.findall(r"STANDBY_PORT=([0-9]+)", readme)))
        self.assertEqual({15491}, primaries)
        self.assertEqual({15492}, standbys)
        ports = [15491 + offset for offset in self.TXA2_OFFSETS] + [15492]
        self.assertTrue(all(self.outside_default_range(port) for port in ports), ports)

    def test_txa3_port_blocks_lie_outside_the_default_ephemeral_range(self):
        text = (LAB / "verify_lineage.sh").read_text(encoding="utf-8")
        first = int(re.search(r"PORT=\$\{TXA3_PORT:-([0-9]+)\}", text).group(1))
        runs = int(re.search(r"RUNS=\$\{TXA3_RUNS:-([0-9]+)\}", text).group(1))
        ports_per_seed = int(re.search(r"(?m)^PORTS_PER_SEED = ([0-9]+)$",
                                       (LAB / "lineage_lab.py").read_text(encoding="utf-8")).group(1))
        self.assertTrue(self.outside_default_range(first))
        self.assertTrue(self.outside_default_range(first + runs * ports_per_seed - 1))


if __name__ == "__main__":
    unittest.main()
