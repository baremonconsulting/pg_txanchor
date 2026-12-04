import errno
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import lineage_lab


class ReadyToAttach(Exception):
    pass


class StartupSelectionTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.proc = self.root / "proc"
        self.children = self.proc / "100/task/100/children"
        self.children.parent.mkdir(parents=True)
        self.children.write_text("")
        (self.root / "postmaster.pid").write_text("100\n")
        evidence = self.root / "evidence"
        evidence.mkdir()
        self.bin = Path(os.environ["TXA_TEST_PG_BIN"])
        self.fixture = SimpleNamespace(
            path=self.root,
            programs=SimpleNamespace(bin=self.bin),
            evidence=SimpleNamespace(path=evidence, save=Mock()),
        )
        self.node = SimpleNamespace(data=self.root, name="startup-selection")
        self.faults = {}
        original_read_text = Path.read_text

        def read_text(path, *args, **kwargs):
            if path in self.faults:
                number = self.faults[path]
                raise OSError(number, os.strerror(number))
            return original_read_text(path, *args, **kwargs)

        def redirect_proc(value):
            path = Path(value)
            if path.is_relative_to("/proc"):
                return self.proc / path.relative_to("/proc")
            return path

        self.enterContext(patch.object(Path, "read_text", read_text))
        self.enterContext(patch.object(lineage_lab, "Path", side_effect=redirect_proc))
        self.launch = self.enterContext(
            patch.object(lineage_lab.subprocess, "Popen", side_effect=ReadyToAttach)
        )

    def children_list(self, *children):
        self.children.write_text(" ".join(str(child) for child in children))

    def child(self, pid, *, cmdline=b"postgres: startup recovering\0", parent=100,
              program="postgres", status_error=None):
        path = self.proc / str(pid)
        path.mkdir()
        (path / "cmdline").write_bytes(cmdline)
        (path / "status").write_text(f"Name:\tpostgres\nPPid:\t{parent}\n")
        (path / "exe").symlink_to(self.bin / program)
        if status_error is not None:
            self.faults[path / "status"] = status_error

    def detect(self):
        with lineage_lab.replay_breakpoint(self.fixture, self.node, "regression", 0x300):
            self.fail("the test must stop before starting a debugger")

    def test_selects_unique_verified_startup_despite_disappearing_children(self):
        self.children_list(101, 102, 103, 104)
        self.child(101, cmdline=b"postgres: disappearing backend\0", status_error=errno.ESRCH)
        self.child(103, parent=99)
        self.child(104)
        with self.assertRaises(ReadyToAttach):
            self.detect()
        self.launch.assert_called_once()
        (argv,) = self.launch.call_args.args
        self.assertEqual(argv[argv.index("-p") + 1], "104")
        self.assertIn("XLogRecoveryCtl->replayEndRecPtr == 768",
                      (self.root / "gdb-regression/gate.gdb").read_text())
        self.assertEqual(self.fixture.evidence.save.call_args.args[1]["pid"], 104)

    def test_disappearing_startup_does_not_count_as_verified(self):
        self.children_list(101)
        self.child(101, status_error=errno.ESRCH)
        with self.assertRaisesRegex(RuntimeError, r"BLOCKED: could not identify the isolated startup"):
            self.detect()
        self.launch.assert_not_called()

    def test_two_matching_startups_remain_ambiguous(self):
        self.children_list(101, 102)
        self.child(101)
        self.child(102)
        with self.assertRaisesRegex(RuntimeError, r"BLOCKED: could not identify the isolated startup"):
            self.detect()
        self.launch.assert_not_called()

    def test_executable_identity_is_required(self):
        self.children_list(101)
        self.child(101, program="pg_config")
        with self.assertRaisesRegex(RuntimeError, r"unexpected startup executable"):
            self.detect()
        self.launch.assert_not_called()

    def test_unrelated_io_failure_remains_fatal(self):
        self.children_list(101, 102)
        self.child(101, status_error=errno.EACCES)
        self.child(102)
        with self.assertRaises(PermissionError):
            self.detect()
        self.launch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
