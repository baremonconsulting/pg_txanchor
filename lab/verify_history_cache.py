"""TXA-52 H-1 to H-3: tokens and refusals of arm across a promotion and while the
history file of timeline 2 changes under a connection that stays open.

A writer and a hot standby that streams from it.  A connection opened on the
standby gets WRITER_REQUIRED, survives the promotion and then captures on
timeline 2.  The history file of timeline 2 is then replaced by a valid history
with another switch point, corrupted, removed, made unreadable, replaced by a
symbolic link, a named pipe, an empty file and a file over the size limit,
changed in place with its modification time put back, and restored.  Every
capture compares the digest in its token with the digest that this script
computes from the file as it is at that moment; every refusal must be
UNSUPPORTED:HISTORY_UNKNOWN.  Before each change the script waits longer than
the resolution of file times and checks that the change moved the inode change
time, so that a change is never hidden in the clock tick of the last read.

The connections ask for the DEBUG2 lines of the history digest: every arm after
a change must read the file again, and an arm with no change since the last
read must use the remembered digest.  With --expect base, no arm may give such
a line: the code before the change reads the file on every arm.  With --expect
results, the lines are recorded but not checked, so that only tokens and
refusals decide, as for a mutated build.
"""

import argparse
import hashlib
import json
import os
import re
import stat
import subprocess
import time
from pathlib import Path

from capture_oracle import Evidence, query, require, settle_catalogs, value
from lineage import HISTORY_LIMIT, ancestry_digest, parse_exact_token, parse_history
from lineage_lab import Fixture
from verify_lineage import check_loopback_ports

# Longer than the resolution of file times on the local file systems the lab uses.
TICK = 0.05
UNKNOWN = "UNSUPPORTED:HISTORY_UNKNOWN"
LINE = re.compile(r"^DEBUG:  pg_txanchor history: timeline 2 "
                  r"(digest from remembered file|file read and remembered)$")
EVENT = {"digest from remembered file": "used", "file read and remembered": "stored"}


def debug_lines(conn):
    """Ask conn for the DEBUG2 lines and keep its notices."""
    conn.notices = []
    query(conn, "SET client_min_messages = debug2")


class Check:
    def __init__(self, evidence, history, expect):
        self.evidence = evidence
        self.history = history
        self.expect = expect
        self.key = 0

    def capture(self, conn, request, expected, path):
        """BEGIN, arm, one INSERT, COMMIT and take on conn.  expected is a digest
        that the token must carry on timeline 2, or the refusal arm must give;
        path is the event of the history digest that arm must give, if any."""
        self.key += 1
        del conn.notices[:]
        query(conn, "BEGIN")
        armed = value(conn, "SELECT txanchor.arm(%s)", request)
        if armed == "ARMED":
            query(conn, "INSERT INTO txa_h VALUES (%s, %s)", self.key, request)
        query(conn, "COMMIT")
        taken = value(conn, "SELECT txanchor.take_commit_token(%s)", request)
        events = [EVENT[match.group(1)] for match in
                  map(LINE.match, (notice.rstrip("\n") for notice in conn.notices)) if match]
        step = dict(request=request, arm=armed, take=taken, expected=expected, events=events)
        wanted = [path] if self.expect == "candidate" and path else []
        require(self.expect == "results" or events == wanted,
                f"{request}: history events {events}, not {wanted}")
        if expected in (UNKNOWN, "UNSUPPORTED:WRITER_REQUIRED"):
            require(armed == expected, f"{request}: arm returned {armed}, not {expected}")
        else:
            require(armed == "ARMED", f"{request}: arm returned {armed}")
            anchor = parse_exact_token(taken)
            step.update(timeline=anchor.timeline, digest=anchor.ancestry)
            require(anchor.timeline == 2, f"{request}: token on timeline {anchor.timeline}")
            require(anchor.ancestry == expected,
                    f"{request}: token digest {anchor.ancestry}, the file gives {expected}")
        self.evidence.save("steps", step)
        return step

    def change(self, label, action):
        """Wait, change the file, wait, and check that the change moved the inode
        change time, removed the file or created it."""
        before = status(self.history)
        time.sleep(TICK)
        action()
        time.sleep(TICK)
        after = status(self.history)
        require(before is None or after is None or after.st_ctime_ns != before.st_ctime_ns,
                f"{label}: the inode change time did not move")
        self.evidence.save("changes", dict(change=label, before=identity(before),
                                           after=identity(after)))
        return before, after


def status(path):
    try:
        return os.lstat(path)
    except FileNotFoundError:
        return None


def identity(status):
    if status is None:
        return None
    return dict(mode=stat.filemode(status.st_mode), dev=status.st_dev, ino=status.st_ino,
                size=status.st_size, mtime_ns=status.st_mtime_ns, ctime_ns=status.st_ctime_ns)


def digest(raw):
    return ancestry_digest(parse_history(2, raw).forks)


def replace(path, raw):
    temporary = path.with_name(path.name + ".txa52")
    temporary.write_bytes(raw)
    os.replace(temporary, path)


def other_switch_point(raw):
    """The same history with its first switch point 1 MiB earlier."""
    lines = raw.split(b"\n")
    parent, switch, *rest = lines[0].split(b"\t")
    high, low = (int(part, 16) for part in switch.split(b"/"))
    require(low > 0x100000, "the first switch point is too early to move")
    moved = f"{high:X}/{low - 0x100000:X}".encode()
    return b"\n".join([b"\t".join([parent, moved, *rest]), *lines[1:]])


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--expect", choices=("candidate", "base", "results"), default="candidate")
    args = parser.parse_args()
    require(args.root.is_absolute(), "run root must be a fresh absolute path")
    check_loopback_ports(args.port, 1)
    args.root.mkdir()
    evidence = Evidence(args.root)
    fixture = Fixture(args.root, evidence, args.port)
    try:
        pg_config = Path(os.environ["PG_CONFIG"]).resolve(strict=True)
        pkglibdir = Path(subprocess.check_output([pg_config, "--pkglibdir"], text=True).strip())
        evidence.save("build", dict(
            expect=args.expect,
            version=subprocess.check_output([fixture.programs.bin / "postgres", "--version"],
                                            text=True).strip(),
            postgres_sha256=hashlib.sha256((fixture.programs.bin / "postgres").read_bytes()).hexdigest(),
            extension_sha256=hashlib.sha256((pkglibdir / "pg_txanchor.so").read_bytes()).hexdigest(),
            configure=subprocess.check_output([pg_config, "--configure"], text=True).strip()))
        writer = fixture.init_writer("writer")
        with writer.connection() as conn:
            query(conn, "CREATE TABLE txa_h(id integer PRIMARY KEY, v text)")
            settle_catalogs(conn)
        standby = fixture.standby(fixture.backup(writer, "base"), "standby", upstream=writer)
        fixture.ready(standby)
        history = standby.data / "pg_wal" / "00000002.history"
        check = Check(evidence, history, args.expect)

        with standby.connection() as a:
            # H-1.  Every connection loads the library outside a block first; arm
            # refuses a load inside its own transaction.
            debug_lines(a)
            value(a, "SELECT txanchor.probe_version()")
            check.capture(a, "h1-standby", "UNSUPPORTED:WRITER_REQUIRED", None)
            with standby.connection() as conn:
                require(value(conn, "SELECT pg_catalog.pg_promote(true, 60)"),
                        "the promotion did not finish")
            fixture.ready(standby, recovery=False)
            with standby.connection() as conn:
                settle_catalogs(conn)
                query(conn, "VACUUM txa_h")
            original = history.read_bytes()
            first = digest(original)
            check.capture(a, "h1-open-1", first, "stored")
            check.capture(a, "h1-open-2", first, "used")
            with standby.connection() as b:
                debug_lines(b)
                value(b, "SELECT txanchor.probe_version()")
                check.capture(b, "h1-new", first, "stored")

            # H-2: each change of the file, then a capture in the open connection.
            moved = other_switch_point(original)
            check.change("valid history with another switch point",
                         lambda: replace(history, moved))
            check.capture(a, "h2-other-switch-point", digest(moved), "stored")

            def corrupt():
                with history.open("r+b") as stream:
                    stream.write(b"X")

            check.change("corrupted in place", corrupt)
            check.capture(a, "h2-corrupted", UNKNOWN, None)
            check.change("removed", history.unlink)
            check.capture(a, "h2-removed", UNKNOWN, None)
            check.change("restored", lambda: replace(history, original))
            check.capture(a, "h2-restored", first, "stored")
            check.change("mode 000", lambda: history.chmod(0))
            check.capture(a, "h2-mode-000", UNKNOWN, None)
            check.change("mode 600", lambda: history.chmod(0o600))
            check.capture(a, "h2-mode-600", first, "stored")

            target = args.root / "history-copy"
            target.write_bytes(original)

            def symlink():
                link = history.with_name(history.name + ".link")
                link.symlink_to(target)
                os.replace(link, history)

            check.change("symbolic link", symlink)
            check.capture(a, "h2-symbolic-link", UNKNOWN, None)

            def fifo():
                pipe = history.with_name(history.name + ".fifo")
                os.mkfifo(pipe, 0o600)
                os.replace(pipe, history)

            check.change("named pipe", fifo)
            check.capture(a, "h2-named-pipe", UNKNOWN, None)
            check.change("empty", lambda: replace(history, b""))
            check.capture(a, "h2-empty", UNKNOWN, None)
            padding = HISTORY_LIMIT + 1 - len(original)
            oversized = original + b"#" * (padding - 1) + b"\n"
            require(len(oversized) == HISTORY_LIMIT + 1, "the oversized file has the wrong size")
            check.change("65537 bytes", lambda: replace(history, oversized))
            check.capture(a, "h2-oversized", UNKNOWN, None)
            check.change("restored again", lambda: replace(history, original))
            check.capture(a, "h2-restored-again", first, "stored")
            check.capture(a, "h2-unchanged", first, "used")

            # H-3: the same size, the same inode, the modification time put back.
            digits = original.split(b"\t")[1]
            position = original.index(digits) + len(digits) - 1
            same_size = (original[:position] + (b"1" if original[position:position + 1] != b"1" else b"2")
                         + original[position + 1:])

            def in_place():
                status = os.stat(history)
                with history.open("r+b") as stream:
                    stream.seek(position)
                    stream.write(same_size[position:position + 1])
                os.utime(history, ns=(status.st_atime_ns, status.st_mtime_ns))

            before, after = check.change("same size, mtime put back", in_place)
            require(after.st_ino == before.st_ino and after.st_size == before.st_size and
                    after.st_mtime_ns == before.st_mtime_ns,
                    "the in-place change moved more than the inode change time")
            require(history.read_bytes() == same_size, "the in-place change wrote other bytes")
            check.capture(a, "h3-same-size", digest(same_size), "stored")
            check.change("restored last", lambda: replace(history, original))
            check.capture(a, "h3-restored", first, "stored")
            check.capture(a, "h3-unchanged", first, "used")
            with standby.connection() as b:
                debug_lines(b)
                value(b, "SELECT txanchor.probe_version()")
                check.capture(b, "h3-new", first, "stored")
    finally:
        fixture.close()
    result = dict(result="PASS", expect=args.expect, captures=check.key)
    (args.root / "result.json").write_text(json.dumps(result, sort_keys=True) + "\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
