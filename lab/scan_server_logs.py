#!/usr/bin/env python3
"""Scan PostgreSQL server logs for failed assertions, PANIC messages and crashed processes.

Every regular *.log file below each ROOT is read line by line; symbolic links are not
followed. A line is a finding when it starts with "TRAP: " (a failed assertion), when its
severity field is PANIC, or when it is the LOG message in which the postmaster reports
that a server process "was terminated by signal" or "exited with exit code" other than 0.
For most processes that is a crash, for example SIGSEGV, after which PostgreSQL restarts
all server processes and a test can still pass. Exit code 1 of a background worker is no
finding: it asks the postmaster to restart the worker, and the logical replication
launcher exits with it at every shutdown. A failed assertion aborts its process, so a
termination by signal 6 (SIGABRT) that follows a TRAP of the same process in the same
file belongs to that TRAP and is not a finding of its own. Once the server reinitializes,
shuts down or starts again, a TRAP explains no later termination, because a new process
can reuse the PID. A finding that matches the "pattern" regular expression of an entry in
the known-issues file, while the PostgreSQL ref is listed in that entry's "pg_refs", is
reported as known. Every other finding fails the scan.

Exit status: 0 when no unknown finding exists, 1 when at least one exists, and 2 for a
missing root, an unreadable directory or log file, an invalid known-issues file, or when
no log file was found.
"""

import argparse
import json
import os
import re
import sys
from pathlib import Path


TRAP = re.compile(r"^TRAP: ")
TRAP_PID = re.compile(r", PID: ([0-9]+)$")
# PostgreSQL writes "<log_line_prefix><severity>:  <message>". The first such field on a
# line is its severity; DETAIL, STATEMENT and the other detail fields start lines of their own.
# Every debug level is labelled "DEBUG".
SEVERITY = re.compile(r"(?:^|\s)(DEBUG[1-5]?|LOG|INFO|NOTICE|WARNING|ERROR|FATAL|PANIC"
                      r"|DETAIL|HINT|QUERY|CONTEXT|LOCATION|STATEMENT):  ")
# With log_error_verbosity = verbose the SQLSTATE comes before the message.
SQLSTATE = re.compile(r"[0-9A-Z]{5}: ")
# The process is named as in "client backend" or 'background worker "type"', where the
# type may contain any character. Any other colon before "(PID" means a message such as
# "statement: ..." that only quotes this text.
TERMINATED = re.compile(r'(?P<process>background worker ".*"|[^:"]+) \(PID (?P<pid>[0-9]+)\) '
                        r"was terminated by signal (?P<signal>[0-9]+)\b")
# Apart from exit code 1 of a background worker, the postmaster logs a non-zero exit code
# at LOG level only when it treats the exit as a crash (a client backend exits with code 2
# after SIGQUIT), when the logger exits, or when a child process that it does not track
# exits with code 1.
EXITED = re.compile(r'(?P<process>background worker ".*"|[^:"]+) \(PID (?P<pid>[0-9]+)\) '
                    r"exited with exit code (?P<code>[0-9]+)\b")
# After these messages no process of the earlier server is left, so a later process with
# the same PID is a different process.
RESTARTED = re.compile(r"all server processes terminated; reinitializing$|database system is shut down$"
                       r"|starting PostgreSQL ")
SIGABRT = 6


def log_files(root):
    def fail(error):
        raise error

    for directory, subdirectories, files in os.walk(root, onerror=fail):
        subdirectories.sort()
        for name in sorted(files):
            path = Path(directory, name)
            if name.endswith(".log") and not path.is_symlink() and path.is_file():
                yield path


def error_exit(exited):
    if exited is None:
        return False
    code = int(exited["code"])
    return code > 1 or code == 1 and not exited["process"].startswith("background worker ")


def findings(path):
    """Return (line number, line, attributed SIGABRT lines) for each finding in a log."""
    found = []
    traps = {}  # PID -> SIGABRT list of the last TRAP of that process that has none yet
    with open(path, encoding="utf-8", errors="replace") as log:
        for number, line in enumerate(log, 1):
            line = line.rstrip("\r\n")
            if TRAP.match(line):
                attributed = []
                found.append((number, line, attributed))
                pid = TRAP_PID.search(line)
                if pid:
                    traps[pid.group(1)] = attributed
                continue
            severity = SEVERITY.search(line)
            if severity is None:
                continue
            if severity.group(1) == "PANIC":
                found.append((number, line, []))
            elif severity.group(1) == "LOG":
                start = severity.end()
                code = SQLSTATE.match(line, start)
                if code:
                    start = code.end()
                if RESTARTED.match(line, start):
                    traps.clear()
                    continue
                crash = TERMINATED.match(line, start)
                if crash is None:
                    if error_exit(EXITED.match(line, start)):
                        found.append((number, line, []))
                    continue
                trap = traps.pop(crash["pid"], None) if int(crash["signal"]) == SIGABRT else None
                if trap is None:
                    found.append((number, line, []))
                else:
                    trap.append((number, line))
    return found


def load_known_issues(path, pg_ref):
    if path is None:
        return []
    issues = json.loads(path.read_text(encoding="utf-8"))["issues"]
    if not isinstance(issues, list):
        raise ValueError("issues is not a list")
    for issue in issues:
        if not isinstance(issue, dict):
            raise ValueError(f"known issue is not an object: {issue!r}")
        for key in ("id", "pattern", "summary", "upstream_fix"):
            if not isinstance(issue.get(key), str) or not issue[key]:
                raise ValueError(f"known issue without {key}: {issue!r}")
        refs = issue.get("pg_refs")
        if not isinstance(refs, list) or not refs or not all(isinstance(ref, str) and ref for ref in refs):
            raise ValueError(f"known issue without pg_refs: {issue!r}")
        try:
            issue["regex"] = re.compile(issue["pattern"])
        except re.error as error:
            raise ValueError(f"invalid pattern in {issue['id']}: {error}") from error
    return [issue for issue in issues if pg_ref in issue["pg_refs"]]


def escape_data(value):
    return value.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def escape_property(value):
    return escape_data(value).replace(":", "%3A").replace(",", "%2C")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--known-issues", type=Path, help="JSON file with known upstream issues")
    parser.add_argument("--pg-ref", default="", help="PostgreSQL tag or branch the servers were built from")
    parser.add_argument("--label", default="server logs", help="name of the scanned step in the report")
    parser.add_argument("roots", nargs="+", type=Path)
    args = parser.parse_args(argv)

    for root in args.roots:
        if not root.is_dir():
            print(f"scan_server_logs: {root} is not a directory", file=sys.stderr)
            return 2
    try:
        known_issues = load_known_issues(args.known_issues, args.pg_ref)
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"scan_server_logs: cannot read known issues: {error}", file=sys.stderr)
        return 2

    scanned = 0
    known = []
    unknown = []
    try:
        for root in args.roots:
            for path in log_files(root):
                scanned += 1
                for number, line, attributed in findings(path):
                    issue = next((issue for issue in known_issues if issue["regex"].search(line)), None)
                    (known if issue else unknown).append((path, number, line, issue, attributed))
    except OSError as error:
        print(f"scan_server_logs: cannot read {error.filename or ''}: {error.strerror or error}", file=sys.stderr)
        return 2
    if scanned == 0:
        roots = ", ".join(str(root) for root in args.roots)
        print(f"scan_server_logs: no server log files (*.log) under {roots}", file=sys.stderr)
        return 2

    github = os.environ.get("GITHUB_ACTIONS") == "true"
    for path, number, line, issue, attributed in known:
        print(f"{path}:{number}: KNOWN {issue['id']}: {line} (fixed upstream: {issue['upstream_fix']})")
        if github:
            title = escape_property(f"Known PostgreSQL issue {issue['id']}")
            message = escape_data(f"{line} {issue['summary']} Fixed upstream: {issue['upstream_fix']}")
            print(f"::warning file={escape_property(str(path))},line={number},title={title}::{message}")
        for abort_number, abort_line in attributed:
            print(f"{path}:{abort_number}: SIGABRT after the TRAP at line {number}: {abort_line}")
    for path, number, line, _, attributed in unknown:
        print(f"{path}:{number}: UNKNOWN: {line}")
        if github:
            title = escape_property("PostgreSQL server log failure")
            print(f"::error file={escape_property(str(path))},line={number},title={title}::{escape_data(line)}")
        for abort_number, abort_line in attributed:
            print(f"{path}:{abort_number}: SIGABRT after the TRAP at line {number}: {abort_line}")

    ref = args.pg_ref or "unspecified"
    aborts = sum(len(finding[4]) for finding in known + unknown)
    summary = (
        f"{args.label}: scanned {scanned} log file(s) from PostgreSQL {ref}; "
        f"{len(known)} known, {len(unknown)} unknown TRAP, PANIC, signal termination or exit code line(s); "
        f"{aborts} SIGABRT termination(s) attributed to their TRAP"
    )
    print(summary)
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as report:
            report.write(f"### Server log scan: {args.label}\n\n{summary}\n\n")
            for path, number, line, issue, attributed in known:
                report.write(f"- known `{issue['id']}` at `{path}:{number}`, fixed upstream: {issue['upstream_fix']}\n")
                for abort_number, _ in attributed:
                    report.write(f"  - SIGABRT at `{path}:{abort_number}` attributed to this TRAP\n")
            for path, number, line, _, attributed in unknown:
                report.write(f"- **unknown** at `{path}:{number}`: `{line}`\n")
                for abort_number, _ in attributed:
                    report.write(f"  - SIGABRT at `{path}:{abort_number}` attributed to this TRAP\n")
            report.write("\n")
    return 1 if unknown else 0


if __name__ == "__main__":
    sys.exit(main())
