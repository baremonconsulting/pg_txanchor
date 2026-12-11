#!/usr/bin/env python3
"""Scan PostgreSQL server logs for failed assertions (TRAP) and PANIC messages.

Every regular *.log file below each ROOT is read line by line; symbolic links are not
followed. A line that starts with "TRAP: " or whose severity is PANIC is a finding. A
finding that matches the "pattern" regular expression of an entry in the known-issues
file, while the PostgreSQL ref is listed in that entry's "pg_refs", is reported as known.
Every other finding fails the scan.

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
PANIC = re.compile(r"(?:^|\s)PANIC:  ")


def log_files(root):
    def fail(error):
        raise error

    for directory, subdirectories, files in os.walk(root, onerror=fail):
        subdirectories.sort()
        for name in sorted(files):
            path = Path(directory, name)
            if name.endswith(".log") and not path.is_symlink() and path.is_file():
                yield path


def findings(path):
    with open(path, encoding="utf-8", errors="replace") as log:
        for number, line in enumerate(log, 1):
            line = line.rstrip("\r\n")
            if TRAP.match(line) or PANIC.search(line):
                yield number, line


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
                for number, line in findings(path):
                    issue = next((issue for issue in known_issues if issue["regex"].search(line)), None)
                    (known if issue else unknown).append((path, number, line, issue))
    except OSError as error:
        print(f"scan_server_logs: cannot read {error.filename or ''}: {error.strerror or error}", file=sys.stderr)
        return 2
    if scanned == 0:
        roots = ", ".join(str(root) for root in args.roots)
        print(f"scan_server_logs: no server log files (*.log) under {roots}", file=sys.stderr)
        return 2

    github = os.environ.get("GITHUB_ACTIONS") == "true"
    for path, number, line, issue in known:
        print(f"{path}:{number}: KNOWN {issue['id']}: {line} (fixed upstream: {issue['upstream_fix']})")
        if github:
            title = escape_property(f"Known PostgreSQL issue {issue['id']}")
            message = escape_data(f"{line} {issue['summary']} Fixed upstream: {issue['upstream_fix']}")
            print(f"::warning file={escape_property(str(path))},line={number},title={title}::{message}")
    for path, number, line, _ in unknown:
        print(f"{path}:{number}: UNKNOWN: {line}")
        if github:
            title = escape_property("PostgreSQL server log failure")
            print(f"::error file={escape_property(str(path))},line={number},title={title}::{escape_data(line)}")

    ref = args.pg_ref or "unspecified"
    summary = (
        f"{args.label}: scanned {scanned} log file(s) from PostgreSQL {ref}; "
        f"{len(known)} known, {len(unknown)} unknown TRAP or PANIC line(s)"
    )
    print(summary)
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as report:
            report.write(f"### Server log scan: {args.label}\n\n{summary}\n\n")
            for path, number, line, issue in known:
                report.write(f"- known `{issue['id']}` at `{path}:{number}`, fixed upstream: {issue['upstream_fix']}\n")
            for path, number, line, _ in unknown:
                report.write(f"- **unknown** at `{path}:{number}`: `{line}`\n")
            report.write("\n")
    return 1 if unknown else 0


if __name__ == "__main__":
    sys.exit(main())
