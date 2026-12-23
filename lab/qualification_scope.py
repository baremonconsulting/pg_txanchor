#!/usr/bin/env python3
"""Select the direct-profile qualification scope from an exact Git tree."""

import argparse
import json
import os
from pathlib import Path, PurePosixPath
import subprocess

from verify_direct_profile import output, pinned_tree


DOCUMENTS = {"README.md", "CHANGELOG.md", "TESTING.md", "CONTRIBUTING.md", "SECURITY.md",
             "LICENSE", "lab/README.md", "lab/TXA-3.md", "model/README.md"}
EVIDENCE_SUFFIXES = {".md", ".json", ".jsonl", ".log", ".txt", ".tsv", ".out",
                     ".status", ".sha256", ".gz", ".zip"}


def documentation_only(path):
    """Recognize documentation and retained evidence in the repository."""
    relative = PurePosixPath(path)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        return False
    return (path in DOCUMENTS or
            (relative.parts[0] == "evidence" and
             (relative.suffix in EVIDENCE_SUFFIXES or relative.name == "SHA256SUMS")) or
            (relative.parts[0] == "docs" and relative.suffix == ".md"))


def selection(source, revision, base, event):
    tree = pinned_tree(source, revision)
    result = dict(revision=revision, tree=tree, full_required=True)
    if event in ("schedule", "workflow_dispatch"):
        return dict(result, reason="scheduled-or-manual")
    if not base or base == "0" * 40:
        return dict(result, reason="comparison-base-unavailable")
    try:
        resolved = output("git", "-C", source, "rev-parse", "--verify", base + "^{commit}")
        raw = subprocess.check_output(["git", "-C", source, "diff", "--raw", "--no-renames",
                                       "-z", resolved, revision])
    except (OSError, subprocess.CalledProcessError):
        # An unavailable comparison never becomes a documentation-only run.
        return dict(result, reason="comparison-base-unavailable")
    entries = iter(raw.split(b"\0")[:-1])
    changed = list(zip(entries, entries, strict=True))
    # Executable files, symbolic links and submodule changes always need the
    # full suite, even when their names look like documentation.
    full = any(not documentation_only(os.fsdecode(path)) or
               not set(header[1:].split()[:2]) <= {b"000000", b"100644"}
               for header, path in changed)
    return dict(result, base=resolved, changed_files=len(changed), full_required=full,
                reason="technical-change" if full else "documentation-only")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--revision", required=True)
    parser.add_argument("--base")
    parser.add_argument("--event", required=True, choices=("pull_request", "push", "schedule", "workflow_dispatch"))
    parser.add_argument("--github-output", type=Path, help="optional Actions job output file")
    args = parser.parse_args()
    result = selection(args.source.resolve(strict=True), args.revision, args.base, args.event)
    print(json.dumps(result, sort_keys=True), flush=True)
    if args.github_output is not None:
        with args.github_output.open("a", encoding="utf-8") as stream:
            stream.write("full_required=" + ("true" if result["full_required"] else "false") + "\n")


if __name__ == "__main__":
    main()
