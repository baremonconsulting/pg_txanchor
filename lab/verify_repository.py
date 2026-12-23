#!/usr/bin/env python3
"""Verify the complete committed publication tree with the repository checks."""

import os
import sys

if __name__ == "__main__" and not sys.flags.isolated:
    os.execv(sys.executable, [sys.executable, "-I", "-B", os.path.abspath(__file__), *sys.argv[1:]])

import argparse
import contextlib
import platform
import stat
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

if __name__ == "__main__":
    # Isolate imports from the user's PYTHONPATH and user site, including
    # when invoked as an ordinary Python script.
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(Path(__file__).resolve().parent))

from verify_direct_profile import (digest, local_environment, output, pinned_tree,
                                   source_entries, source_manifest, verify_snapshot, write_json)


class VerificationBlocked(RuntimeError):
    """The required verification environment or test evidence is incomplete."""


def clean_tree(source, revision):
    # A clean Git status normally permits ignored Python caches and build
    # outputs. Publication tests need the committed inputs alone.
    status = subprocess.check_output(["git", "-C", source, "-c", "core.filemode=true",
                                      "status", "--porcelain", "--untracked-files=all", "--ignored=matching"])
    if status:
        raise VerificationBlocked("use a clean isolated checkout without extra files")
    tree = pinned_tree(source, revision)
    for path, mode, _ in source_entries(source, revision):
        actual = (source / path).lstat().st_mode
        if not stat.S_ISREG(actual) or bool(actual & stat.S_IXUSR) != (mode == b"100755"):
            raise RuntimeError("working tree file mode differs from the committed source")
    return tree


def comparison_base(source, revision, requested):
    if requested and requested != "0" * 40:
        return output("git", "-C", source, "rev-parse", "--verify", requested + "^{commit}")
    parents = output("git", "-C", source, "show", "-s", "--format=%P", revision).split()
    return parents[0] if parents else None


def run_check(report, name, action):
    report["checks"][name] = "RUNNING"
    try:
        action()
    except VerificationBlocked:
        report["checks"][name] = "BLOCKED"
        raise
    except Exception:
        report["checks"][name] = "FAIL"
        raise
    report["checks"][name] = "PASS"


def repository_tests(source, report, environment):
    # Use the same discovery as the ordinary development command and count
    # skipped tests explicitly. A publication check requires the full suite.
    with (contextlib.chdir(source),
          patch.dict(os.environ, environment, clear=True),
          patch.object(sys, "path", [str(source), *sys.path])):
        suite = unittest.TestLoader().discover("test", pattern="test_*.py")
        result = unittest.TextTestRunner(verbosity=2).run(suite)
    report["tests"] = dict(total=result.testsRun, failures=len(result.failures),
                           errors=len(result.errors), skipped=len(result.skipped),
                           unexpected_successes=len(result.unexpectedSuccesses))
    if not result.wasSuccessful():
        raise RuntimeError("repository tests failed")
    if result.skipped or not result.testsRun:
        raise VerificationBlocked("repository test coverage is incomplete")


def qualification(args, root, report):
    source = args.source
    environment = local_environment()
    manifest = root / "source.sha256"

    def identify():
        report["source_tree"] = clean_tree(source, args.revision)
        report["runner_sha256"] = digest(Path(__file__))
        report["base_revision"] = comparison_base(source, args.revision, args.base)
        manifest.write_text(source_manifest(source, args.revision), encoding="utf-8")
        verify_snapshot(source, manifest)
        report["source_manifest_sha256"] = digest(manifest)
        report["source_files"] = len(manifest.read_text(encoding="utf-8").splitlines())
        report["tools"] = {"python": platform.python_version()}
        try:
            import psycopg2
        except ImportError as error:
            raise VerificationBlocked("psycopg2 is required for publication tests") from error
        report["tools"]["psycopg2"] = psycopg2.__version__.split()[0]
        try:
            version = output("shellcheck", "--version", env=environment)
        except (OSError, subprocess.CalledProcessError) as error:
            raise VerificationBlocked("shellcheck is required for publication tests") from error
        report["tools"]["shellcheck"] = next(line.split(":", 1)[1].strip()
                                             for line in version.splitlines() if line.startswith("version:"))

    run_check(report, "source-identity", identify)

    def diff_check():
        base = report["base_revision"]
        args_ = ("diff", "--check", base, args.revision) if base is not None else (
            "show", "--format=", "--check", args.revision)
        subprocess.run(["git", "-C", source, *args_], env=environment, check=True)

    run_check(report, "diff-check", diff_check)
    run_check(report, "repository-tests", lambda: repository_tests(source, report, environment))
    scripts = sorted(path.relative_to(source) for path in (source / "lab").glob("*.sh"))
    run_check(report, "shellcheck", lambda: subprocess.run(["shellcheck", *scripts], cwd=source,
                                                           env=environment, check=True))

    def public_evidence():
        # The existing checker reads the index. The clean-tree checks bind it
        # to the published source bytes, including all tracked Markdown.
        files = subprocess.check_output(["git", "-C", source, "ls-files", "-z"])
        documents = [os.fsdecode(p) for p in files.split(b"\0")
                     if p.endswith(b".md") and not p.startswith(b"evidence/")]
        subprocess.run([sys.executable, "-B", "test/check_public_evidence.py", "evidence", *documents],
                       cwd=source, env=environment, check=True)

    run_check(report, "public-evidence", public_evidence)

    def verify_inputs():
        if clean_tree(source, args.revision) != report["source_tree"]:
            raise RuntimeError("source tree changed during verification")
        verify_snapshot(source, manifest)
        if digest(manifest) != report["source_manifest_sha256"]:
            raise RuntimeError("source manifest changed during verification")
        if digest(Path(__file__)) != report["runner_sha256"]:
            raise RuntimeError("repository verification runner changed")

    run_check(report, "verify-inputs", verify_inputs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True, help="exact checked-out commit")
    parser.add_argument("--base", help="comparison base, defaults to the first parent")
    parser.add_argument("--root", type=Path, required=True, help="new evidence directory outside the checkout")
    args = parser.parse_args()
    args.source = Path(__file__).resolve().parents[1]
    root = args.root.resolve()
    if root.is_relative_to(args.source):
        parser.error("evidence directory must be outside the checkout")
    root.mkdir(mode=0o700)
    report = dict(result="FAIL", source_revision=args.revision, checks={})
    try:
        qualification(args, root, report)
        report["result"] = "PASS"
    except VerificationBlocked as error:
        report.update(result="BLOCKED", error_type=type(error).__name__)
        print(str(error), file=sys.stderr)
    except Exception as error:
        report["error_type"] = type(error).__name__
        if isinstance(error, subprocess.CalledProcessError):
            report["exit_code"] = error.returncode
    finally:
        write_json(root / "report.json", report)
        files = sorted(path for path in root.iterdir() if path.is_file())
        (root / "SHA256SUMS").write_text("".join(f"{digest(path)}  {path.name}\n" for path in files),
                                       encoding="utf-8")
    print(f"Repository verification {report['result']}", flush=True)
    return {"PASS": 0, "FAIL": 1, "BLOCKED": 2}[report["result"]]


if __name__ == "__main__":
    sys.exit(main())
