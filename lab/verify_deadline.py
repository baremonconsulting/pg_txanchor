"""Run TXA-57 cases O1-D and O3-D, the end-to-end deadline of the reference client, on a
disposable writer with a synchronous standby and an asynchronous standby, and audit the
evidence with audit_deadline.py."""

import argparse
import hashlib
import json
import platform
import subprocess
from pathlib import Path

import psycopg2
import psycopg2.extensions

from audit_deadline import PLAN, audit
from callers import CALLERS
from capture_oracle import Evidence, require
from direct_deadline_cases import deadline_cases
from direct_timeout_cases import TimeoutFixture
from verify_lineage import check_loopback_ports


def leaked(root, secrets):
    """Evidence files that contain one of the run's passwords."""
    return sorted(str(path.relative_to(root)) for path in root.rglob("*")
                  if path.is_file() and path.suffix in (".json", ".jsonl", ".log")
                  and any(secret.encode() in path.read_bytes() for secret in secrets))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--cases", nargs="+", choices=list(PLAN),
                        help="run only these cases (default: all, in plan order)")
    parser.add_argument("--caller", choices=sorted(CALLERS), default="receipt",
                        help="the caller of the client that the requests go through")
    parser.add_argument("--source-manifest", type=Path)
    args = parser.parse_args()
    require(args.root.is_absolute(), "run root must be a fresh absolute path")
    require(args.repeat >= 1, "at least one repetition")
    source_hash = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest() if args.source_manifest else None
    check_loopback_ports(args.port, 1)
    args.root.mkdir()
    evidence = Evidence(args.root)
    fixture = TimeoutFixture(args.root, evidence, args.port)
    try:
        version = subprocess.check_output([fixture.programs.bin / "postgres", "--version"], text=True).strip()
        require(version == "postgres (PostgreSQL) 19.0", f"unexpected PostgreSQL build: {version}")
        pg_config = fixture.programs.bin / "pg_config"
        pkglibdir = Path(subprocess.check_output([pg_config, "--pkglibdir"], text=True).strip())
        evidence.save("build", dict(
            version=version,
            postgres_sha256=hashlib.sha256((fixture.programs.bin / "postgres").read_bytes()).hexdigest(),
            extension_sha256=hashlib.sha256((pkglibdir / "pg_txanchor.so").read_bytes()).hexdigest(),
            configure=subprocess.check_output([pg_config, "--configure"], text=True).strip(),
            source_manifest_sha256=source_hash, python=platform.python_version(),
            psycopg2=psycopg2.__version__, libpq=psycopg2.extensions.libpq_version(),
            repeat=args.repeat, cases=args.cases, caller=args.caller))
        secrets = deadline_cases(fixture, repeat=args.repeat, cases=args.cases, caller=args.caller)
    finally:
        fixture.close()
    summary, problems = audit(args.root)
    found = leaked(args.root, secrets)
    if found:
        problems = problems + [f"evidence: a password appears in {found}"]
        summary = dict(summary, result="FAIL", problems=len(problems))
    result = dict(summary, problem_list=problems, source_manifest_sha256=source_hash)
    (args.root / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(dict(result=summary["result"], problems=len(problems), runs=summary["runs"],
                          satisfied=summary["satisfied"], false_satisfied=summary["false_satisfied"],
                          cases={case: {key: entry[key] for key in ("capture", "read", "control")}
                                 for case, entry in summary["cases"].items()}), sort_keys=True))
    raise SystemExit(0 if summary["result"] == "PASS" else 1)


if __name__ == "__main__":
    main()
