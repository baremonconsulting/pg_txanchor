"""Run TXA-28 scenario O3, protected-read timeouts with an induced cause and their records,
on a disposable writer with one asynchronous standby, and audit the evidence."""

import argparse
import hashlib
import json
import platform
import subprocess
from pathlib import Path

import psycopg2
import psycopg2.extensions

from audit_timeout_record import PLAN, audit
from callers import CALLERS
from capture_oracle import Evidence, require
from direct_timeout_cases import TimeoutFixture, o3
from verify_lineage import check_loopback_ports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--cases", nargs="+", choices=list(PLAN),
                        help="run only these cases (default: all; a partial run cannot pass the audit)")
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
        secrets = o3(fixture, repeat=args.repeat, cases=args.cases, caller=args.caller)
    finally:
        fixture.close()
    # The lab's passwords are scanned for here and are not written to the evidence.
    summary = audit(args.root, secrets)
    result = dict(summary, source_manifest_sha256=source_hash)
    (args.root / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True, default=str) + "\n")
    print(json.dumps(dict(result=summary["result"], runs=summary["runs"], records=summary["records"],
                          classes=summary["classes"], outcomes=summary["outcomes"],
                          checks={name: check["status"] for name, check in summary["checks"].items()}),
                     sort_keys=True))
    raise SystemExit(0 if summary["result"] == "PASS" else 1)


if __name__ == "__main__":
    main()
