"""Run TXA-27 scenario O2, protected reads under open-loop arrivals while replay is
paused or slowed, on a disposable writer with one asynchronous standby.  With --deadline,
run TXA-57's O2-D arms instead: the limits in the reference client and one deadline per
request that covers capture, queue and read."""

import argparse
import hashlib
import json
import platform
import subprocess
from pathlib import Path

import psycopg2
import psycopg2.extensions

from application_fixture import ApplicationFixture
from callers import CALLERS
from capture_oracle import Evidence, require
from direct_overload_cases import o2, plan, plan_deadline
from verify_lineage import check_loopback_ports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--deadline", action="store_true",
                        help="run TXA-57's O2-D arms (client limits, end-to-end deadline)")
    parser.add_argument("--arms", nargs="+", choices=[arm["name"] for arm in plan() + plan_deadline()],
                        help="run only these arms of the chosen plan (default: all, in plan order)")
    parser.add_argument("--caller", choices=sorted(CALLERS), default="receipt",
                        help="the caller of the client that the requests go through")
    parser.add_argument("--source-manifest", type=Path)
    args = parser.parse_args()
    require(args.root.is_absolute(), "run root must be a fresh absolute path")
    require(args.repeat >= 1, "at least one repetition")
    names = {arm["name"] for arm in (plan_deadline() if args.deadline else plan())}
    require(not args.arms or set(args.arms) <= names, "an arm of the other plan; see --deadline")
    source_hash = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest() if args.source_manifest else None
    check_loopback_ports(args.port, 1)
    args.root.mkdir()
    evidence = Evidence(args.root)
    fixture = ApplicationFixture(args.root, evidence, args.port)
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
            repeat=args.repeat, arms=args.arms, deadline=args.deadline, caller=args.caller))
        summary, problems = o2(fixture, repeat=args.repeat, arms=args.arms, deadline=args.deadline, caller=args.caller)
    finally:
        fixture.close()
    result = dict(summary, problem_list=problems, source_manifest_sha256=source_hash)
    (args.root / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(dict(result=summary["result"], problems=len(problems),
                          arms={tag: dict(outcomes=arm["outcomes"], findings=arm["findings"],
                                          problems=arm["problems"])
                                for tag, arm in summary["arms"].items()}), sort_keys=True))
    raise SystemExit(0 if summary["result"] == "PASS" else 1)


if __name__ == "__main__":
    main()
