"""Run TXA-04 against stock PostgreSQL or the disposable replay-barrier build."""

import argparse
import hashlib
import json
import os
import subprocess
from pathlib import Path

from capture_oracle import Evidence, require
from direct_fixture import ProtocolFixture
from direct_stock_cases import stock
from direct_topology_cases import promotions, replay_barriers
from verify_lineage import PORTS_PER_SEED, check_loopback_ports


def run_group(root, port, scenario, *, barrier=False, source_hash=None):
    root.mkdir()
    evidence = Evidence(root)
    fixture = ProtocolFixture(root, evidence, port, barrier=barrier)
    try:
        version = subprocess.check_output([fixture.programs.bin / "postgres", "--version"], text=True).strip()
        require(version == "postgres (PostgreSQL) 19.0", f"unexpected PostgreSQL build: {version}")
        executable = fixture.programs.bin / "postgres"
        pg_config = Path(os.environ["PG_CONFIG"]).resolve(strict=True)
        pkglibdir = Path(subprocess.check_output([pg_config, "--pkglibdir"], text=True).strip())
        evidence.save("build", dict(version=version, mode="replay-barrier" if barrier else "stock",
                                    postgres_sha256=hashlib.sha256(executable.read_bytes()).hexdigest(),
                                    extension_sha256=hashlib.sha256((pkglibdir / "pg_txanchor.so").read_bytes()).hexdigest(),
                                    source_manifest_sha256=source_hash,
                                    configure=subprocess.check_output([pg_config, "--configure"], text=True).strip()))
        scenario(fixture)
    finally:
        fixture.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--mode", choices=("stock", "replay-barrier"), required=True)
    parser.add_argument("--pgbouncer", type=Path)
    parser.add_argument("--cycles", type=int, default=1000)
    parser.add_argument("--source-manifest", type=Path)
    args = parser.parse_args()
    source_hash = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest() if args.source_manifest else None
    require(args.root.is_absolute(), "run root must be a fresh absolute path")
    if args.mode == "stock":
        require(args.cycles >= 1000, "G1-C5 requires at least 1,000 eligible cycles")
        require(args.pgbouncer and args.pgbouncer.is_file(), "stock run needs a PgBouncer executable")
        check_loopback_ports(args.port, 2)
        args.root.mkdir()
        run_group(args.root / "stock", args.port, lambda f: stock(f, args.pgbouncer, args.cycles),
                  source_hash=source_hash)
        run_group(args.root / "promotions", args.port + PORTS_PER_SEED, promotions, source_hash=source_hash)
    else:
        check_loopback_ports(args.port, 1)
        args.root.mkdir()
        run_group(args.root / "replay-barrier", args.port, replay_barriers, barrier=True, source_hash=source_hash)
    result = dict(mode=args.mode, result="PASS", source_manifest_sha256=source_hash)
    (args.root / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()

