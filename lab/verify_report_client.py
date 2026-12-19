"""Run the TXA-44 report-delivery checks of the reference client on a disposable writer."""

import argparse
import hashlib
import json
import os
import subprocess
from pathlib import Path

from capture_oracle import Evidence, require
from direct_fixture import ProtocolFixture
from direct_report_cases import report
from verify_lineage import check_loopback_ports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--cycles", type=int, default=1000)
    args = parser.parse_args()
    require(args.root.is_absolute(), "run root must be a fresh absolute path")
    require(args.cycles >= 4, "every session needs at least one capture")
    check_loopback_ports(args.port, 1)
    args.root.mkdir()
    evidence = Evidence(args.root)
    fixture = ProtocolFixture(args.root, evidence, args.port)
    try:
        version = subprocess.check_output([fixture.programs.bin / "postgres", "--version"],
                                          text=True).strip()
        require(version == "postgres (PostgreSQL) 19.0", f"unexpected PostgreSQL build: {version}")
        pg_config = Path(os.environ["PG_CONFIG"]).resolve(strict=True)
        pkglibdir = Path(subprocess.check_output([pg_config, "--pkglibdir"], text=True).strip())
        evidence.save("build", dict(
            version=version,
            postgres_sha256=hashlib.sha256((fixture.programs.bin / "postgres").read_bytes()).hexdigest(),
            extension_sha256=hashlib.sha256((pkglibdir / "pg_txanchor.so").read_bytes()).hexdigest(),
            configure=subprocess.check_output([pg_config, "--configure"], text=True).strip()))
        report(fixture, args.cycles)
    finally:
        fixture.close()
    result = dict(result="PASS", cycles=args.cycles)
    (args.root / "result.json").write_text(json.dumps(result, sort_keys=True) + "\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
