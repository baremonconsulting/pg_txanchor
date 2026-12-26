#!/usr/bin/env python3
"""Run the seeded issuing-lineage reads on fresh loopback replication fixtures.

The run records every read and gives no verdict of its own on an outcome:
audit_issuing_lineage.py decides from the recorded WAL content, heap state
and declarations what each read shows.  The exit status says only whether
the groups ran to their end.
"""

import argparse
import hashlib
import json
import traceback
from pathlib import Path

from capture_oracle import require
from issuing_lineage_cases import run
from issuing_lineage_schedule import GROUPS, SEEDS, SENSITIVITY
from verify_application_profile import run_group
from verify_lineage import check_loopback_ports


def run_checked(result, directory, port, source_hash, scenario):
    """Run one group on a fresh fixture and record whether every server was stopped afterwards."""
    fixtures = []
    entry = dict(seed=int(directory.parent.name), group=directory.name, cleanup="not_started")
    result["groups"].append(entry)

    def observed_scenario(fixture):
        fixtures.append(fixture)
        scenario(fixture)

    try:
        run_group(directory, port, observed_scenario, source_hash=source_hash)
    finally:
        if fixtures:
            entry["cleanup"] = "failed" if fixtures[0].running else "complete"
            if entry["cleanup"] == "failed":
                raise RuntimeError("fixture still running after cleanup")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--source-manifest", type=Path, required=True)
    parser.add_argument("--seed", type=int, action="append", dest="seeds")
    parser.add_argument("--step", choices=sorted(GROUPS), default=SENSITIVITY)
    args = parser.parse_args(argv)
    seeds = args.seeds if args.seeds is not None else list(SEEDS)
    require(args.root.is_absolute() and seeds and len(set(seeds)) == len(seeds), "invalid run identity")
    args.root.mkdir()
    source_hash = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest()
    result = dict(result="COMPLETE", step=args.step, seeds=seeds, source_manifest_sha256=source_hash, groups=[])
    try:
        check_loopback_ports(args.port, 1)
        for seed in seeds:
            root = args.root / str(seed)
            root.mkdir()
            for group in GROUPS[args.step]:
                run_checked(result, root / group, args.port, source_hash,
                            lambda fixture, group=group: run(fixture, args.step, group, seed))
    except Exception as error:
        result["result"] = "BLOCKED" if str(error).startswith("BLOCKED:") else "FAIL"
        traceback.print_exc()
    (args.root / "result.json").write_text(json.dumps(result) + "\n")
    return {"COMPLETE": 0, "FAIL": 1, "BLOCKED": 2}[result["result"]]


if __name__ == "__main__":
    raise SystemExit(main())
