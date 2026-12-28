#!/usr/bin/env python3
"""Run the seeded issuing-lineage reads on fresh loopback replication fixtures.

The run records every read and gives no verdict of its own on an outcome:
audit_issuing_lineage.py decides from the recorded WAL content, heap state
and declarations what each read shows.  The exit status says only whether
the groups ran to their end.

The run is the qualification of the binding of a dependency to its issuing
lineage, for the application profile and then for the receipt client.  The
earlier sensitivity step ran on the client without the binding; its schedule
is kept for the audit of that recorded run and is not run here.
"""

import argparse
import hashlib
import json
import traceback
from pathlib import Path

from application_fixture import ApplicationFixture, ReceiptFixture
from capture_oracle import require
from issuing_lineage_cases import run
from issuing_lineage_schedule import APPLICATION, CALLERS, GROUPS, QUALIFICATION, RECEIPT, SEEDS
from verify_application_profile import run_group
from verify_lineage import check_loopback_ports


FIXTURES = {APPLICATION: ApplicationFixture, RECEIPT: ReceiptFixture}


def run_checked(result, directory, port, source_hash, scenario, caller):
    """Run one group on a fresh fixture and record whether every server was stopped afterwards."""
    fixtures = []
    entry = dict(caller=caller, seed=int(directory.parent.name), group=directory.name, cleanup="not_started")
    result["groups"].append(entry)

    def observed_scenario(fixture):
        fixtures.append(fixture)
        scenario(fixture)

    try:
        run_group(directory, port, observed_scenario, source_hash=source_hash, make=FIXTURES[caller])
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
    parser.add_argument("--caller", choices=CALLERS, action="append", dest="callers",
                        help="run one caller of the protected cycle; both by default")
    args = parser.parse_args(argv)
    seeds = args.seeds if args.seeds is not None else list(SEEDS)
    callers = args.callers if args.callers is not None else list(CALLERS)
    require(args.root.is_absolute() and seeds and len(set(seeds)) == len(seeds) and
            len(set(callers)) == len(callers), "invalid run identity")
    args.root.mkdir()
    source_hash = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest()
    result = dict(result="COMPLETE", step=QUALIFICATION, callers=callers, seeds=seeds,
                  source_manifest_sha256=source_hash, groups=[])
    try:
        check_loopback_ports(args.port, 1)
        for caller in callers:
            for seed in seeds:
                root = args.root / caller / str(seed)
                root.mkdir(parents=True)
                for group in GROUPS[QUALIFICATION]:
                    run_checked(result, root / group, args.port, source_hash,
                                lambda fixture, group=group: run(fixture, QUALIFICATION, group, seed, caller),
                                caller)
    except Exception as error:
        result["result"] = "BLOCKED" if str(error).startswith("BLOCKED:") else "FAIL"
        traceback.print_exc()
    (args.root / "result.json").write_text(json.dumps(result) + "\n")
    return {"COMPLETE": 0, "FAIL": 1, "BLOCKED": 2}[result["result"]]


if __name__ == "__main__":
    raise SystemExit(main())
