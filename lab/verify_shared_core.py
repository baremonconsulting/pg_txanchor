#!/usr/bin/env python3
"""Run both callers of the protected cycle through the cases of shared_core_plan.py.

  sessions   a session whose connection is replaced or whose backend is exchanged below it, an
             endpoint without proof of its node, the ways in which the library is loaded, requests
             that share a session, and changed users and privileges
  topology   a cascading standby whose upstream is promoted before or during a read

Every result is compared with the plan.  audit_shared_core.py then judges the evidence: the server
logs, the rows and the WAL records.
"""

import argparse
import hashlib
import json
import traceback
from pathlib import Path

from capture_oracle import require
from shared_core_cases import PARTS, SharedCoreFixture
from verify_application_profile import run_group
from verify_lineage import PORTS_PER_SEED, check_loopback_ports


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--source-manifest", type=Path, required=True)
    parser.add_argument("--part", choices=PARTS, action="append", dest="parts", help="both by default")
    args = parser.parse_args(argv)
    parts = args.parts or list(PARTS)
    require(args.root.is_absolute() and len(set(parts)) == len(parts), "invalid run identity")
    args.root.mkdir()
    source_hash = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest()
    result = dict(result="COMPLETE", parts=parts, source_manifest_sha256=source_hash)
    try:
        check_loopback_ports(args.port, len(parts))
        for number, part in enumerate(parts):
            run_group(args.root / part, args.port + number * PORTS_PER_SEED, PARTS[part], source_hash=source_hash,
                      make=SharedCoreFixture)
    except Exception as error:
        result["result"] = "BLOCKED" if str(error).startswith("BLOCKED:") else "FAIL"
        traceback.print_exc()
    (args.root / "result.json").write_text(json.dumps(result) + "\n")
    return {"COMPLETE": 0, "FAIL": 1, "BLOCKED": 2}[result["result"]]


if __name__ == "__main__":
    raise SystemExit(main())
