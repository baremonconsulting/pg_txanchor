"""Verify retained copies and reconstruct earlier slices of extended archive segments."""
import hashlib
import json
from pathlib import Path
import re
import sys

root = Path(sys.argv[1])
segment = 1 << 20
hex_wal = re.compile(r"[0-9A-F]{24}")
total = 0
adjusted = 0
system_runs = 0
for seed in sorted(root.glob("s*")):
    with (seed / "wal-copies.jsonl").open() as stream:
        copies = [json.loads(row) for row in stream]
    for copy in copies:
        high, low = copy["through"].split("/")
        cutoff = (int(high, 16) << 32) + int(low, 16)
        tli = copy["timeline"]
        for name, sha in copy["files"]:
            path = Path(copy["archive"]) / name
            raw = path.read_bytes()
            if hashlib.sha256(raw).hexdigest() != sha and hex_wal.fullmatch(name):
                recorded_pos = (int(name[8:16], 16) << 32) + int(name[16:24], 16) * segment
                assert int(name[:8], 16) == tli and 0 < cutoff - recorded_pos < segment, path
                keep = cutoff - recorded_pos
                raw = raw[:keep] + bytes(segment - keep)
                adjusted += 1
            assert hashlib.sha256(raw).hexdigest() == sha, path
            total += 1
    for gate in ("T14", "T35"):
        debug = (seed / f"gdb-{gate}.log").read_text()
        assert "Reached approved replay breakpoint" in debug
        assert "Error in testing condition" not in debug
    system_runs += 1
assert system_runs == 20
print(json.dumps(dict(system_runs=system_runs, wal_and_history_hashes=total,
                      reconstituted_prefixes=adjusted, debugger_breakpoints=system_runs*2,
                      result="PASS"), sort_keys=True))
