#!/usr/bin/env python3
"""Check bounded TXA v2 safety, positive reachability and baseline counterexamples."""

import argparse
import hashlib
import json
import re
import shutil
import subprocess
from pathlib import Path


TLC_SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
SAFETY = ("Bounds", "OneUse", "SnapshotSafety", "ReleaseEligibility", "DivergenceSafety")
CASES = (
    ("candidate", "candidate", SAFETY, None),
    ("inherited-read", "candidate", ("NoInheritedRead",), "NoInheritedRead"),
    ("wait-read", "candidate", ("NoWaitRead",), "NoWaitRead"),
    ("fresh-reconnect", "candidate", ("NoReconnectRead",), "NoReconnectRead"),
    ("real-divergence", "candidate", ("NoRealDivergence",), "NoRealDivergence"),
    ("async-refusal", "candidate", ("NoAsyncRefusal",), "NoAsyncRefusal"),
    ("lifecycle", "candidate", ("NoLifecycleExercise",), "NoLifecycleExercise"),
    ("in-flight-refusal", "candidate", ("NoUnsafeSnapshotRelease",), "NoUnsafeSnapshotRelease"),
    ("numeric", "numeric", ("NoNumericLoss",), "NoNumericLoss"),
    ("strict-collision", "strict", ("NoStrictCollision",), "NoStrictCollision"),
    ("strict-inherited", "strict", ("NoStrictRejection",), "NoStrictRejection"),
    ("local", "local", ("NoLocalStale",), "NoLocalStale"),
    ("completed-only", "completed", ("NoCompletedOnlyCounterexample",), "NoCompletedOnlyCounterexample"),
)


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def run_case(root, java, tlc, model, name, mode, invariants, witness):
    directory = root / name
    directory.mkdir()
    config = directory / "TXAnchor.cfg"
    config.write_text(f'SPECIFICATION Spec\nCONSTANT Mode = "{mode}"\n'
                      f'INVARIANTS {" ".join(invariants)}\n', encoding="utf-8")
    command = [java, "-Xmx1g", "-XX:+UseParallelGC", f"-Djava.io.tmpdir={directory}",
               "-cp", str(tlc), "tlc2.TLC", "-workers", "2", "-fp", "19", "-seed", "43001",
               "-deadlock", "-metadir", str(directory / "states"), "-config", str(config.relative_to(root)), model.name]
    log = directory / "tlc.log"
    with log.open("w", encoding="utf-8") as stream:
        result = subprocess.run(command, cwd=root, stdout=stream, stderr=subprocess.STDOUT, timeout=120)
    output = log.read_text(encoding="utf-8")
    counts = re.search(r"(\d+) states generated, (\d+) distinct states found, (\d+) states left on queue.", output)
    if counts is None:
        raise RuntimeError(f"{name}: no TLC state report in {log}")
    generated, distinct, queued = map(int, counts.groups())
    if witness is None:
        valid = (result.returncode == 0 and not queued and
                 "Model checking completed. No error has been found." in output and "Error:" not in output)
    else:
        errors = [line for line in output.splitlines() if line.startswith("Error:")]
        valid = (result.returncode == 12 and errors == [
                 f"Error: Invariant {witness} is violated.", "Error: The behavior up to this point is:"] and
                 "State 1: <Initial predicate>" in output)
    if not valid:
        raise RuntimeError(f"{name}: unexpected TLC return code {result.returncode} or outcome in {log}")
    item = dict(case=name, mode=mode, invariants=list(invariants), witness=witness,
                state_count=distinct, generated=generated, queued=queued,
                sha256=sha256(log), exit_code=result.returncode, argv=command)
    print(f"{name} PASS ({distinct} distinct states{', witness reached' if witness else ''})", flush=True)
    return item


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--tlc", type=Path, required=True)
    parser.add_argument("--java", default="java")
    args = parser.parse_args()
    model = Path(__file__).resolve().parents[1] / "model" / "TXAnchor.tla"
    tlc = args.tlc.resolve(strict=True)
    if sha256(tlc) != TLC_SHA256:
        raise RuntimeError("expected the pinned TLA+ tools v1.7.4 JAR")
    root = args.root.resolve()
    root.mkdir()
    java = subprocess.run([args.java, "-version"], check=True, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, encoding="utf-8", timeout=15).stdout
    model_hash = sha256(model)
    checked = root / model.name
    shutil.copyfile(model, checked)
    cases = [run_case(root, args.java, tlc, checked, *case) for case in CASES]
    if sha256(checked) != model_hash or sha256(model) != model_hash:
        raise RuntimeError("model changed during TLC execution")
    result = dict(result="PASS", java=java, tlc_sha256=TLC_SHA256, model_sha256=model_hash, cases=cases)
    (root / "audit.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
