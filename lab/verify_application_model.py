#!/usr/bin/env python3
"""Check the finite application-profile model and abstract comparison witnesses."""

import argparse
import json
import shutil
import subprocess
from pathlib import Path

from verify_model import TLC_SHA256, run_case, sha256

SAFETY = ("Bounds", "TrustedOrigin", "SnapshotSafety", "ReleaseEligibility", "PublicationSafety", "DivergenceSafety")
POSITIVE = (
    ("insert", "NoInsert"), ("update", "NoUpdate"), ("delete", "NoDelete"),
    ("later-update", "NoLaterUpdate"), ("later-delete", "NoLaterDelete"),
    ("wait", "NoWait"), ("inherited", "NoInherited"), ("diverged", "NoDiverged"),
    ("abstract-straddling", "NoStraddling"),
    ("in-flight-refusal", "NoInFlightRefusal"), ("read-committed", "NoRC"),
    ("repeatable-read", "NoRR"),
    # A token of each of two promotions from one record: the designated branch and its sibling.
    ("new-branch", "NoNewBranch"), ("sibling-refusal", "NoSiblingRefusal"),
)
CASES = (("application-proof", "proof", SAFETY, None),) + tuple(
    (name, "proof", (predicate,), predicate) for name, predicate in POSITIVE
) + (
    ("early-snapshot-comparison", "earlySnapshot", ("NoEarlyCounterexample",), "NoEarlyCounterexample"),
    ("completed-replay-comparison", "completedOnly", ("NoCompletedCounterexample",), "NoCompletedCounterexample"),
    ("numeric-comparison", "numeric", ("NoNumericCounterexample",), "NoNumericCounterexample"),
    # Without the comparison of the issuing lineage the sibling's token breaks the safety invariant.
    ("unbound-lineage-comparison", "unbound", ("NoSiblingCounterexample",), "NoSiblingCounterexample"),
    ("unbound-snapshot-safety", "unbound", ("SnapshotSafety",), "SnapshotSafety"),
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--tlc", type=Path, required=True)
    parser.add_argument("--java", default="java")
    args = parser.parse_args()
    model = Path(__file__).resolve().parents[1] / "model" / "TXAnchorApplication.tla"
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
