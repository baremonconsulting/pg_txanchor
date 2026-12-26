"""Seeded read schedules shared by the issuing-lineage driver and its audit.

Two branches promoted from one base at the same record have the same
timeline, switch point and ancestry digest, and so has a writer restored
from a snapshot of its own timeline.  The exact token cannot tell such
histories apart.  A schedule lists the reads that present a dependency of
one of them where the other is designated or replayed, and the controls
that run the same read sequence on a commit the read node does hold.

Every random choice is made here, from the seed alone and before the group
runs.  The driver retains the schedule it ran and the audit recomputes it.
"""

import random
from itertools import product

SENSITIVITY = "sensitivity"
SEEDS = (59001, 59002)
ISOLATIONS = (("rc", "read committed"), ("rr", "repeatable read"))
# The value of every row that a scheduled update changes.  The rows are written
# before the histories separate, so each of them starts with the same row.
PRELOADED = 1

# family: kind, input of the equal-history class, issuing writer, designated
# writer at the read, read node, the writer whose WAL the read node replays.
SIBLINGS = (
    ("inherited", "control", None, "original", "designated", "reader", "designated"),
    ("new-branch", "control", None, "designated", "designated", "reader", "designated"),
    ("sibling-branch", "negative", 1, "other-branch", "designated", "reader", "designated"),
    ("sibling-reader-inherited", "control", None, "original", "designated", "sibling-reader", "other-branch"),
    ("sibling-reader", "witness", 2, "designated", "designated", "sibling-reader", "other-branch"),
)
RESTORE = (
    ("retained", "control", None, "designated", "restored", "restored-reader", "restored"),
    ("restored-branch", "control", None, "restored", "restored", "restored-reader", "restored"),
    ("snapshot-restore", "witness", 3, "designated", "restored", "restored-reader", "restored"),
)
# The families that read the one dependency issued before the histories separated.
SHARED = {"inherited": "common", "sibling-reader-inherited": "common", "retained": "retained"}


def _rng(step, group, seed):
    return random.Random(f"txa-issuing-lineage:{step}:{group}:{seed}")


def _reads(families, rng):
    own = sum(family[0] not in SHARED for family in families)
    keys = rng.sample(range(1000, 10000), 1 + 4 * own)
    values = rng.sample(range(100000, 1000000), 1 + 4 * own)
    request, = {SHARED[family[0]] for family in families if family[0] in SHARED}
    issuer, = {family[3] for family in families if family[0] in SHARED}
    shared = dict(request=request, issuer=issuer, operation="insert", key=keys.pop(), value=values.pop())
    reads = []
    for family, kind, equal_history, issuer, writer, reader, replays in families:
        common = dict(family=family, kind=kind, equal_history=equal_history, issuer=issuer,
                      writer=writer, reader=reader, replays=replays)
        if family in SHARED:
            reads.extend({"case": f"{family}-{label}", **common, "isolation": isolation, "wait": False, **shared}
                         for label, isolation in ISOLATIONS)
            continue
        operations = ["insert", "insert", "update", "update"]
        rng.shuffle(operations)
        for (label, isolation), wait in product(ISOLATIONS, (False, True)):
            case = f"{family}-{label}-wait" if wait else f"{family}-{label}"
            reads.append(dict(case=case, **common, isolation=isolation, wait=wait, request=case,
                              operation=operations.pop(), key=keys.pop(), value=values.pop()))
    rng.shuffle(reads)
    return dict(shared=shared, reads=reads)


# group: the two writers whose histories are equal, and the families read against them.
FAMILIES = {SENSITIVITY: dict(siblings=(("designated", "other-branch"), SIBLINGS),
                              restore=(("designated", "restored"), RESTORE))}
GROUPS = {step: tuple(groups) for step, groups in FAMILIES.items()}


def plan(step, group, seed):
    equal, families = FAMILIES[step][group]
    return dict(equal=list(equal), **_reads(families, _rng(step, group, seed)))
