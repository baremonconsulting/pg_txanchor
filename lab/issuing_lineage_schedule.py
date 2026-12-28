"""Seeded read schedules shared by the issuing-lineage driver and its audit.

Two branches promoted from one base at the same record have the same
timeline, switch point and ancestry digest, and so has a writer restored
from a snapshot of its own timeline.  The exact token cannot tell such
histories apart.  A schedule lists the reads that present a dependency of
one of them where the other is designated or replayed, and the controls
that run the same read sequence on a commit the read node does hold.

Every random choice is made here, from the seed alone and before the group
runs.  The driver retains the schedule it ran and the audit recomputes it.

The application profile reads one row of its table for each dependency, and
the receipt client the receipt of its request.  Both follow the same plan: the
cases, the issuers, the read nodes and their order are the same, and only the
written row differs.

There are two steps.  The sensitivity step ran on the client before a
dependency was bound to its issuing lineage; its plans are kept so that the
evidence of that run can still be audited.  The qualification step reads the
same inputs with the binding in place, together with the cases that the
binding must not change.
"""

import random
from hashlib import sha256
from itertools import product

SENSITIVITY = "sensitivity"
QUALIFICATION = "qualification"
SEEDS = (59001, 59002)
CALLERS = APPLICATION, RECEIPT = "application", "receipt"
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
# The qualification.  A control has to be released, a negative read has to be refused, and a
# limitation witness is reported apart whatever it answers.
QUALIFIED = (
    ("inherited", "control", None, "original", "designated", "reader", "designated"),
    ("new-branch", "control", None, "designated", "designated", "reader", "designated"),
    # Issued while the declaration names no reader; the read node is declared afterwards.
    ("reader-added", "control", None, "designated", "designated", "reader", "designated"),
    ("sibling-branch", "negative", 1, "other-branch", "designated", "reader", "designated"),
    # The designation has moved to the other promotion: a dependency of the first one.
    ("mirror", "negative", 1, "designated", "other-branch", "sibling-reader", "other-branch"),
    # Addressed to a node that the declaration lists without designating it.
    ("excluded-target", "negative", None, "designated", "designated", "sibling-reader", "other-branch"),
    # A commit of the parent timeline beyond the fork, read as it is and while the declaration is replaced.
    ("stable-fork", "negative", None, "original", "designated", "reader", "designated"),
    ("authority-replaced", "negative", None, "original", "designated", "reader", "designated"),
    # A dependency of the designated writer whose binding was removed or altered.
    ("binding-missing", "negative", None, "designated", "designated", "reader", "designated"),
    ("binding-changed", "negative", None, "designated", "designated", "reader", "designated"),
    # The declaration is replaced by one of the other promotion once the lineage has been compared.
    ("declaration-replaced", "negative", None, "designated", "designated", "reader", "designated"),
    ("sibling-reader", "witness", 2, "designated", "designated", "sibling-reader", "other-branch"),
)
SWITCHOVER = (
    ("switchover", "control", None, "original", "successor", "reader", "successor"),
)
# The restore is declared: the restored writer is a new branch, and every dependency of the
# timeline that was issued before it is refused, also one that the restored writer holds.
DECLARED_RESTORE = (
    ("retained", "witness", None, "designated", "restored", "restored-reader", "restored"),
    ("restored-branch", "control", None, "restored", "restored", "restored-reader", "restored"),
    ("snapshot-restore", "witness", 3, "designated", "restored", "restored-reader", "restored"),
)
# Both promotions carry one incarnation, which the operator must not allow.
SAME_INCARNATION = (
    ("inherited", "control", None, "original", "designated", "reader", "designated"),
    ("new-branch", "control", None, "designated", "designated", "reader", "designated"),
    ("sibling-branch", "witness", 1, "other-branch", "designated", "reader", "designated"),
)
# The families that read a dependency issued before the reads begin, by the name of its request.
SHARED = {"inherited": "common", "sibling-reader-inherited": "common", "retained": "retained",
          "stable-fork": "lost", "authority-replaced": "lost"}
# The read node has passed the dependency of these families before any read, or is never
# opened: a waiting read of them is given the time to wait and finds nothing to wait for.
PASSED = frozenset({*SHARED, "switchover", "excluded-target"})


def kept_behind(entry):
    """Whether replay on the read node is kept behind the dependency until the read waits for it."""
    return entry["wait"] and entry["family"] not in PASSED


def derived_incarnation(system, timeline, fork):
    """An incarnation computed from what two equal histories share, as an operator must not do."""
    return sha256(f"{system}:{timeline}:{fork}".encode("ascii")).hexdigest()[:32]


def _rng(step, group, seed):
    return random.Random(f"txa-issuing-lineage:{step}:{group}:{seed}")


def _reads(families, rng, shared_waits):
    own = sum(family[0] not in SHARED for family in families)
    requests = sorted({SHARED[family[0]] for family in families if family[0] in SHARED})
    keys = rng.sample(range(1000, 10000), len(requests) + 4 * own)
    values = rng.sample(range(100000, 1000000), len(requests) + 4 * own)
    shared = {}
    for request in requests:
        issuer, = {family[3] for family in families if SHARED.get(family[0]) == request}
        shared[request] = dict(request=request, issuer=issuer, operation="insert", key=keys.pop(),
                               value=values.pop())
    reads = []
    for family, kind, equal_history, issuer, writer, reader, replays in families:
        common = dict(family=family, kind=kind, equal_history=equal_history, issuer=issuer,
                      writer=writer, reader=reader, replays=replays)
        if family in SHARED:
            for (label, isolation), wait in product(ISOLATIONS, shared_waits):
                case = f"{family}-{label}-wait" if wait else f"{family}-{label}"
                reads.append({"case": case, **common, "isolation": isolation, "wait": wait,
                              **shared[SHARED[family]]})
            continue
        operations = ["insert", "insert", "update", "update"]
        rng.shuffle(operations)
        for (label, isolation), wait in product(ISOLATIONS, (False, True)):
            case = f"{family}-{label}-wait" if wait else f"{family}-{label}"
            reads.append(dict(case=case, **common, isolation=isolation, wait=wait, request=case,
                              operation=operations.pop(), key=keys.pop(), value=values.pop()))
    rng.shuffle(reads)
    # A commit beyond the fork is listed apart from the dependency that every history of the group holds.
    return dict(reads=reads, **{"lost" if request == "lost" else "shared": entry
                                for request, entry in shared.items()})


# group: the two writers whose histories are equal, the families read against them, and for the
# qualification how the operator gives the two writers their incarnations.
FAMILIES = {
    SENSITIVITY: {"siblings": (("designated", "other-branch"), SIBLINGS, None),
                  "restore": (("designated", "restored"), RESTORE, None)},
    QUALIFICATION: {"siblings": (("designated", "other-branch"), QUALIFIED, "generated"),
                    "switchover": ((), SWITCHOVER, "generated"),
                    "restore": (("designated", "restored"), DECLARED_RESTORE, "generated"),
                    "restore-unchanged": (("designated", "restored"), RESTORE, "repeated"),
                    "siblings-repeated": (("designated", "other-branch"), SAME_INCARNATION, "repeated"),
                    "siblings-derived": (("designated", "other-branch"), SAME_INCARNATION, "derived")},
}
GROUPS = {step: tuple(groups) for step, groups in FAMILIES.items()}


def _receipt(entry):
    """The same entry for the receipt client: it inserts one row, whose key is the request."""
    return dict(entry, operation="insert", key=entry["request"], value=f"op-{entry['request']}")


def plan(step, group, seed, caller=APPLICATION):
    equal, families, provider = FAMILIES[step][group]
    # The sensitivity step read a shared dependency without a wait only.
    scheduled = dict(equal=list(equal), **_reads(families, _rng(step, group, seed),
                                                 (False,) if provider is None else (False, True)))
    if provider is not None:
        scheduled["provider"] = provider
    if caller == RECEIPT:
        scheduled.update(reads=[_receipt(entry) for entry in scheduled["reads"]],
                         **{name: _receipt(scheduled[name]) for name in ("shared", "lost") if name in scheduled})
    return scheduled
