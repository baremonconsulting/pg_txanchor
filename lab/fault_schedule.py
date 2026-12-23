"""Seeded fault schedules shared by the fault timing driver and its audit.

Every random choice of a fault timing group is made here, from the seed
alone and before the group runs.  The driver retains the schedule it ran
and the audit recomputes it, so a run is reproducible from its seed.
"""

import random

READ_BOUNDARIES = ("before_history", "preliminary", "waiting", "wait-statement-timeout", "wait_finished",
                   "pre_snapshot", "transaction_open", "snapshot", "before_release", "release")
REPLAY_BOUNDARIES = ("pre_snapshot", "transaction_open", "snapshot", "before_release")
WRITE_BOUNDARIES = ("before_arm", "before_write", "before_commit")
COMMIT_CASES = ("before", "during", "during-cancel", "after", "before_take-timeout", "rollback-ack",
                *WRITE_BOUNDARIES)
FORK_CASES = ("stable-fork", "inherited", "new-branch", "authority-replaced", "sibling-branch")
APPLICATION_CASES = ("inherited", "stable-fork", "authority-replaced")
ISOLATIONS = ("read committed", "repeatable read")
GROUPS = ("fork", "cancellation", "commit", "concurrency", "application")


def _rng(seed, group):
    return random.Random(f"txa-fault-schedule:{group}:{seed}")


def read_modes(boundary):
    """Interruptions applied at a read boundary."""
    if boundary == "waiting":
        # A statement timeout during WAIT is its own boundary.
        return ("cancel",)
    if boundary == "wait-statement-timeout":
        return ("wait-statement-timeout",)
    return ("cancel", "statement-timeout")


def fork_plan(seed):
    cases = list(FORK_CASES)
    _rng(seed, "fork").shuffle(cases)
    return [dict(case=case) for case in cases]


def cancellation_plan(seed):
    rng = _rng(seed, "cancellation")
    reads = []
    for boundary in READ_BOUNDARIES:
        for mode in read_modes(boundary):
            delay_ms = rng.randrange(400, 651) if mode == "wait-statement-timeout" else rng.randrange(50, 121)
            reads.append(dict(boundary=boundary, mode=mode, delay_ms=delay_ms, isolation=rng.choice(ISOLATIONS)))
    rng.shuffle(reads)
    progress = [dict(boundary=boundary, isolation=rng.choice(ISOLATIONS)) for boundary in REPLAY_BOUNDARIES]
    rng.shuffle(progress)
    return dict(reads=reads, progress=progress)


def commit_plan(seed):
    rng = _rng(seed, "commit")
    phases = list(COMMIT_CASES)
    rng.shuffle(phases)
    return [dict(phase=phase, delay_ms=rng.randrange(50, 121)) for phase in phases]


def concurrency_plan(seed):
    entries = [dict(request=f"capture-{index}", boundary="before_commit" if index < 2 else "committed")
               for index in range(4)]
    _rng(seed, "concurrency").shuffle(entries)
    return entries


def application_plan(seed):
    rng = _rng(seed, "application")
    cases = list(APPLICATION_CASES)
    rng.shuffle(cases)
    return [dict(case=case, isolation=rng.choice(ISOLATIONS)) for case in cases]


PLANS = dict(fork=fork_plan, cancellation=cancellation_plan, commit=commit_plan,
             concurrency=concurrency_plan, application=application_plan)


def plan(group, seed):
    return PLANS[group](seed)
