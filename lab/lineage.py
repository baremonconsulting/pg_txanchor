"""Pure lineage and replay checks for the TXA-03 lab probe."""

import os
import re
import stat
from dataclasses import dataclass, replace
from pathlib import Path

HISTORY_LIMIT = 65536
MAX_TLI = 2**32 - 1
MAX_LSN = 2**64 - 1
HISTORY_ENTRY = re.compile(rb"([1-9][0-9]{0,9})[ \t]+([A-Fa-f0-9]{1,8}/[A-Fa-f0-9]{1,8})(?:[ \t]+.*)?")
COVERED = "COVERED"


class HistoryError(ValueError):
    pass


@dataclass(frozen=True)
class Point:
    end: int
    tli: int


@dataclass(frozen=True)
class History:
    tli: int
    forks: tuple = ()

    def branch(self, timeline):
        start = 0
        prefix = []
        for parent, stop in self.forks:
            if timeline == parent:
                return start, stop, tuple(prefix)
            prefix.append((parent, stop))
            start = stop
        if timeline == self.tli:
            return start, MAX_LSN, tuple(prefix)
        return None


def parse_history(tli, raw):
    if not 1 <= tli <= MAX_TLI or len(raw) > HISTORY_LIMIT or b"\x00" in raw:
        raise HistoryError("history exceeds limits")
    if tli == 1:
        if raw:
            raise HistoryError("timeline 1 has no ancestors")
        return History(tli)
    previous_tli, previous_lsn = 0, 0
    forks = []
    for line in raw.split(b"\n"):
        line = line.strip(b" \t\r")
        if not line or line.startswith(b"#"):
            continue
        entry = HISTORY_ENTRY.fullmatch(line)
        if entry is None:
            raise HistoryError("malformed history entry")
        parent = int(entry[1])
        high, low = entry[2].split(b"/")
        stop = (int(high, 16) << 32) | int(low, 16)
        if not previous_tli < parent < tli or not stop or stop < previous_lsn:
            raise HistoryError("unordered history")
        forks.append((parent, stop))
        previous_tli, previous_lsn = parent, stop
    if not forks or forks[0][0] != 1:
        raise HistoryError("history does not reach timeline 1")
    return History(tli, tuple(forks))


def history_bytes(directory, tli):
    if not 1 <= tli <= MAX_TLI:
        raise HistoryError("invalid timeline")
    if tli == 1:
        return b""
    path = Path(directory) / f"{tli:08X}.history"
    try:
        # Fixed filename and bounded regular-file read even for suspect fixtures.
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise HistoryError("history is not a regular file")
            return stream.read(HISTORY_LIMIT + 1)
    except OSError as error:
        raise HistoryError(f"unable to read {path.name}") from error


@dataclass(frozen=True)
class Anchor:
    system: int
    database: int
    origin: History
    start: int
    end: int
    request: str
    xid: int
    token: str
    watermark: bool = False


@dataclass(frozen=True)
class Authority:
    system: int
    database: int
    history: History
    endpoints: frozenset


@dataclass(frozen=True)
class Observation:
    endpoint: int
    system: int
    database: int
    history: History | None
    completed: Point
    started: Point
    receiver_tli: int | None
    recovery: bool
    backend: int
    # An operator declaration about the endpoint, supplied by the lab.
    unsupported: bool = False


def eligibility(authority, observation, point):
    if observation.unsupported:
        return "UNSUPPORTED"
    if (authority.system, authority.database) != (observation.system, observation.database):
        return "CLUSTER_MISMATCH"
    if observation.endpoint not in authority.endpoints:
        return "AUTHORITY_UNKNOWN"
    if not observation.recovery:
        return "TOPOLOGY_CHANGED"
    if observation.history is None:
        return "HISTORY_UNKNOWN"
    local = observation.history.branch(point.tli)
    approved = authority.history.branch(point.tli)
    if local is None or approved is None or local[2] != approved[2]:
        return "HISTORY_UNKNOWN"
    if not local[0] <= point.end <= local[1] or not point.end:
        return "HISTORY_UNKNOWN"
    if not approved[0] <= point.end <= approved[1]:
        return "TOPOLOGY_CHANGED"
    return COVERED


def coverage(authority, observation, anchor):
    verdict = eligibility(authority, observation, observation.completed)
    if verdict != COVERED:
        return verdict
    if (anchor.system, anchor.database) != (authority.system, authority.database):
        return "CLUSTER_MISMATCH"

    tli = anchor.origin.tli
    source = anchor.origin.branch(tli)
    approved = authority.history.branch(tli)
    if approved is None or source[2] != approved[2]:
        return "HISTORY_UNKNOWN"
    if anchor.watermark:
        if not source[0] <= anchor.end <= source[1]:
            return "INVALID_TOKEN"
        if anchor.end > approved[1]:
            return "NOT_COVERED"
    elif not source[0] <= anchor.start < anchor.end <= source[1]:
        return "INVALID_TOKEN"
    elif not approved[0] <= anchor.start < anchor.end <= approved[1]:
        # The verified origin is an ancestor with a known, excluding fork.
        return "DIVERGED"

    return COVERED if observation.completed.end >= anchor.end else "BEHIND"


def release(authority, initial, final, anchor):
    if (initial.endpoint, initial.backend) != (final.endpoint, final.backend):
        return "TOPOLOGY_CHANGED"
    verdict = eligibility(authority, final, final.started)
    if verdict != COVERED:
        return verdict
    verdict = coverage(authority, final, anchor)
    return "SATISFIED" if verdict == COVERED else verdict


def baselines(observation, anchor):
    numeric = observation.completed.end >= anchor.end
    local = observation.history.branch(anchor.origin.tli) if observation.history else None
    lineage = (local is not None and
               local[0] <= anchor.start < anchor.end <= local[1] and numeric)
    return dict(numeric=numeric, strict_tli=numeric and observation.completed.tli == anchor.origin.tli,
                local_ancestry=lineage)


def token_fields_only(authority, initial, final, anchor):
    """Model the ambiguity of v1 using only its encoded timeline and record end."""
    timeline = anchor.origin.tli
    branch = authority.history.branch(timeline)
    if branch is None:
        return "HISTORY_UNKNOWN"
    # Use an end-only comparison. The token supplies neither the real start
    # LSN nor evidence that its ancestry matches the authority's.
    assumed = replace(anchor, origin=History(timeline, branch[2]), start=anchor.end - 1)
    verdict = coverage(authority, initial, assumed)
    return release(authority, initial, final, assumed) if verdict == COVERED else verdict
