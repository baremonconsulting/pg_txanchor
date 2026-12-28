"""Pure token, lineage and replay checks for the TXA-03 lab probe."""

import os
import re
import stat
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path

HISTORY_LIMIT = 65536
MAX_TLI = 2**32 - 1
MAX_LSN = 2**64 - 1
TOKEN_LIMIT = 232
MIN_PG_TIMESTAMP = -211813488000000000
END_PG_TIMESTAMP = 9223371331200000000
PG_EPOCH = datetime(2000, 1, 1, tzinfo=timezone.utc)
HISTORY_ENTRY = re.compile(rb"([1-9][0-9]{0,9})[ \t]+([A-Fa-f0-9]{1,8}/[A-Fa-f0-9]{1,8})(?:[ \t]+.*)?")
TOKEN = re.compile(
    r"TXA1:v2:exact:([0-9]{1,20}):([0-9]{1,10}):([0-9]{1,10}):([0-9]{1,20}):"
    r"([0-9A-F]{1,8}/[0-9A-F]{1,8}):([0-9A-F]{1,8}/[0-9A-F]{1,8}):"
    r"(-?[0-9]{1,19}):([0-9a-f]{32}):([a-zA-Z0-9_.-]{1,64})"
)
COVERED = "COVERED"


class HistoryError(ValueError):
    pass


class TokenError(ValueError):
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


def ancestry_digest(forks):
    canonical = ";".join(f"{parent}:{switchpoint:016X}" for parent, switchpoint in forks)
    return sha256(canonical.encode("ascii")).hexdigest()[:32]


def parse_lsn(text):
    high, low = text.split("/")
    return (int(high, 16) << 32) | int(low, 16)


def wal_commit_time_us(description):
    """Convert the timestamp printed by the WAL decoder to PostgreSQL epoch microseconds."""
    text = re.sub(r"([+-][0-9]{2})$", r"\1:00", description.partition(";")[0])
    layout = "%Y-%m-%d %H:%M:%S.%f%z" if "." in text else "%Y-%m-%d %H:%M:%S%z"
    stamp = datetime.strptime(text, layout)
    delta = stamp - PG_EPOCH
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


@dataclass(frozen=True)
class Anchor:
    system: int
    database: int
    timeline: int
    start: int
    end: int
    commit_time_us: int
    ancestry: str
    request: str
    xid: int
    token: str
    watermark: bool = False


def parse_exact_token(token):
    if not isinstance(token, str) or len(token) > TOKEN_LIMIT:
        raise TokenError("INVALID_TOKEN")
    match = TOKEN.fullmatch(token)
    if match is None:
        raise TokenError("INVALID_TOKEN")

    system, database, timeline, xid, start, end, time, digest, request = match.groups()
    system, database, timeline, xid, time = map(int, (system, database, timeline, xid, time))
    start, end = parse_lsn(start), parse_lsn(end)
    if (not 0 < system <= MAX_LSN or not 1 <= database <= MAX_TLI or
            not 1 <= timeline <= MAX_TLI or not 3 <= xid <= MAX_LSN or xid % 2**32 < 3 or
            not 0 < start < end or not MIN_PG_TIMESTAMP <= time < END_PG_TIMESTAMP):
        raise TokenError("INVALID_TOKEN")
    return Anchor(system, database, timeline, start, end, time, digest, request, xid, token)


@dataclass(frozen=True)
class Authority:
    system: int
    database: int
    history: History
    endpoints: frozenset


@dataclass(frozen=True)
class Observation:
    endpoint: int | str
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
    # The whole identity of the backend, where the statement returned it.  A process ID alone can
    # come back as another backend.
    incarnation: object = None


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

    approved = authority.history.branch(anchor.timeline)
    if approved is None or anchor.ancestry != ancestry_digest(approved[2]):
        return "HISTORY_UNKNOWN"
    if anchor.watermark:
        if not approved[0] <= anchor.end <= MAX_LSN:
            return "INVALID_TOKEN"
        if anchor.end > approved[1]:
            return "NOT_COVERED"
    elif not approved[0] <= anchor.start < anchor.end <= MAX_LSN:
        return "INVALID_TOKEN"
    elif anchor.end > approved[1]:
        # The verified origin is an ancestor with a known, excluding fork.
        return "DIVERGED"

    return COVERED if observation.completed.end >= anchor.end else "BEHIND"


def coverage_token(authority, observation, token):
    try:
        anchor = parse_exact_token(token)
    except TokenError:
        return "INVALID_TOKEN"
    return coverage(authority, observation, anchor)


def release(authority, initial, final, anchor, *, pre_snapshot=None):
    """Release only after the caller recorded coverage before opening its snapshot."""
    if pre_snapshot is None or pre_snapshot != coverage(authority, initial, anchor):
        return "UNSUPPORTED"
    if pre_snapshot != COVERED:
        return pre_snapshot
    if ((initial.endpoint, initial.backend, initial.incarnation) !=
            (final.endpoint, final.backend, final.incarnation)):
        return "TOPOLOGY_CHANGED"
    verdict = eligibility(authority, final, final.started)
    if verdict != COVERED:
        return verdict
    verdict = coverage(authority, final, anchor)
    return "SATISFIED" if verdict == COVERED else verdict


def baselines(observation, anchor):
    numeric = observation.completed.end >= anchor.end
    local = observation.history.branch(anchor.timeline) if observation.history else None
    lineage = (local is not None and
               local[0] <= anchor.start < anchor.end <= local[1] and numeric)
    return dict(numeric=numeric, strict_tli=numeric and observation.completed.tli == anchor.timeline,
                local_ancestry=lineage)


def token_fields_only(authority, initial, final, anchor):
    """Model the ambiguity of v1 using only its encoded timeline and record end."""
    timeline = anchor.timeline
    branch = authority.history.branch(timeline)
    if branch is None:
        return "HISTORY_UNKNOWN"
    # Use an end-only comparison. The token supplies neither the real start
    # LSN nor evidence that its ancestry matches the authority's.
    assumed = replace(anchor, ancestry=ancestry_digest(branch[2]), start=anchor.end - 1)
    verdict = coverage(authority, initial, assumed)
    return release(authority, initial, final, assumed, pre_snapshot=verdict)
