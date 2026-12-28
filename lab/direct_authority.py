"""Operator-owned declarations for the TXA-04 direct-connection proof."""

import ipaddress
import json
import os
import re
import stat
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from types import MappingProxyType
from typing import Mapping

from lineage import MAX_LSN, MAX_TLI, Authority, parse_history
from outcomes import Refusal

DECLARATION_LIMIT = 65536
LABEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,62}")
DNS_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9.-]{0,252}")
# A lineage incarnation: at least 96 bits, which the operator generates.
INCARNATION = re.compile(r"[0-9a-f]{24,64}")


@dataclass(frozen=True)
class Endpoint:
    label: str
    route: str
    host: str
    address: str
    port: int
    ca: Path | None
    history_directory: Path | None


@dataclass(frozen=True)
class Declaration:
    writer: str
    database: str
    authority: Authority
    endpoints: Mapping[str, Endpoint]
    revision: tuple
    # The lineage incarnation that the operator supplies for a timeline of the history.
    lineage: Mapping[int, str]

    def endpoint(self, label, *, writer=False):
        endpoint = self.endpoints.get(label)
        if endpoint is None:
            raise Refusal("AUTHORITY_UNKNOWN", "DESIGNATION")
        if endpoint.route != "direct":
            raise Refusal("UNSUPPORTED", "ROUTE")
        if writer and label != self.writer or not writer and label not in self.authority.endpoints:
            raise Refusal("AUTHORITY_UNKNOWN", "DESIGNATION")
        return endpoint


def _unique_pairs(pairs):
    values = dict(pairs)
    if len(values) != len(pairs):
        raise ValueError("duplicate key in authority declaration")
    return values


def _safe_owner(info, uid):
    return info.st_uid == uid and not info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)


def _identity(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _bounded_integer(value, upper):
    if type(value) is not int or not 1 <= value <= upper:
        raise ValueError("authority integer outside range")
    return value


def _endpoint(label, value):
    route = value["route"]
    host = value["host"]
    address = str(ipaddress.ip_address(value["address"]))
    port = _bounded_integer(value["port"], 65535)
    if not LABEL.fullmatch(label) or not DNS_NAME.fullmatch(host):
        raise ValueError("invalid endpoint label or DNS name")
    if route in {"session-pool", "transaction-pool"}:
        return Endpoint(label, route, host, address, port, None, None)
    if route != "direct":
        raise ValueError("unknown endpoint route")
    ca = Path(value["ca"])
    history = Path(value["history_directory"]) if "history_directory" in value else None
    if not ca.is_absolute() or (history is not None and not history.is_absolute()):
        raise ValueError("endpoint trust and diagnostics paths must be absolute")
    return Endpoint(label, route, host, address, port, ca, history)


def _lineage(value, history):
    """The operator's lineage incarnations, by timeline of the declared history.

    An incarnation names one writer branch.  Two branches can agree in timeline,
    switch point and ancestry; the operator tells them apart by generating an
    incarnation when it first designates a branch.  No two timelines of one
    history share an incarnation.
    """
    timelines = {str(timeline): timeline for timeline in (*(parent for parent, _ in history.forks), history.tli)}
    lineage = {timelines[key]: item for key, item in value.items()}
    if (any(not isinstance(item, str) or not INCARNATION.fullmatch(item) for item in lineage.values()) or
            len(set(lineage.values())) != len(lineage)):
        raise ValueError("malformed or repeated lineage incarnation")
    return MappingProxyType(lineage)


class AuthorityFile:
    """Load a bounded, atomically replaced file from a trusted operator directory."""

    # The identifier of this topology provider in the active profile of a client.
    provider = "operator-declaration"

    def __init__(self, path, *, operator_uid):
        self.path = Path(path).absolute()
        self.operator_uid = operator_uid

    def _read(self):
        directory = self.path.parent.lstat()
        if not stat.S_ISDIR(directory.st_mode) or not _safe_owner(directory, self.operator_uid):
            raise ValueError("untrusted authority directory")
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(self.path, flags), "rb") as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode) or not _safe_owner(before, self.operator_uid):
                raise ValueError("untrusted authority file")
            raw = stream.read(DECLARATION_LIMIT + 1)
            identity = _identity(before)
            if (not raw or len(raw) > DECLARATION_LIMIT or
                    identity != _identity(os.fstat(stream.fileno())) or identity != _identity(self.path.lstat())):
                raise ValueError("authority file changed during the read or exceeded its limit")
        return raw, (*identity, sha256(raw).hexdigest())

    def load(self):
        try:
            raw, revision = self._read()
            document = json.loads(raw, object_pairs_hook=_unique_pairs)
            if document["format"] != 1 or type(document["format"]) is not int:
                raise ValueError("unsupported authority format")
            database = document["database"]
            if not LABEL.fullmatch(database):
                raise ValueError("invalid database name")
            system = _bounded_integer(document["system"], MAX_LSN)
            oid = _bounded_integer(document["database_oid"], MAX_TLI)
            tli = _bounded_integer(document["timeline"], MAX_TLI)
            history = parse_history(tli, document["history"].encode("ascii"))
            endpoints = {label: _endpoint(label, item) for label, item in document["endpoints"].items()}
            readers = document["readers"]
            if not isinstance(readers, list) or len(set(readers)) != len(readers):
                raise ValueError("ambiguous eligible readers")
            eligible = frozenset(readers)
            writer = document["writer"]
            if writer in eligible or endpoints[writer].route != "direct":
                raise ValueError("writer must be a designated direct endpoint")
            if any(endpoints[name].route != "direct" for name in eligible):
                raise ValueError("eligible readers must be direct endpoints")
            authority = Authority(system, oid, history, eligible)
            lineage = _lineage(document.get("lineage", {}), history)
            return Declaration(writer, database, authority, MappingProxyType(endpoints), revision, lineage)
        except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError) as error:
            raise Refusal("AUTHORITY_UNKNOWN", "DECLARATION") from error

