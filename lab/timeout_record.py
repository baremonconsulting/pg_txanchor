"""TXA-28, scenario O3: a laboratory record of the likely cause of a protected-read timeout.

When a protected read ends with TIMEOUT, the reference client can sample the writer and
the standby and write one record that says how far the target LSN had travelled: not yet
flushed on the writer, flushed but not sent to the standby, sent but not yet received,
received but not yet replayed, or already replayed when the sample was taken.  The record
is written after the outcome is fixed and never changes it.

The writer is sampled before the standby.  On one timeline the flushed, received and
replayed positions only grow, so a hop that the target had passed when it was sampled stays
passed.  The sent position belongs to one walsender: a new walsender starts from the
position the standby requests, so right after a reconnect the class can name the send hop
for a target the standby already has.  The class names the first hop that the target had
not passed at that hop's sample time; at the timeout, which came earlier, the target had not
passed that hop either, and it may not have passed an earlier one.  The class is therefore a
bound on where the target was, not proof of a cause, and the observations of the two nodes
are not atomic.  Positions on another timeline than the target's are not compared with it.

The record belongs to the laboratory trace of the protocol.  The phase vocabulary below is
the one of the structured trace (TXA-47); this module defines the record kind
"timeout_cause".  Neither the fields nor the classes are a public interface.

The record holds no statement text, parameters, result rows, receipts, token, host names,
addresses, ports, paths or credentials.  The builder accepts only the fields and values
listed here and refuses anything else.
"""

import hashlib
import json
import re
import threading
from datetime import datetime, timezone

SCHEMA = "txa-lab-trace"
VERSION = 1
KIND = "timeout_cause"

WRITE_PHASES = ("arm", "write", "commit", "take")
READ_PHASES = ("validate", "wait", "revalidate", "snapshot", "read", "post_check", "release")

# The reference client returns TIMEOUT only from the wait phase.
OUTCOMES = ("TIMEOUT",)
PHASE_RESULTS = ("timeout",)
CLASSES = ("NOT_FLUSHED", "NOT_SENT", "NOT_RECEIVED", "NOT_REPLAYED", "REPLAYED",
           "INCOMPLETE", "INCONSISTENT")
TARGET_KINDS = ("exact", "lsn")
PRIVILEGES = ("monitor", "basic")
SENDER_STATES = ("startup", "catchup", "streaming", "backup", "stopping")
# pg_stat_wal_receiver.status in PostgreSQL 19, then the two values of a sample
# without pg_read_all_stats, which sees only whether a receiver process exists.
RECEIVER_STATES = ("stopped", "starting", "connecting", "streaming", "waiting", "restarting", "stopping",
                   "present", "absent")
PAUSE_STATES = ("not paused", "pause requested", "paused")

REQUEST = re.compile(r"[A-Za-z0-9_.-]{1,64}")
LABEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,62}")
HEX16 = re.compile(r"[0-9a-f]{16}")
REASON = re.compile(r"privilege|absent|ambiguous|connect-failed|timeout|not-applicable|authority-changed"
                    r"|error:[0-9A-Z]{5}")
LSN_TEXT = re.compile(r"[0-9A-F]{1,8}/[0-9A-F]{1,8}")
STAMP = "%Y-%m-%dT%H:%M:%S.%fZ"
MAX_LSN = (1 << 64) - 1
MAX_OID = (1 << 32) - 1

WRITER_FIELDS = ("endpoint", "privileges", "started_at", "ended_at", "identity", "flush_lsn", "timeline",
                 "walsender", "unavailable")
STANDBY_FIELDS = ("endpoint", "privileges", "started_at", "ended_at", "identity", "receive_lsn",
                  "written_lsn", "flushed_lsn", "receiver", "replay_lsn", "timeline", "pause_state",
                  "unavailable")
SENDER_FIELDS = ("state", "sent_lsn", "write_lsn", "flush_lsn", "replay_lsn")
RECORD_FIELDS = ("schema", "version", "kind", "request", "side", "phase", "outcome", "phase_result",
                 "started_at", "ended_at", "recorded_at", "node", "authority_generation", "target",
                 "replay", "samples", "classification", "non_atomic")


def lsn_text(value):
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"


def parse_lsn(text):
    if not isinstance(text, str) or not LSN_TEXT.fullmatch(text):
        raise ValueError("invalid LSN text")
    high, low = text.split("/")
    return (int(high, 16) << 32) | int(low, 16)


def fingerprint(token):
    """A short digest that identifies a token in evidence without disclosing it."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()[:16]


def _stamp(value):
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError("timestamps must be timezone-aware datetimes")
    return value.astimezone(timezone.utc).strftime(STAMP)


def _parse_stamp(text):
    return None if text is None else datetime.strptime(text, STAMP).replace(tzinfo=timezone.utc)


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _int(value, low, high, name):
    _require(type(value) is int and low <= value <= high, f"{name} out of range")
    return value


def _lsn(value, name):
    if value is None:
        return None
    return lsn_text(_int(value, 0, MAX_LSN, name))


def _choice(value, allowed, name, *, optional=True):
    _require((optional and value is None) or value in allowed, f"{name} has an unknown value")
    return value


def _identity(identity):
    if identity is None:
        return None
    _require(isinstance(identity, dict) and set(identity) == {"system", "database", "in_recovery"},
             "identity has unknown fields")
    _require(type(identity["in_recovery"]) is bool, "in_recovery must be a boolean")
    return dict(system=str(_int(identity["system"], 1, MAX_LSN, "system identifier")),
                database=_int(identity["database"], 1, MAX_OID, "database oid"),
                in_recovery=identity["in_recovery"])


def _unavailable(reasons, fields):
    _require(isinstance(reasons, dict), "unavailable must map fields to reasons")
    for field, reason in reasons.items():
        _require(field in fields, f"unavailable names an unknown field {field!r}")
        _require(isinstance(reason, str) and REASON.fullmatch(reason), "unknown reason for an unavailable field")
    return dict(sorted(reasons.items()))


def _common(sample, fields, node):
    _require(isinstance(sample, dict), f"{node} sample must be a dict")
    unknown = set(sample) - set(fields)
    _require(not unknown, f"{node} sample has unknown fields {sorted(unknown)}")
    _require(isinstance(sample.get("endpoint"), str) and LABEL.fullmatch(sample["endpoint"]),
             "sample endpoint must be a declared label")
    # The privileges are unknown when the connection failed.
    return dict(node=node, endpoint=sample["endpoint"],
                privileges=_choice(sample.get("privileges"), PRIVILEGES, "privileges"),
                started_at=_stamp(sample.get("started_at")), ended_at=_stamp(sample.get("ended_at")),
                identity=_identity(sample.get("identity")))


def _timeline(value):
    return None if value is None else _int(value, 1, MAX_OID, "timeline")


def _writer_sample(sample):
    out = _common(sample, WRITER_FIELDS, "writer")
    sender = sample.get("walsender")
    if sender is not None:
        _require(isinstance(sender, dict) and set(sender) <= set(SENDER_FIELDS), "walsender has unknown fields")
        sender = dict(state=_choice(sender.get("state"), SENDER_STATES, "walsender state"),
                      **{name: _lsn(sender.get(name), name) for name in SENDER_FIELDS[1:]})
    out.update(flush_lsn=_lsn(sample.get("flush_lsn"), "flush_lsn"),
               timeline=_timeline(sample.get("timeline")),
               walsender=sender,
               unavailable=_unavailable(sample.get("unavailable", {}), WRITER_FIELDS))
    return out


def _standby_sample(sample):
    out = _common(sample, STANDBY_FIELDS, "standby")
    out.update(receive_lsn=_lsn(sample.get("receive_lsn"), "receive_lsn"),
               written_lsn=_lsn(sample.get("written_lsn"), "written_lsn"),
               flushed_lsn=_lsn(sample.get("flushed_lsn"), "flushed_lsn"),
               receiver=_choice(sample.get("receiver"), RECEIVER_STATES, "receiver"),
               replay_lsn=_lsn(sample.get("replay_lsn"), "replay_lsn"),
               timeline=_timeline(sample.get("timeline")),
               pause_state=_choice(sample.get("pause_state"), PAUSE_STATES, "pause state"),
               unavailable=_unavailable(sample.get("unavailable", {}), STANDBY_FIELDS))
    return out


def classify(target, writer, standby, node, timeline=None):
    """Classify one pair of samples (positions as integers) for the target LSN.

    The timeline is the target's, when it is known."""
    def result(name, basis, sample):
        return {"class": name, "basis": basis, "at": sample.get("ended_at") if sample else None}

    expected = (node["system"], node["database"])
    for sample in (writer, standby):
        if sample is not None and (sample.get("unavailable") or {}).get("identity") == "authority-changed":
            return result("INCOMPLETE", ["authority-changed"], sample)
    if writer is None or writer.get("identity") is None:
        return result("INCOMPLETE", ["writer-unknown"], writer)
    identity = writer["identity"]
    if identity["in_recovery"]:
        return result("INCONSISTENT", ["writer-role"], writer)
    if (identity["system"], identity["database"]) != expected:
        return result("INCONSISTENT", ["writer-system"], writer)
    if timeline is not None and writer.get("timeline") not in (None, timeline):
        return result("INCONSISTENT", ["timeline"], writer)
    flush = writer.get("flush_lsn")
    if flush is None:
        return result("INCOMPLETE", ["writer-unknown"], writer)
    if flush < target:
        return result("NOT_FLUSHED", ["writer-not-flushed"], writer)
    sender = writer.get("walsender")
    sender_reason = (writer.get("unavailable") or {}).get("walsender")
    sent = sender.get("sent_lsn") if sender else None
    if sent is not None and sent < target:
        return result("NOT_SENT", ["walsender-behind"], writer)

    if standby is None or standby.get("identity") is None:
        return result("INCOMPLETE", ["standby-unknown"], standby)
    identity = standby["identity"]
    if not identity["in_recovery"]:
        return result("INCONSISTENT", ["standby-role"], standby)
    if (identity["system"], identity["database"]) != expected:
        return result("INCONSISTENT", ["standby-system"], standby)
    if standby.get("endpoint") != node["endpoint"]:
        return result("INCONSISTENT", ["standby-endpoint"], standby)
    if timeline is not None and standby.get("timeline") not in (None, timeline):
        return result("INCONSISTENT", ["timeline"], standby)
    notes = ["replay-paused"] if standby.get("pause_state") in ("paused", "pause requested") else []
    # Replay first: WAL restored from an archive is replayed without being streamed.
    replay = standby.get("replay_lsn")
    if replay is None:
        return result("INCOMPLETE", ["replay-unknown", *notes], standby)
    if replay >= target:
        return result("REPLAYED", ["replay-covers", *notes], standby)
    received = standby.get("receive_lsn")
    if received is not None and received >= target:
        return result("NOT_REPLAYED", ["replay-behind", *notes], standby)
    # The standby had not received the target when it was sampled.
    if sender_reason == "absent":
        return result("NOT_SENT", ["no-walsender", *notes], writer)
    if standby.get("receiver") == "absent":
        return result("NOT_RECEIVED", ["no-receiver", *notes], standby)
    if received is None:
        return result("INCOMPLETE", ["received-unknown", *notes], standby)
    if sent is not None:
        return result("NOT_RECEIVED", ["receiver-behind-sent", *notes], standby)
    return result("NOT_RECEIVED", ["sent-unknown", *notes], standby)


def _serial_classification(found):
    at = found["at"]
    return {"class": found["class"], "basis": list(found["basis"]),
            "at": None if at is None else _stamp(at)}


def build_record(context, writer, standby, *, recorded_at=None):
    """Build one record from the read context and the two samples, refusing unknown content."""
    _require(isinstance(context, dict), "context must be a dict")
    request = context.get("request")
    _require(isinstance(request, str) and REQUEST.fullmatch(request), "request must be a request identifier")
    _require(context.get("side") == "read", "a timeout record describes the read side")
    _require(context.get("phase") == "wait", "a timeout of the reference client ends the wait phase")
    _choice(context.get("outcome"), OUTCOMES, "outcome", optional=False)
    _choice(context.get("phase_result"), PHASE_RESULTS, "phase result", optional=False)
    generation = context.get("authority_generation")
    _require(isinstance(generation, str) and HEX16.fullmatch(generation), "authority generation must be 16 hex")

    node = context.get("node")
    _require(isinstance(node, dict) and set(node) == {"endpoint", "system", "database", "backend_pid",
                                                      "backend_start", "in_recovery"}, "node has unknown fields")
    _require(isinstance(node["endpoint"], str) and LABEL.fullmatch(node["endpoint"]), "node endpoint label")
    _require(type(node["in_recovery"]) is bool, "node in_recovery must be a boolean")
    node_out = dict(endpoint=node["endpoint"], system=str(_int(node["system"], 1, MAX_LSN, "system identifier")),
                    database=_int(node["database"], 1, MAX_OID, "database oid"),
                    backend_pid=_int(node["backend_pid"], 1, MAX_OID, "backend pid"),
                    backend_start=_stamp(node["backend_start"]), in_recovery=node["in_recovery"])

    target = context.get("target")
    _require(isinstance(target, dict) and set(target) == {"kind", "lsn", "timeline", "token_sha256"},
             "target has unknown fields")
    kind = _choice(target["kind"], TARGET_KINDS, "target kind", optional=False)
    digest = target["token_sha256"]
    if kind == "exact":
        _require(isinstance(digest, str) and HEX16.fullmatch(digest), "an exact target needs a token fingerprint")
    else:
        _require(digest is None, "a numeric target has no token")
    timeline = target["timeline"]
    target_out = dict(kind=kind, lsn=_lsn(_int(target["lsn"], 1, MAX_LSN, "target lsn"), "target lsn"),
                      timeline=None if timeline is None else _int(timeline, 1, MAX_OID, "target timeline"),
                      token_sha256=digest)

    replay = context.get("replay")
    replay_out = None
    if replay is not None:
        _require(isinstance(replay, dict) and set(replay) == {"completed", "started"}, "replay has unknown fields")
        replay_out = {}
        for name in ("completed", "started"):
            pair = replay[name]
            _require(isinstance(pair, dict) and set(pair) == {"lsn", "timeline"}, "replay pair has unknown fields")
            replay_out[name] = dict(lsn=_lsn(pair["lsn"], "replay lsn"),
                                    timeline=_int(pair["timeline"], 0, MAX_OID, "replay timeline"))

    samples = []
    if writer is not None:
        samples.append(_writer_sample(writer))
    if standby is not None:
        samples.append(_standby_sample(standby))
    found = classify(target["lsn"], writer, standby, node, target["timeline"])
    return dict(schema=SCHEMA, version=VERSION, kind=KIND, request=request, side="read",
                phase=context["phase"], outcome=context["outcome"], phase_result=context["phase_result"],
                started_at=_stamp(context.get("started_at")), ended_at=_stamp(context.get("ended_at")),
                recorded_at=_stamp(recorded_at or datetime.now(timezone.utc)), node=node_out,
                authority_generation=generation, target=target_out, replay=replay_out, samples=samples,
                classification=_serial_classification(found), non_atomic=True)


def _internal_sample(sample):
    """Turn a serialised sample back into the integer form that classify() reads."""
    out = dict(sample)
    for name in ("flush_lsn", "receive_lsn", "written_lsn", "flushed_lsn", "replay_lsn"):
        if out.get(name) is not None:
            out[name] = parse_lsn(out[name])
    if out.get("walsender"):
        out["walsender"] = {name: (parse_lsn(item) if name != "state" and item is not None else item)
                            for name, item in out["walsender"].items()}
    if out.get("identity"):
        out["identity"] = dict(out["identity"], system=int(out["identity"]["system"]))
    out["ended_at"] = _parse_stamp(out.get("ended_at"))
    return out


def reclassify(rec):
    """Classify a serialised record again from its own samples."""
    samples = {sample["node"]: _internal_sample(sample) for sample in rec["samples"]}
    node = dict(rec["node"], system=int(rec["node"]["system"]))
    found = classify(parse_lsn(rec["target"]["lsn"]), samples.get("writer"), samples.get("standby"), node,
                     rec["target"]["timeline"])
    return _serial_classification(found)


def validate_record(rec):
    """Problems of a serialised record: schema, fields and the recomputed class."""
    if not isinstance(rec, dict):
        return ["record is not an object"]
    problems = []
    if (rec.get("schema"), rec.get("version"), rec.get("kind")) != (SCHEMA, VERSION, KIND):
        problems.append("unknown schema or version")
    for name in RECORD_FIELDS:
        if name not in rec:
            problems.append(f"missing field {name}")
    for name in sorted(set(rec) - set(RECORD_FIELDS)):
        problems.append(f"unknown field {name}")
    if problems:
        return problems
    try:
        again = reclassify(rec)
    except (KeyError, TypeError, ValueError) as error:
        return [f"record cannot be classified again: {error}"]
    if again != rec["classification"]:
        problems.append(f"classification differs from the recomputed class {again['class']}")
    if rec["non_atomic"] is not True:
        problems.append("non_atomic must be true")
    return problems


def dumps(rec):
    return json.dumps(rec, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def scan_forbidden(rec, values):
    """The given values (token, payloads, hosts, addresses) that appear in the serialised record."""
    text = dumps(rec)
    return [value for value in values if value and value in text]


class JsonLinesSink:
    """Append each record as one JSON line to a text stream."""

    def __init__(self, stream):
        self.stream = stream
        self._lock = threading.Lock()

    def write(self, rec):
        line = dumps(rec) + "\n"
        with self._lock:
            self.stream.write(line)
            self.stream.flush()


class MemorySink:
    """Keep the records in memory, as the laboratory driver does."""

    def __init__(self):
        self.records = []
        self._lock = threading.Lock()

    def write(self, rec):
        copy = json.loads(dumps(rec))
        with self._lock:
            self.records.append(copy)
