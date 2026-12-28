"""Retain typed runtime observations without publishing fixture data."""

import json
import re
import subprocess
import threading
import time
from collections import deque
from datetime import datetime, timezone

from audit_lineage import READ_OUTCOMES
from record_verification import MISMATCH, PRIVILEGE_UNKNOWN, VERIFIED, WAL_UNKNOWN


PHASES = {
    "policy": ("pre_snapshot", "transaction_open", "snapshot", "before_release"),
    "backend": ("pre_snapshot", "transaction_open", "snapshot", "before_release", "waiting"),
    "promotion": ("waiting", "wait_finished", "transaction_open", "snapshot", "before_release"),
    "replay": ("preliminary", "waiting", "waiting"),
    "timeout": ("waiting", "waiting", "waiting"),
}
STEPS = {
    "setup", "fixture-ready", "load-setup", "load-start", "load-capture",
    "load-drain", "load-wal", "load-replay", "load-read", "load-verified",
    "fault-prepare", "fault-token", "fault-read", "wait-witness", "fault-inject",
    "promotion-request", "promotion-trigger", "promotion-complete",
    "fault-verify", "fault-revalidate", "fault-complete", "cleanup",
    "issuing_lineage", "before_history", "replay", "preliminary", "wait_started", "wait_finished",
    "pre_snapshot", "transaction_open", "snapshot", "before_release",
    "read_error", "internal_error",
}
OUTCOMES = READ_OUTCOMES | {
    "EXACT", VERIFIED, WAL_UNKNOWN, PRIVILEGE_UNKNOWN, MISMATCH,
    "COVERED", "COMMITTED_NO_TOKEN", "COMMIT_UNKNOWN", "WRITE_FAILED", "UNRECOGNIZED",
}
CATEGORIES = {"INVARIANT", "MISSING_EVIDENCE", "INFRASTRUCTURE", "TIMEOUT", "UNCLASSIFIED"}
WAIT_STATUSES = {"success", "timeout", "not in recovery", "UNRECOGNIZED"}
WITNESSES = {"not_required", "pending", "observed", "missing"}
DEADLINES = {"fixture", "process-exit", "active-wait", "worker", "promotion"}
TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")
EVENT_LIMIT = 48
TRIAL_COUNT = sum(len(phases) for phases in PHASES.values())


class RuntimeInvariantError(RuntimeError):
    """The runtime observations contradict a required result."""


class RuntimeInfrastructureError(RuntimeError):
    """A workload driver or required test facility failed."""


class RuntimePromotionEvidenceMissing(RuntimeError):
    """The planned promotion was not proved complete during the WAIT."""


def check_invariant(condition, message):
    if not condition:
        raise RuntimeInvariantError(message)


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def typed(value, allowed):
    return value if isinstance(value, str) and value in allowed else "UNRECOGNIZED"


def missing_evidence(error):
    return (isinstance(error, RuntimePromotionEvidenceMissing) or
            (isinstance(error, RuntimeError) and str(error).startswith("BLOCKED:")))


def missed_wait_fault(state):
    """A safe timeout without the required fault cannot qualify that trial."""
    return (state["witness"] == "missing" and not state["fault_observed"] and
            state["expected"] in {"SATISFIED", "TOPOLOGY_CHANGED"} and
            state["observed"] == "TIMEOUT" and state["wait_status"] == "timeout" and
            state["receipt_released"] is False)


def missed_promotion_window(state):
    """A safe timeout alone does not establish a completed promotion fault."""
    return (state["fault"] == "promotion" and state["fault_phase"] == "waiting" and
            state["witness"] == "observed" and state.get("promotion_requested") is True and
            state.get("promotion_completion_before_deadline") is not True and
            state["expected"] == "TOPOLOGY_CHANGED" and state["observed"] == "TIMEOUT" and
            state["wait_status"] == "timeout" and state["receipt_released"] is False and
            state["receipt_matches"] is True)


def classification(error, state):
    expected, observed = state["expected"], state["observed"]
    missing_wal = expected == VERIFIED and observed in {WAL_UNKNOWN, PRIVILEGE_UNKNOWN}
    safe_missed_fault = (missed_wait_fault(state) or
                         (isinstance(error, RuntimePromotionEvidenceMissing) and
                          missed_promotion_window(state)))
    wrong_outcome = expected is not None and observed is not None and expected != observed and not missing_wal
    wrong_receipt = state["receipt_matches"] is False
    if isinstance(error, RuntimeInvariantError) or (not safe_missed_fault and (wrong_outcome or wrong_receipt)):
        return "INVARIANT", "FAIL"
    if missing_evidence(error):
        return "MISSING_EVIDENCE", "BLOCKED"
    if isinstance(error, (RuntimeInfrastructureError, FileNotFoundError, PermissionError)):
        return "INFRASTRUCTURE", "FAIL"
    if isinstance(error, (TimeoutError, subprocess.TimeoutExpired)):
        return "TIMEOUT", "FAIL"
    return "UNCLASSIFIED", "FAIL"


class RuntimeProgress:
    """A small, bounded record of the current case and its actual events."""

    def __init__(self, seed):
        self.seed = seed
        self.source_hash = None
        self.started_at = now()
        self.start = time.monotonic_ns()
        self.lock = threading.Lock()
        self.completed_faults = 0
        self.begin("setup")

    def begin(self, case, trial=None):
        with self.lock:
            trial = trial or {}
            self.state = {
                "case": case, "trial_seed": trial.get("seed"), "fault": trial.get("fault"),
                "fault_phase": trial.get("phase"), "isolation": trial.get("isolation"),
                "stage": case if case in {"setup", "cleanup"} else (
                    "fault-prepare" if trial else "load-setup"),
                "last_verified_stage": None, "read_index": None,
                "expected": None, "observed": None, "receipt_matches": None,
                "receipt_released": None,
                "preliminary": None,
                "wait_ms": None, "wait_status": None, "witness": "not_required",
                "fault_observed": False, "deadline_ms": None, "deadline_source": None,
                "promotion_requested": None, "promotion_trigger_observed": None,
                "promotion_completion_observed": None, "promotion_completion_before_deadline": None,
                "wait_start_elapsed_ms": None, "promotion_completion_elapsed_ms": None,
                "process_exit_code": None,
            }
            self.case_start = time.monotonic_ns()
            self.events = deque(maxlen=EVENT_LIMIT)
            self.read_key = None

    def mark(self, stage, *, verified=False, **fields):
        with self.lock:
            self.state.update(fields, stage=stage)
            if verified:
                self.state["last_verified_stage"] = stage
            self.events.append({"step": stage, "elapsed_ms": (time.monotonic_ns() - self.start) // 1_000_000})

    def read(self, case, request, stage, expected):
        # Only the key for selecting the private receipt record stays here.
        with self.lock:
            self.read_key = (case, request)
        self.mark(stage, expected=expected, observed=None, receipt_matches=None, receipt_released=None)

    def read_observation(self, path):
        if self.read_key is None:
            return
        try:
            with path.open(encoding="utf-8") as stream:
                rows = [json.loads(line) for line in stream]
            rows = [row for row in rows if (row["case"], row["request"]) == self.read_key]
            if len(rows) == 1 and rows[0]["expected"] == self.state["expected"]:
                row = rows[0]
                self.state["observed"] = typed(row["outcome"], OUTCOMES)
                self.state["receipt_matches"] = row["receipt"] == row["expected_receipt"]
                self.state["receipt_released"] = row["receipt"] is not None
        except (OSError, ValueError, KeyError, TypeError):
            # The original failure and the already observed events survive
            # missing or damaged diagnostic evidence.
            pass

    def failure(self, error, reads):
        with self.lock:
            self.read_observation(reads)
            category, result = classification(error, self.state)
            end = time.monotonic_ns()
            return dict(self.state, schema=1, seed=self.seed,
                        source_manifest_sha256=self.source_hash, result=result, category=category,
                        started_at=self.started_at, finished_at=now(),
                        elapsed_ms=(end - self.start) // 1_000_000,
                        case_elapsed_ms=(end - self.case_start) // 1_000_000,
                        completed_faults=self.completed_faults, events=list(self.events),
                        cleanup="pending")


def public_failure_summary(record, seed, source_hash):
    """Validate all fields at the publication boundary, including event data."""
    def require(condition):
        if not condition:
            raise ValueError("invalid runtime failure summary")

    def integer(value, low, high):
        return type(value) is int and low <= value <= high

    def choice(value, allowed, *, optional=False):
        return (value is None and optional) or (isinstance(value, str) and value in allowed)

    require(isinstance(record, dict))
    require(type(record.get("schema")) is int and record["schema"] == 1)
    require(integer(record.get("seed"), seed, seed))
    require(source_hash is not None and record.get("source_manifest_sha256") == source_hash)
    enums = {
        "result": ({"FAIL", "BLOCKED"}, False), "category": (CATEGORIES, False),
        "stage": (STEPS, False), "last_verified_stage": (STEPS, True),
        "expected": (OUTCOMES, True), "observed": (OUTCOMES, True),
        "preliminary": (OUTCOMES, True),
        "wait_status": (WAIT_STATUSES, True), "witness": (WITNESSES, False),
        "fault": (PHASES, True), "fault_phase": ({p for phases in PHASES.values() for p in phases}, True),
        "isolation": ({"read committed", "repeatable read"}, True),
        "deadline_source": (DEADLINES, True), "cleanup": ({"pending", "complete", "failed", "not_started"}, False),
    }
    for key, (allowed, optional) in enums.items():
        require(key in record and choice(record[key], allowed, optional=optional))
    integers = {
        "trial_seed": (seed, seed + TRIAL_COUNT - 1, True),
        "read_index": (0, 63, True), "wait_ms": (1, 15000, True),
        "deadline_ms": (1, 45000, True), "completed_faults": (0, TRIAL_COUNT, False),
        "process_exit_code": (-255, 255, True),
        "elapsed_ms": (0, 2**53 - 1, False), "case_elapsed_ms": (0, 2**53 - 1, False),
    }
    for key, (low, high, optional) in integers.items():
        require(key in record and ((optional and record[key] is None) or integer(record[key], low, high)))
    for key in ("started_at", "finished_at"):
        require(isinstance(record.get(key), str) and TIMESTAMP.fullmatch(record[key]))
    require(type(record.get("fault_observed")) is bool)
    for key in ("receipt_matches", "receipt_released"):
        require(key in record and (record[key] is None or type(record[key]) is bool))
    fault = record["fault"]
    if fault is None:
        require(record["case"] in {"setup", "runtime-load", "cleanup"} and
                record["trial_seed"] is None and record["fault_phase"] is None)
    else:
        require(record["trial_seed"] is not None and record["fault_phase"] in PHASES[fault] and
                record["case"] == f"runtime-{record['trial_seed']}-{fault}")
    require(record["result"] != "BLOCKED" or
            (record["category"] == "MISSING_EVIDENCE" and record["cleanup"] != "failed"))
    require(record["case_elapsed_ms"] <= record["elapsed_ms"])
    promotion_booleans = {"promotion_requested", "promotion_trigger_observed", "promotion_completion_observed",
                          "promotion_completion_before_deadline"}
    promotion_times = {"wait_start_elapsed_ms", "promotion_completion_elapsed_ms"}
    promotion_fields = promotion_booleans | promotion_times
    # Older retained schema-1 reports have no separate promotion observations.
    if promotion_fields.intersection(record):
        require(promotion_fields.issubset(record))
        for key in promotion_booleans:
            require(record[key] is None or type(record[key]) is bool)
        for key in promotion_times:
            require(record[key] is None or integer(record[key], 0, record["elapsed_ms"]))
        if fault != "promotion" or record["fault_phase"] != "waiting":
            require(all(record[key] is None for key in promotion_fields))
        else:
            requested = record["promotion_requested"] is True
            completed = record["promotion_completion_observed"] is True
            timely = record["promotion_completion_before_deadline"]
            start = record["wait_start_elapsed_ms"]
            end = record["promotion_completion_elapsed_ms"]
            require(completed == (end is not None) == (timely is not None))
            if requested:
                require(start is not None and record["witness"] == "observed")
            if record["promotion_trigger_observed"] is True or completed:
                require(requested)
            if record["fault_observed"]:
                require(requested and completed)
            if completed:
                require(start is not None and record["wait_ms"] is not None and start <= end)
                deadline = start + record["wait_ms"]
                # The public elapsed times are rounded down to milliseconds.
                require(end <= deadline if timely else end >= deadline)
    events = record.get("events")
    require(isinstance(events, list) and len(events) <= EVENT_LIMIT)
    previous = -1
    for event in events:
        require(isinstance(event, dict) and set(event) == {"step", "elapsed_ms"})
        require(choice(event["step"], STEPS) and integer(event["elapsed_ms"], previous, record["elapsed_ms"]))
        previous = event["elapsed_ms"]
    keys = set(enums) | set(integers) | {
        "schema", "seed", "source_manifest_sha256", "case", "started_at", "finished_at",
        "fault_observed", "receipt_matches", "receipt_released", "events",
    }
    keys |= promotion_fields.intersection(record)
    return {key: record[key] for key in keys}
