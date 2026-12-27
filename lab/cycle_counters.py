"""Counters of one client: how often each outcome, state, admission result, deadline action and
lease invalidation occurred.  They hold no request, user or row identifier and decide nothing."""

import re
import threading

LABEL = re.compile(r"[A-Za-z0-9_:]{1,64}")


class CycleCounters:
    def __init__(self):
        self._lock = threading.Lock()
        self._counts = {}

    def add(self, *labels):
        """Count one event under its labels, for example ("outcome", "read", "TIMEOUT", None)."""
        for label in labels:
            if label is not None and not (isinstance(label, str) and LABEL.fullmatch(label)):
                raise ValueError("a counter label is a word of the contract")
        with self._lock:
            self._counts[labels] = self._counts.get(labels, 0) + 1

    def snapshot(self):
        with self._lock:
            return dict(self._counts)
