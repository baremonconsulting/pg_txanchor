"""A bounded admission gate for protected reads, as an application would put in front of
the reference client (TXA-27, scenario O2).

At most `limit` requests hold a slot at a time, and at most `queue_limit` wait for one in
first-in, first-out order.  A request that finds every slot taken and the queue full is
rejected at once.  A waiting request gives up at its deadline, so the time it spends in
the queue counts towards its total budget.  A released slot passes straight to the
oldest waiter; a newcomer never overtakes it.  `limit=None` admits every request and
only counts them: the laboratory's control without a gate.

Every change of the counts is appended to `events` under the gate's lock, with the
monotonic time, so that the occupancy and the queue length can be replayed exactly.
With `record=False` nothing is kept and `events` is None.  Since TXA-57 the reference
client holds such a gate for its own reader sessions (DirectClient read_limit).
"""

import threading
import time
from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True)
class Admission:
    status: str  # "admitted", "rejected" or "expired"
    queued_s: float


class _Ticket:
    __slots__ = ("name", "granted", "ready")

    def __init__(self, name):
        self.name = name
        self.granted = False
        self.ready = threading.Event()


class AdmissionGate:
    def __init__(self, *, limit, queue_limit, clock=time.monotonic, record=True):
        if limit is not None and (type(limit) is not int or limit < 1):
            raise ValueError("limit must be a positive integer or None")
        if type(queue_limit) is not int or queue_limit < 0 or (limit is None and queue_limit):
            raise ValueError("queue_limit must be a non-negative integer, and 0 without a limit")
        self.limit = limit
        self.queue_limit = queue_limit
        self._clock = clock
        self._lock = threading.Lock()
        self._changed = threading.Condition(self._lock)
        self._active = 0
        self._queue = deque()
        self.events = [] if record else None

    def _log(self, event, name, **details):
        if self.events is not None:
            self.events.append(dict(t=self._clock(), event=event, request=name,
                                    active=self._active, queued=len(self._queue), **details))
        self._changed.notify_all()

    def state(self):
        with self._lock:
            return self._active, len(self._queue)

    def wait_until(self, predicate, timeout):
        """For tests: wait until predicate(active, queued) holds."""
        with self._changed:
            return self._changed.wait_for(lambda: predicate(self._active, len(self._queue)), timeout)

    def enter(self, deadline, name):
        """Take a slot, waiting in the queue until `deadline` (monotonic seconds) at most."""
        start = self._clock()
        with self._lock:
            if self.limit is None or (self._active < self.limit and not self._queue):
                self._active += 1
                self._log("admit", name)
                return Admission("admitted", 0.0)
            if len(self._queue) >= self.queue_limit:
                self._log("reject", name)
                return Admission("rejected", 0.0)
            if deadline <= start:
                self._log("late", name)
                return Admission("expired", 0.0)
            ticket = _Ticket(name)
            self._queue.append(ticket)
            self._log("enqueue", name)
        ticket.ready.wait(max(0.0, deadline - self._clock()))
        with self._lock:
            if ticket.granted:
                return Admission("admitted", self._clock() - start)
            self._queue.remove(ticket)
            self._log("expire", name)
            return Admission("expired", self._clock() - start)

    def leave(self, name):
        """Release the slot of an admitted request; the oldest waiter takes it over."""
        with self._lock:
            if self._active < 1:
                raise RuntimeError(f"{name} left the gate without a slot")
            if self._queue:
                ticket = self._queue.popleft()
                ticket.granted = True
                ticket.ready.set()
                self._log("handoff", ticket.name, released=name)
            else:
                self._active -= 1
                self._log("leave", name)
