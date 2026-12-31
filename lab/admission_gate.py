"""A bounded admission gate for protected reads, as an application would put in front of
the reference client (TXA-27, scenario O2).

At most `limit` requests hold a slot at a time, and at most `queue_limit` wait for one in
first-in, first-out order.  A request that finds every slot taken and the queue full is
rejected at once.  A waiting request gives up at its deadline, so the time it spends in
the queue counts towards its total budget.  A released slot passes straight to the
oldest waiter that still has time; a newcomer never overtakes it.  `limit=None` sets no
bound and only counts: the laboratory's control without a gate.

No request gets a slot at or after its deadline (TXA-69).  The gate looks at the clock
under its lock, once for each decision: when a request arrives, and when a slot passes on.
A request whose time ended in the queue counts as expired from that look on, also when its
thread has not run yet: it takes no slot and no place in the queue.  The hand-over is the
admission.  Who gets a slot in time and runs later keeps it, and looks at its own deadline.

Every change of the counts is appended to `events` under the gate's lock, with the
monotonic time of the decision, so that the occupancy, the queue length and the time left
to each request can be replayed exactly.  With `record=False` nothing is kept and `events`
is None.  Since TXA-57 the reference client holds such a gate for its own reader sessions
(DirectClient read_limit).
"""

import threading
import time
from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True)
class Admission:
    # "admitted"; "rejected": every slot and every place in the queue is taken; "expired": the time of the
    # request ended in the queue; "late": it had none left when it arrived, so it never queued.
    status: str
    queued_s: float


class _Ticket:
    """One request at the gate.  It waits as long as it has no status."""

    __slots__ = ("name", "deadline", "status", "ready")

    def __init__(self, name, deadline):
        self.name, self.deadline = name, deadline
        self.status = None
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
        # Who holds a slot, by name.
        self._holders = []
        self._queue = deque()
        self.events = [] if record else None

    def _log(self, event, name, now, **details):
        if self.events is not None:
            self.events.append(dict(t=now, event=event, request=name,
                                    active=len(self._holders), queued=len(self._queue), **details))
        self._changed.notify_all()

    def state(self):
        with self._lock:
            return len(self._holders), len(self._queue)

    def wait_until(self, predicate, timeout):
        """For tests: wait until predicate(active, queued) holds."""
        with self._changed:
            return self._changed.wait_for(lambda: predicate(len(self._holders), len(self._queue)), timeout)

    def enter(self, deadline, name):
        """Take a slot, waiting in the queue until `deadline` (monotonic seconds) at most.

        An exception that ends the wait from outside takes the request out of the gate as well: out of
        the queue, or off the slot that it was given at the same moment."""
        arrived, ticket = self._clock(), _Ticket(name, deadline)
        try:
            with self._lock:
                self._arrive(ticket)
            if ticket.status is not None:
                return Admission(ticket.status, 0.0)
            while ticket.status is None:
                ticket.ready.wait(max(0.0, deadline - self._clock()))
                with self._lock:
                    now = self._clock()
                    # A wait can end too early.  The time of the request ends when this clock says so.
                    if ticket.status is None and deadline <= now:
                        self._expire(ticket, now)
            return Admission(ticket.status, self._clock() - arrived)
        except BaseException:
            self._withdraw(ticket)
            raise

    def leave(self, name):
        """Release the slot of an admitted request; the oldest waiter that has time takes it over."""
        with self._lock:
            self._release(name)

    def _withdraw(self, ticket):
        """Nobody will come back for this ticket."""
        with self._lock:
            if ticket.status == "admitted":
                self._release(ticket.name)
            elif ticket in self._queue:
                self._queue.remove(ticket)
                self._log("withdraw", ticket.name, self._clock())

    # The rest runs under the lock.

    def _arrive(self, ticket):
        """Decide about a new request, or let it wait."""
        now = self._clock()
        self._expire_waiting(now)
        if ticket.deadline <= now:
            ticket.status = "late"
            self._log("late", ticket.name, now)
        elif self.limit is None or (len(self._holders) < self.limit and not self._queue):
            self._admit(ticket)
            self._log("admit", ticket.name, now)
        elif len(self._queue) >= self.queue_limit:
            ticket.status = "rejected"
            self._log("reject", ticket.name, now)
        else:
            self._queue.append(ticket)
            self._log("enqueue", ticket.name, now)

    def _admit(self, ticket):
        ticket.status = "admitted"
        self._holders.append(ticket.name)

    def _expire(self, ticket, now):
        ticket.status = "expired"
        self._queue.remove(ticket)
        ticket.ready.set()
        self._log("expire", ticket.name, now)

    def _expire_waiting(self, now):
        """Take everyone out of the queue whose time is over, in the order of arrival."""
        for ticket in [ticket for ticket in self._queue if ticket.deadline <= now]:
            self._expire(ticket, now)

    def _release(self, name):
        if name not in self._holders:
            raise RuntimeError(f"{name} left the gate without a slot")
        now = self._clock()
        self._expire_waiting(now)
        self._holders.remove(name)
        if self._queue:
            ticket = self._queue.popleft()
            self._admit(ticket)
            ticket.ready.set()
            self._log("handoff", ticket.name, now, released=name)
        else:
            self._log("leave", name, now)
