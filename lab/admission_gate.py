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

An exception from outside, such as one from a signal handler, can end a request at any
place, also while it gives its slot back.  So the request only marks its ticket as `gone`,
and that mark alone frees what the ticket had.  Everything else follows from the tickets:
whoever comes to the gate next completes what an exception left half done, and a request
that waits comes by itself every LOOK_S seconds.

Every change of the counts is appended to `events` under the gate's lock, with the
monotonic time of the decision, so that the occupancy, the queue length and the time left
to each request can be replayed exactly.  With `record=False` nothing is kept and `events`
is None.  Since TXA-57 the reference client holds such a gate for its own reader sessions
(DirectClient read_limit).
"""

import threading
import time
from dataclasses import dataclass

# How often a request that waits looks by itself.  Every look goes through all requests at the gate, so the cost grows
# with the square of their number.  It does not show with the 24 that the reference client allows by default.
LOOK_S = 1.0


@dataclass(frozen=True)
class Admission:
    # "admitted"; "rejected": every slot and every place in the queue is taken; "expired": the time of the
    # request ended in the queue; "late": it had none left when it arrived, so it never queued.
    status: str
    queued_s: float


class Ticket:
    """One request at the gate.  The request sets `gone` when it has ended, however it ended.  That is one store,
    which no exception can split."""

    __slots__ = ("name", "deadline", "status", "gone", "wake")

    def __init__(self, name, deadline):
        self.name, self.deadline = name, deadline
        # It waits as long as it has no status.
        self.status, self.gone = None, False
        # Taken until the gate has decided.  An Event has a lock inside, which an interrupted thread can keep.
        self.wake = threading.Lock()
        self.wake.acquire()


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
        # Who holds a slot or waits for one, in the order of arrival.
        self._tickets = []
        self.events = [] if record else None

    def state(self):
        """How many slots are taken and how many requests wait, as the gate has noted it.  A request that ended a moment
        ago counts until somebody comes to the gate."""
        with self._lock:
            return self._counts()

    def wait_until(self, predicate, timeout):
        """For tests: wait until predicate(active, queued) holds."""
        with self._changed:
            return self._changed.wait_for(lambda: predicate(*self._counts()), timeout)

    def admit(self, ticket):
        """Take a slot for a ticket, waiting in the queue until its deadline (monotonic seconds) at most.

        Whoever made the ticket marks it as gone at the end of the request and calls settle(), also when an
        exception ended this call: the ticket may have its slot already."""
        arrived = self._clock()
        with self._lock:
            waits = self._arrive(ticket)
        if not waits:
            return Admission(ticket.status, 0.0)
        while ticket.status is None:
            # The wait can end too early.  The time of the request ends when the clock of the gate says so.
            if not ticket.wake.acquire(timeout=max(0.0, min(LOOK_S, ticket.deadline - self._clock()))):
                self.settle()
        return Admission(ticket.status, self._clock() - arrived)

    def settle(self):
        """Bring the gate up to date, for example when a ticket is gone."""
        with self._lock:
            self._look(self._clock())

    def enter(self, deadline, name):
        """Take a slot like admit(), for a caller that gives it back by name with leave().  An exception right
        after the return, before the caller has noted it, would keep the slot."""
        ticket = Ticket(name, deadline)
        try:
            return self.admit(ticket)
        except BaseException:
            ticket.gone = True
            self.settle()
            raise

    def leave(self, name):
        """Release the slot of a request that came with enter()."""
        with self._lock:
            ticket = next((ticket for ticket in self._tickets
                           if ticket.name == name and ticket.status == "admitted"), None)
            if ticket is None:
                raise RuntimeError(f"{name} left the gate without a slot")
            ticket.gone = True
            self._look(self._clock())

    # The rest runs under the lock.

    def _counts(self):
        """How many slots are taken, and how many requests wait."""
        active = sum(ticket.status == "admitted" for ticket in self._tickets)
        return active, len(self._tickets) - active

    def _log(self, event, name, now, **details):
        if self.events is not None:
            active, queued = self._counts()
            self.events.append(dict(t=now, event=event, request=name, active=active, queued=queued, **details))
        self._changed.notify_all()

    def _arrive(self, ticket):
        """Decide about a new request, or let it wait.  Returns whether it waits."""
        now = self._clock()
        # Afterwards nobody waits while a slot is free.
        self._look(now)
        active, queued = self._counts()
        if ticket.deadline <= now:
            ticket.status, event = "late", "late"
        elif self.limit is None or active < self.limit:
            ticket.status, event = "admitted", "admit"
            self._tickets.append(ticket)
        elif queued >= self.queue_limit:
            ticket.status, event = "rejected", "reject"
        else:
            event = "enqueue"
            self._tickets.append(ticket)
        self._log(event, ticket.name, now)
        return event == "enqueue"

    def _look(self, now):
        """Take out who is gone or has no time left, and pass the free slots on, both in the order of arrival.

        Every step can come again: what an exception interrupts here is done by the next look."""
        for ticket in tuple(self._tickets):
            if ticket.status == "admitted":
                continue
            if ticket.gone:
                self._tickets.remove(ticket)
                self._log("withdraw", ticket.name, now)
            elif ticket.deadline <= now:
                ticket.status = "expired"
                self._tickets.remove(ticket)
                self._log("expire", ticket.name, now)
                ticket.wake.release()
        for ticket in tuple(self._tickets):
            if ticket.status == "admitted" and ticket.gone:
                self._tickets.remove(ticket)
                if not self._pass_on(now, released=ticket.name):
                    self._log("leave", ticket.name, now)
        while self._pass_on(now):
            pass

    def _pass_on(self, now, **details):
        """Give a free slot to the oldest request that waits.  Returns False when there is no slot or nobody waits."""
        active, queued = self._counts()
        if not queued or active >= self.limit:
            return False
        ticket = next(ticket for ticket in self._tickets if ticket.status is None)
        # No exception comes between these two, and no later look would wake the request.
        ticket.status = "admitted"
        ticket.wake.release()
        self._log("handoff", ticket.name, now, **details)
        return True
