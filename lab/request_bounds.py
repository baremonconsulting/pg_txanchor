"""Bounds of a request that hold whatever the server does: one deadline, one watchdog thread per
client, a finite number of connections to each target, and cancel requests that end.

None of this belongs to the protected cycle.  The cycle decides; these bounds end what takes too long."""

import os
import threading
import time
from contextlib import contextmanager

MAX_BUDGET_S = 3600
HARD_GRACE_S = 1.0
LINGER_S = 1.0


class Deadline:
    """The end-to-end time budget of one logical request.

    The caller starts it when the request arrives and passes the same object to every session of the
    request, so that it covers the reader queue, connection setup, the write, COMMIT, delivery, the
    WAIT and the snapshot.  It counts on a monotonic clock."""

    def __init__(self, seconds, *, clock=time.monotonic):
        if type(seconds) not in (int, float) or not 0 < seconds <= MAX_BUDGET_S:
            raise ValueError(f"a budget is a positive number of seconds, at most {MAX_BUDGET_S}")
        self._clock = clock
        self.at = clock() + seconds

    def remaining(self, grace=0.0):
        """The seconds left until the deadline, or until `grace` seconds after it."""
        return max(0.0, self.at + grace - self._clock())

    def expired(self):
        return self._clock() >= self.at


def wait_budget(deadline, reserve_s, wait_ms):
    """Milliseconds that a WAIT may take: what the caller asked for, but the reserve for the
    statements after it stays.  None means that no time is left for a wait."""
    left_ms = int((deadline.remaining() - reserve_s) * 1000)
    return min(wait_ms, left_ms) if left_ms >= 1 else None


class NotWatched(RuntimeError):
    """The operation cannot start, because nothing would end it at its deadline."""


class Watched:
    """One running operation.  `expired` and `abandoned` say what the watchdog has done to it.  The operation sets
    `over` when it has ended; from then on the watchdog leaves it alone."""

    def __init__(self, deadline, expire, abandon):
        self.deadline = deadline
        self.expired = self.abandoned = self.over = False
        self._expire, self._abandon = expire, abandon

    def _serve(self, grace_s, counters):
        """Do what is due.  Return the seconds until the next action, None when nothing is left to do."""
        if not self.expired:
            left = self.deadline.remaining()
            if left > 0:
                return left
            self.expired = True
            self._act(self._expire, "expired", counters)
        if not self.abandoned:
            left = self.deadline.remaining(grace_s)
            if left > 0:
                return left
            self.abandoned = True
            self._act(self._abandon, "abandoned", counters)
        return None

    @staticmethod
    def _act(action, name, counters):
        try:
            if action is not None:
                action()
        except Exception:  # an action that fails must not leave the other operations unwatched
            name = "action_failed"
        if counters is not None:
            counters.add("deadline", name)


class Watchdog:
    """One thread that ends every operation of a client which outlives its deadline.

    At the deadline it runs the `expire` action of the operation, `grace_s` later its `abandon`
    action.  Actions must not block.  They run under the lock that an operation takes to leave, so
    none of them can hit a later operation.  An operation that an exception from outside stopped at
    the edge of its `with` statement leaves only when Python destroys that exception; until then the
    actions can hit a later operation of its session.  The thread starts with the first operation and
    ends by itself when there was none for a while."""

    def __init__(self, *, grace_s=HARD_GRACE_S, linger_s=LINGER_S, counters=None):
        # Every method takes the lock itself: the `with` of a condition is a function of its own, and an exception
        # at its end would leave the lock taken for good.
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self._operations = set()
        self._thread = None
        self._wake_at = None
        self._used = self._closed = False
        self._grace, self._linger, self._counters = grace_s, linger_s, counters
        self._process = os.getpid()

    @contextmanager
    def watch(self, deadline, *, expire=None, abandon=None):
        if os.getpid() != self._process:
            # Another thread may have held the lock at the fork, and nobody here would release it.
            raise NotWatched("a client does not outlive a fork")
        operation = Watched(deadline, expire, abandon)
        try:
            self._enter(operation)
            yield operation
        finally:
            # One store, which no exception can split.  An operation that is stopped before it can leave is
            # forgotten when the watchdog looks at it next.
            operation.over = True
            if os.getpid() == self._process:
                with self._lock:
                    self._operations.discard(operation)
                    if self._closed and not self._operations:
                        self._condition.notify_all()

    def _enter(self, operation):
        with self._lock:
            if self._closed:
                raise NotWatched("the client is closed")
            self._operations.add(operation)
            self._used = True
            if self._thread is None or not self._thread.is_alive():
                thread = threading.Thread(target=self._run, name="txanchor-watchdog", daemon=True)
                self._wake_at = None
                try:
                    thread.start()
                except RuntimeError as error:
                    raise NotWatched("the watchdog thread did not start") from error
                self._thread = thread
            elif self._wake_at is not None and time.monotonic() + operation.deadline.remaining() < self._wake_at:
                self._condition.notify_all()

    def _run(self):
        with self._lock:
            while True:
                self._operations = {operation for operation in self._operations if not operation.over}
                due = [left for left in (operation._serve(self._grace, self._counters)
                                         for operation in tuple(self._operations)) if left is not None]
                if not due:
                    # An operation that still runs has been abandoned and needs this thread no more.
                    if self._closed or not self._used:
                        break
                    self._used = False
                delay = min(due + [self._linger])
                self._wake_at = time.monotonic() + delay
                self._condition.wait(delay)
                self._wake_at = None
            self._thread = None

    def thread(self):
        with self._lock:
            return self._thread

    def watched(self):
        with self._lock:
            return sum(not operation.over for operation in self._operations)

    def close(self, timeout_s):
        """Refuse new operations, serve the running ones, and wait for the thread to end.
        Returns False when it still runs after `timeout_s`."""
        with self._lock:
            self._closed = True
            self._condition.notify_all()
            thread = self._thread
        if thread is not None:
            thread.join(timeout_s)
            return not thread.is_alive()
        return True


class Place:
    """One connection to a target, for the ConnectionBound.  Whoever opens it sets `gone` when it is closed.  That is
    one store, which no exception can split."""

    __slots__ = ("target", "gone")

    def __init__(self, target):
        self.target, self.gone = target, False


class ConnectionBound:
    """The most connections that a client has open to one target, cancel requests included.
    Sessions leave the last `kept_for_cancel` places free."""

    def __init__(self, limit, *, kept_for_cancel=2):
        if type(limit) is not int or type(kept_for_cancel) is not int or not 0 <= kept_for_cancel < limit:
            raise ValueError("the connection bound is a finite number that leaves room for a session")
        self.limit, self._kept = limit, kept_for_cancel
        self._lock = threading.Lock()
        self._places = []

    def take(self, place, *, cancel=False):
        """Count a connection until its place is gone.  Returns False when its target has no room for it."""
        with self._lock:
            self._places = [other for other in self._places if not other.gone]
            count = sum(other.target == place.target for other in self._places)
            if count >= (self.limit if cancel else self.limit - self._kept):
                return False
            self._places.append(place)
            return True

    def open(self, target):
        with self._lock:
            return sum(place.target == target and not place.gone for place in self._places)


class Cancels:
    """The cancel requests of one client.  Each runs in a thread of its own, holds a place in the
    connection bound and is joined when the client closes.  A cancel is only a request: when it
    fails or has no place, the operation still ends with its socket."""

    def __init__(self, bound, counters):
        self._bound, self._counters = bound, counters
        self._lock = threading.Lock()
        self._threads = set()

    def start(self, target, send):
        place = Place(target)
        if not self._bound.take(place, cancel=True):
            self._counters.add("deadline", "cancel_skipped")
            return False
        thread = threading.Thread(target=self._run, args=(place, send), name="txanchor-cancel", daemon=True)
        with self._lock:
            self._threads.add(thread)
        try:
            thread.start()
        except BaseException:
            self._leave(thread, place)
            raise
        return True

    def _run(self, place, send):
        try:
            send()
        except Exception:
            self._counters.add("deadline", "cancel_failed")
        finally:
            self._leave(threading.current_thread(), place)

    def _leave(self, thread, place):
        place.gone = True
        with self._lock:
            self._threads.discard(thread)

    def running(self):
        with self._lock:
            return len(self._threads)

    def join(self, timeout_s):
        """Wait for the running cancels, `timeout_s` in all.  Returns False when one still runs."""
        limit = time.monotonic() + timeout_s
        with self._lock:
            threads = tuple(self._threads)
        for thread in threads:
            thread.join(max(0.0, limit - time.monotonic()))
        return self.running() == 0
