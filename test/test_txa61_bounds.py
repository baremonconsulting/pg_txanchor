"""TXA-61: the bounds of one request.  One deadline, one watchdog thread per client, the
connections that a client opens to a target, and the counters of a client.  These tests
need no server and no driver."""

import math
import pathlib
import sys
import threading
import time
import unittest
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))
import cycle_counters  # noqa: E402
import request_bounds as bounds  # noqa: E402

# Short enough for a quick suite, long enough for a loaded CI host.
SHORT = 0.15
SLACK = 1.5


class Clock:
    def __init__(self, now=100.0):
        self.now = now

    def __call__(self):
        return self.now


class DeadlineTests(unittest.TestCase):
    def test_remaining_and_expiry_follow_the_clock(self):
        clock = Clock()
        deadline = bounds.Deadline(5, clock=clock)
        self.assertEqual((105.0, 5.0, False), (deadline.at, deadline.remaining(), deadline.expired()))
        clock.now = 105.5
        self.assertEqual((0.0, True), (deadline.remaining(), deadline.expired()))
        self.assertAlmostEqual(0.5, deadline.remaining(1.0))

    def test_a_budget_is_a_positive_finite_number_of_seconds(self):
        for budget in (0.25, 1, bounds.MAX_BUDGET_S):
            bounds.Deadline(budget)
        for budget in (0, -1, bounds.MAX_BUDGET_S + 0.5, float("inf"), float("nan"), True, "5", None):
            with self.subTest(budget=budget), self.assertRaises(ValueError):
                bounds.Deadline(budget)

    def test_a_wait_leaves_the_reserve_and_is_never_longer_than_asked(self):
        clock = Clock()
        deadline = bounds.Deadline(5, clock=clock)
        self.assertEqual(4000, bounds.wait_budget(deadline, 1.0, 60000))
        self.assertEqual(250, bounds.wait_budget(deadline, 1.0, 250))
        clock.now = 104 - 1 / 512
        self.assertEqual(1, bounds.wait_budget(deadline, 1.0, 60000))
        clock.now = 103.9995
        self.assertIsNone(bounds.wait_budget(deadline, 1.0, 60000), "less than the smallest wait is no wait")
        clock.now = 110
        self.assertIsNone(bounds.wait_budget(deadline, 0.0, 60000))


class WatchdogTests(unittest.TestCase):
    def setUp(self):
        self.watchdog = bounds.Watchdog(linger_s=SHORT, grace_s=2 * SHORT)
        self.addCleanup(self.watchdog.close, 5)

    def asleep(self, watchdog):
        """Wait until the thread sleeps towards its next action."""
        limit = time.monotonic() + SLACK
        while watchdog._wake_at is None and time.monotonic() < limit:
            time.sleep(0.001)
        self.assertIsNotNone(watchdog._wake_at)

    def long_ago(self, deadline):
        """Move a deadline into the past, its grace included, and let the thread go once through all that
        it watches."""
        fired = threading.Event()
        with self.watchdog._condition:
            deadline.at -= 3600
            self.watchdog._condition.notify_all()
        with self.watchdog.watch(bounds.Deadline(0.01), expire=fired.set):
            self.assertTrue(fired.wait(SLACK))

    def test_an_operation_that_ends_in_time_is_left_alone(self):
        deadline, calls = bounds.Deadline(60), []
        with self.watchdog.watch(deadline, expire=lambda: calls.append("expire"),
                                 abandon=lambda: calls.append("abandon")) as watched:
            self.asleep(self.watchdog)
        self.long_ago(deadline)
        self.assertEqual(([], False, False), (calls, watched.expired, watched.abandoned))

    def test_expiry_at_the_deadline_and_abandonment_after_the_grace(self):
        calls = []
        start = time.monotonic()
        abandoned = threading.Event()

        def record(name):
            calls.append((name, time.monotonic() - start, threading.current_thread()))
            if name == "abandon":
                abandoned.set()

        with self.watchdog.watch(bounds.Deadline(SHORT), expire=lambda: record("expire"),
                                 abandon=lambda: record("abandon")) as watched:
            self.assertTrue(abandoned.wait(3 * SHORT + SLACK))
        self.assertEqual(["expire", "abandon"], [name for name, _, _ in calls])
        self.assertGreaterEqual(calls[0][1], SHORT)
        self.assertGreaterEqual(calls[1][1], 3 * SHORT)
        self.assertTrue(watched.expired and watched.abandoned)
        self.assertIsNot(threading.current_thread(), calls[0][2])

    def test_no_action_runs_after_the_operation_has_left(self):
        # The operation leaves while its expiry action runs: leaving waits for the action,
        # and the later abandonment never comes.
        deadline, entered, calls = bounds.Deadline(0.01), threading.Event(), []
        self.watchdog._grace = 30

        def expire():
            entered.set()
            time.sleep(SHORT)
            calls.append("expired")

        with self.watchdog.watch(deadline, expire=expire, abandon=lambda: calls.append("abandon")):
            self.assertTrue(entered.wait(SLACK))
        self.assertEqual(["expired"], calls)
        self.long_ago(deadline)
        self.assertEqual(["expired"], calls)

    def test_one_thread_serves_every_operation(self):
        threads, expired, gate = set(), [], threading.Barrier(9)

        def operation(index):
            served = threading.Event()

            def expire():
                threads.add(threading.current_thread())
                expired.append(index)
                served.set()

            with self.watchdog.watch(bounds.Deadline(SHORT + index / 100), expire=expire):
                gate.wait(5)
                self.assertTrue(served.wait(5))

        workers = [threading.Thread(target=operation, args=(index,)) for index in range(8)]
        for worker in workers:
            worker.start()
        gate.wait(5)
        for worker in workers:
            worker.join(10)
        self.assertEqual((1, list(range(8))), (len(threads), sorted(expired)))

    def test_an_earlier_deadline_wakes_the_thread(self):
        fired, watchdog = threading.Event(), bounds.Watchdog(linger_s=60)
        self.addCleanup(watchdog.close, 5)
        with watchdog.watch(bounds.Deadline(60)):
            time.sleep(SHORT)  # the thread sleeps towards the late deadline
            start = time.monotonic()
            with watchdog.watch(bounds.Deadline(SHORT), expire=fired.set):
                self.assertTrue(fired.wait(SLACK))
            self.assertLess(time.monotonic() - start, SLACK)

    def test_the_thread_ends_without_work_and_starts_again(self):
        with self.watchdog.watch(bounds.Deadline(60)):
            first = self.watchdog.thread()
        self.assertIsNotNone(first)
        first.join(SHORT + SLACK)
        self.assertFalse(first.is_alive())
        self.assertIsNone(self.watchdog.thread())
        fired = threading.Event()
        with self.watchdog.watch(bounds.Deadline(0.01), expire=fired.set):
            self.assertTrue(fired.wait(SLACK))

    def test_an_operation_without_a_deadline_to_serve_does_not_wake_the_thread(self):
        """A wake-up for each operation would cost every request a switch between two threads."""
        with self.watchdog.watch(bounds.Deadline(60)):
            self.asleep(self.watchdog)
        with mock.patch.object(self.watchdog._condition, "notify_all") as wake:
            for _ in range(3):
                with self.watchdog.watch(bounds.Deadline(60)):
                    pass
        wake.assert_not_called()

    def test_a_failing_action_does_not_end_the_thread(self):
        fired = threading.Event()
        with self.watchdog.watch(bounds.Deadline(0.01), expire=lambda: 1 / 0, abandon=fired.set):
            self.assertTrue(fired.wait(2 * SHORT + SLACK))

    def test_an_abandoned_operation_costs_no_busy_loop(self):
        fired = threading.Event()
        with self.watchdog.watch(bounds.Deadline(0.01), abandon=fired.set):
            self.assertTrue(fired.wait(2 * SHORT + SLACK))
            thread = self.watchdog.thread()
            if thread is not None:
                thread.join(SHORT + SLACK)
                self.assertFalse(thread.is_alive(), "nothing is left to do for the abandoned operation")

    def test_close_refuses_new_operations_and_serves_the_running_one(self):
        fired = threading.Event()
        with self.watchdog.watch(bounds.Deadline(3 * SHORT), expire=fired.set):
            closing = threading.Thread(target=self.watchdog.close, args=(5,))
            closing.start()
            time.sleep(SHORT / 2)
            with self.assertRaises(RuntimeError):
                with self.watchdog.watch(bounds.Deadline(1)):
                    pass
            self.assertTrue(fired.wait(3 * SHORT + SLACK))
        closing.join(SLACK)
        self.assertFalse(closing.is_alive())
        self.assertIsNone(self.watchdog.thread())

    def test_an_idle_client_closes_at_once(self):
        """The thread stays for the next operation; it does not make close() wait for that."""
        watchdog = bounds.Watchdog(linger_s=60)
        with watchdog.watch(bounds.Deadline(60)):
            self.asleep(watchdog)
        self.assertTrue(watchdog.close(SLACK))
        self.assertIsNone(watchdog.thread())

    def test_the_last_operation_to_leave_ends_a_closed_client_at_once(self):
        """The thread sleeps towards a deadline that is far away; it does not make close() wait for it."""
        watchdog, leave, closed = bounds.Watchdog(linger_s=60), threading.Event(), []

        def operation():
            with watchdog.watch(bounds.Deadline(60)):
                leave.wait(10)

        worker = threading.Thread(target=operation)
        worker.start()
        closing = threading.Thread(target=lambda: closed.append(watchdog.close(10)))
        closing.start()
        time.sleep(SHORT)
        self.assertEqual([], closed)
        start = time.monotonic()
        leave.set()
        closing.join(10)
        worker.join(10)
        self.assertEqual([True], closed)
        self.assertLess(time.monotonic() - start, SLACK)

    def test_a_thread_that_was_ended_from_outside_is_replaced(self):
        fired = threading.Event()
        with self.watchdog.watch(bounds.Deadline(0.01), expire=sys.exit):
            first = self.watchdog.thread()
            first.join(SLACK)
        self.assertFalse(first.is_alive())
        self.assertIs(first, self.watchdog.thread())
        with self.watchdog.watch(bounds.Deadline(0.01), expire=fired.set):
            self.assertTrue(fired.wait(SLACK))

    def test_an_operation_without_a_thread_to_end_it_does_not_start(self):
        with mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("no thread")):
            with self.assertRaises(bounds.NotWatched):
                with self.watchdog.watch(bounds.Deadline(1)):
                    self.fail("nothing would end this operation")
        self.assertEqual(0, self.watchdog.watched())
        with self.watchdog.watch(bounds.Deadline(1)):
            self.assertTrue(self.watchdog.thread().is_alive())

    def test_a_client_is_not_carried_over_a_fork(self):
        with mock.patch.object(bounds.os, "getpid", return_value=-1), self.assertRaises(RuntimeError):
            with self.watchdog.watch(bounds.Deadline(1)):
                pass

    def test_a_fork_inside_an_operation_waits_for_no_lock(self):
        """In the forked process another thread may have held the lock, and nobody there releases it."""
        manager = self.watchdog.watch(bounds.Deadline(60))
        manager.__enter__()
        self.addCleanup(self.watchdog._operations.clear)
        with self.watchdog._condition, mock.patch.object(bounds.os, "getpid", return_value=-1):
            leaving = threading.Thread(target=manager.__exit__, args=(None, None, None), daemon=True)
            leaving.start()
            leaving.join(SLACK)
            self.assertFalse(leaving.is_alive())

    def test_expiry_abandonment_and_failed_actions_are_counted(self):
        counters, done = cycle_counters.CycleCounters(), threading.Event()
        watchdog = bounds.Watchdog(grace_s=0.01, linger_s=SHORT, counters=counters)
        self.addCleanup(watchdog.close, 5)
        with watchdog.watch(bounds.Deadline(0.01), abandon=done.set):
            self.assertTrue(done.wait(SLACK))
        done.clear()
        with watchdog.watch(bounds.Deadline(0.01), expire=lambda: 1 / 0, abandon=done.set):
            self.assertTrue(done.wait(SLACK))
        self.assertEqual({("deadline", "expired"): 1, ("deadline", "abandoned"): 2, ("deadline", "action_failed"): 1},
                         counters.snapshot())

    def test_many_quick_operations_leave_nothing_behind(self):
        for _ in range(2000):
            with self.watchdog.watch(bounds.Deadline(60), expire=lambda: None):
                pass
        self.assertEqual(0, self.watchdog.watched())


class ConnectionBoundTests(unittest.TestCase):
    def test_sessions_leave_the_places_kept_for_cancels(self):
        bound, places = bounds.ConnectionBound(4, kept_for_cancel=1), [bounds.Place("reader") for _ in range(4)]
        self.assertEqual([True, True, True, False], [bound.take(place) for place in places])
        self.assertTrue(bound.take(bounds.Place("reader"), cancel=True))
        self.assertFalse(bound.take(bounds.Place("reader"), cancel=True), "the bound holds for cancels as well")
        self.assertTrue(bound.take(bounds.Place("writer")), "every target has its own count")
        self.assertEqual((4, 1), (bound.open("reader"), bound.open("writer")))
        places[0].gone = True
        self.assertFalse(bound.take(bounds.Place("reader")), "the freed place is the one kept for a cancel")
        places[1].gone = True
        self.assertTrue(bound.take(bounds.Place("reader")))

    def test_a_place_frees_only_itself(self):
        """However often it is given back."""
        bound, places = bounds.ConnectionBound(4), [bounds.Place("reader") for _ in range(2)]
        self.assertEqual([True, True], [bound.take(place) for place in places])
        for _ in range(3):
            places[0].gone = True
            self.assertEqual(1, bound.open("reader"))
        self.assertTrue(bound.take(bounds.Place("reader")))
        self.assertFalse(bound.take(bounds.Place("reader")))

    def test_the_bound_is_finite_and_leaves_room_for_a_session(self):
        for limit, kept in ((0, 0), (2, 2), (1, 1), (None, 1), (math.inf, 1), (True, 0), (4, -1), (4, True)):
            with self.subTest(limit=limit, kept=kept), self.assertRaises(ValueError):
                bounds.ConnectionBound(limit, kept_for_cancel=kept)


class CancelTests(unittest.TestCase):
    def setUp(self):
        self.bound = bounds.ConnectionBound(2, kept_for_cancel=1)
        self.counters = cycle_counters.CycleCounters()
        self.cancels = bounds.Cancels(self.bound, self.counters)

    def test_a_cancel_runs_in_its_own_thread_and_gives_its_place_back(self):
        started, release, threads = threading.Event(), threading.Event(), []

        def send():
            threads.append(threading.current_thread())
            started.set()
            release.wait(5)

        self.assertTrue(self.cancels.start("writer", send))
        self.assertTrue(started.wait(SLACK))
        self.assertEqual((1, 1), (self.bound.open("writer"), self.cancels.running()))
        self.assertIsNot(threading.current_thread(), threads[0])
        release.set()
        self.assertTrue(self.cancels.join(SLACK))
        self.assertEqual((0, 0), (self.bound.open("writer"), self.cancels.running()))

    def test_without_a_free_place_the_cancel_is_skipped_and_counted(self):
        self.assertTrue(all(self.bound.take(bounds.Place("writer"), cancel=True) for _ in range(2)))
        self.assertFalse(self.cancels.start("writer", lambda: self.fail("a cancel without a place")))
        self.assertEqual({("deadline", "cancel_skipped"): 1}, self.counters.snapshot())

    def test_a_failing_cancel_is_quiet_and_gives_its_place_back(self):
        self.cancels.start("writer", lambda: 1 / 0)
        self.assertTrue(self.cancels.join(SLACK))
        self.assertEqual(0, self.bound.open("writer"))

    def test_a_cancel_whose_thread_does_not_start_is_no_cancel(self):
        """The caller counts it as a failed action; its place is free again."""
        with mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("no thread")):
            with self.assertRaises(RuntimeError):
                self.cancels.start("writer", lambda: self.fail("a cancel without a thread"))
        self.assertEqual((0, 0), (self.bound.open("writer"), self.cancels.running()))

    def test_joining_is_bounded(self):
        release = threading.Event()
        self.addCleanup(release.set)
        self.cancels.start("writer", lambda: release.wait(10))
        start = time.monotonic()
        self.assertFalse(self.cancels.join(SHORT))
        self.assertLess(time.monotonic() - start, SLACK)


class CounterTests(unittest.TestCase):
    def test_counts_by_name_and_labels(self):
        counters = cycle_counters.CycleCounters()
        counters.add("outcome", "read", "TIMEOUT", None)
        counters.add("outcome", "read", "TIMEOUT", None)
        counters.add("outcome", "read", "UNSUPPORTED", "RESULT_LIMIT")
        self.assertEqual({("outcome", "read", "TIMEOUT", None): 2,
                          ("outcome", "read", "UNSUPPORTED", "RESULT_LIMIT"): 1}, counters.snapshot())

    def test_a_label_is_a_word_and_never_a_value_of_a_request(self):
        counters = cycle_counters.CycleCounters()
        for label in ("request-1", "/tmp/x", "a b", 7, "x" * 65):
            with self.subTest(label=label), self.assertRaises(ValueError):
                counters.add("outcome", label)

    def test_concurrent_additions_are_all_counted(self):
        counters = cycle_counters.CycleCounters()
        threads = [threading.Thread(target=lambda: [counters.add("n") for _ in range(2000)]) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual({("n",): 8000}, counters.snapshot())


if __name__ == "__main__":
    unittest.main()
