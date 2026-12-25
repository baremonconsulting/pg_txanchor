"""TXA-28, scenario O3: how the laboratory driver induces a target the writer has not
flushed.  Stand-in connections record the statements; no server is needed."""

import unittest

from test_txa28_timeout_diagnostics import load

cases, lineage = load("direct_timeout_cases", "lineage")


class Connection:
    """Answers the driver's statements in order and logs them, shared by name."""

    def __init__(self, name, log, answers):
        self.name, self.log, self.answers = name, log, answers

    def cursor(self):
        return Cursor(self)


class Cursor:
    def __init__(self, connection):
        self.connection, self.description, self.rowcount, self.rows = connection, None, 1, []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.connection.log.append((self.connection.name, sql))
        for prefix, answer in self.connection.answers:
            if sql.startswith(prefix):
                self.description, self.rows = [("value",)], [(answer(),)]
                return
        self.description, self.rows = None, []

    def fetchall(self):
        return self.rows


def driver(inserted, flushed):
    """A driver whose writer reports the given insert and flush positions in turn."""
    log, inserted, flushed = [], iter(inserted), iter(flushed)
    lab = cases.O3.__new__(cases.O3)
    lab.asynchronous = Connection("asynchronous", log,
                                  [("SELECT pg_catalog.pg_current_wal_insert_lsn()", lambda: next(inserted))])
    lab.watch = Connection("watch", log, [("SELECT pg_catalog.pg_current_wal_flush_lsn()", lambda: next(flushed))])
    return lab, log


class NotFlushedTests(unittest.TestCase):
    def test_a_checkpoint_precedes_each_attempt(self):
        # A checkpoint in progress flushes the WAL when it completes, which would end the
        # case early; the driver finishes one before each pair of asynchronous commits.
        lab, log = driver(["0/100", "0/200", "0/300", "0/400"], ["0/100", "0/200", "0/300", "0/380"])
        target, attempts = lab.induce_not_flushed()
        self.assertEqual((lineage.parse_lsn("0/400"), 2), (target, attempts))
        statements = [(name, sql.split()[0]) for name, sql in log
                      if not sql.startswith("SELECT pg_catalog.pg_current_wal_")]
        self.assertEqual([("watch", "CHECKPOINT"), ("asynchronous", "INSERT"), ("asynchronous", "INSERT")] * 2,
                         statements)

    def test_a_target_flushed_at_once_three_times_is_blocked(self):
        lab, log = driver([f"0/{n}00" for n in range(1, 7)], [f"0/{n}00" for n in range(1, 7)])
        with self.assertRaisesRegex(RuntimeError, "BLOCKED"):
            lab.induce_not_flushed()
        self.assertEqual(3, sum(1 for _, sql in log if sql == "CHECKPOINT"))


if __name__ == "__main__":
    unittest.main()
