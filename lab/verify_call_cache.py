"""TXA-52 C1: the paths of the API call check through its remembered results.

A disposable writer with pg_txanchor.  Connection A asks for the DEBUG2 lines
of the call check, and connection B changes the catalogue between A's steps.
Each statement of A must give the result it gives today and the lines that
name its path: the remembered result used in a settled connection, a result
stored after the full check, the full check without remembered results in a
transaction that has an XID or holds a lock on pg_depend from another
statement, and the remembered results forgotten after an invalidation message,
both through the message counter and through the pg_proc callback.  The
callback forgets without a line of its own: it runs inside the processing of
invalidation messages, where a report could service an interrupt.  So a pg_proc
change shows as no line at BEGIN and a stored result at the next call, without
the line of the message counter, which finds nothing left to forget.

While B holds pg_depend in ACCESS EXCLUSIVE mode, today's check waits for the
lock until lock_timeout and fails with SQLSTATE 55P03; with a remembered result
the transaction completes without the catalogue (Z3).  With --expect base, no
statement may give a line of the remembered results and the lock must give
55P03: the other half of the pair, recorded on the code before the change.
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path

import psycopg2

from capture_oracle import Evidence, query, require, settle_catalogs, value
from lineage_lab import Fixture
from verify_lineage import check_loopback_ports

LINE = re.compile(r"^DEBUG:  pg_txanchor call check: (.*)$")
EVENTS = (
    (re.compile(r"^function (\d+) from remembered result$"), "used"),
    (re.compile(r"^function (\d+) checked and remembered$"), "stored"),
    (re.compile(r"^function (\d+) checked without remembered results$"), "bypassed"),
    (re.compile(r"^function (\d+) checked, not remembered after an invalidation$"), "unstored"),
    (re.compile(r"^forgot remembered results$"), "forgot"),
)
EXACT = "TXA1:v2:exact:"


def event(line):
    for pattern, name in EVENTS:
        match = pattern.match(line)
        if match:
            return (name, int(match.group(1))) if match.groups() else (name, None)
    raise RuntimeError(f"unknown call check line: {line}")


class Session:
    def __init__(self, conn, evidence, functions):
        self.conn = conn
        self.evidence = evidence
        self.functions = functions
        conn.notices = []
        query(conn, "SET client_min_messages = debug2")

    def run(self, step, sql, *params):
        """One statement of A: its result or SQLSTATE and the events of the
        call check, with function OIDs replaced by their signatures."""
        del self.conn.notices[:]
        try:
            rows = query(self.conn, sql, *params)
            outcome = rows[0][0] if isinstance(rows, list) and rows else None
        except psycopg2.Error as error:
            outcome = f"ERROR {error.pgcode}"
        lines = [match.group(1) for match in map(LINE.match, (notice.rstrip("\n") for notice in
                                                               self.conn.notices)) if match]
        events = []
        for name, function in map(event, lines):
            events.append(name if function is None else
                          f"{name} {self.functions.get(function, function)}")
        self.evidence.save("statements", dict(step=step, sql=sql, params=params,
                                              outcome=outcome, events=events))
        return outcome, events


def only(events, *allowed):
    return bool(events) and all(entry.split(" ")[0] in allowed for entry in events)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--expect", choices=("candidate", "base"), default="candidate")
    args = parser.parse_args()
    require(args.root.is_absolute(), "run root must be a fresh absolute path")
    check_loopback_ports(args.port, 1)
    args.root.mkdir()
    evidence = Evidence(args.root)
    fixture = Fixture(args.root, evidence, args.port)
    candidate = args.expect == "candidate"
    try:
        pg_config = Path(os.environ["PG_CONFIG"]).resolve(strict=True)
        pkglibdir = Path(subprocess.check_output([pg_config, "--pkglibdir"], text=True).strip())
        evidence.save("build", dict(
            expect=args.expect,
            version=subprocess.check_output([fixture.programs.bin / "postgres", "--version"],
                                            text=True).strip(),
            postgres_sha256=hashlib.sha256((fixture.programs.bin / "postgres").read_bytes()).hexdigest(),
            extension_sha256=hashlib.sha256((pkglibdir / "pg_txanchor.so").read_bytes()).hexdigest(),
            configure=subprocess.check_output([pg_config, "--configure"], text=True).strip()))
        writer = fixture.init_writer("writer")
        with writer.connection() as conn:
            query(conn, "CREATE TABLE txa_cc(id integer PRIMARY KEY, v text)")
            settle_catalogs(conn)
            functions = {oid: signature for oid, signature in query(conn, """
                SELECT p.oid::integer, p.oid::regprocedure::text
                FROM pg_catalog.pg_proc p
                WHERE p.pronamespace = 'txanchor'::regnamespace""")}

        with writer.connection() as a_conn, writer.connection() as b:
            a = Session(a_conn, evidence, functions)
            key = iter(range(1, 1000))

            def capture(step, request):
                """BEGIN, arm, one INSERT, COMMIT and take: the events of arm and take."""
                a.run(step, "BEGIN")
                armed, arm_events = a.run(step, "SELECT txanchor.arm(%s)", request)
                if armed == "ARMED":
                    a.run(step, "INSERT INTO txa_cc VALUES (%s, %s)", next(key), request)
                a.run(step, "COMMIT")
                taken, take_events = a.run(step, "SELECT txanchor.take_commit_token(%s)", request)
                return armed, arm_events, taken, take_events

            def none_or(events, *allowed):
                return only(events, *allowed) if candidate else events == []

            # The library is loaded outside a block; arm refuses a load inside one.
            value(a_conn, "SELECT txanchor.probe_version()")

            armed, arm_events, taken, take_events = capture("first", "cc-first")
            require(armed == "ARMED" and taken.startswith(EXACT), f"first: {armed} {taken}")
            require(none_or(arm_events, "stored", "used") and
                    (not candidate or "stored txanchor.arm(text)" in arm_events),
                    f"first: arm events {arm_events}")
            require(none_or(take_events, "stored", "used") and
                    (not candidate or "stored txanchor.take_commit_token(text)" in take_events),
                    f"first: take events {take_events}")

            armed, arm_events, taken, take_events = capture("settled", "cc-settled")
            require(armed == "ARMED" and taken.startswith(EXACT), f"settled: {armed} {taken}")
            require(none_or(arm_events, "used") and none_or(take_events, "used"),
                    f"settled: events {arm_events} {take_events}")

            # An XID before arm: the full check, nothing used or stored.
            a.run("xid", "BEGIN")
            a.run("xid", "SELECT pg_catalog.pg_current_xact_id()")
            armed, events = a.run("xid", "SELECT txanchor.arm(%s)", "cc-xid")
            require(armed.startswith("UNSUPPORTED:"), f"xid: arm returned {armed}")
            require(none_or(events, "bypassed"), f"xid: events {events}")
            a.run("xid", "ROLLBACK")

            # pg_depend locked by another statement of the transaction.
            a.run("depend", "BEGIN ISOLATION LEVEL REPEATABLE READ")
            a.run("depend", "SELECT count(*) FROM pg_catalog.pg_depend")
            armed, events = a.run("depend", "SELECT txanchor.arm(%s)", "cc-depend")
            require(none_or(events, "bypassed"), f"depend: events {events}")
            a.run("depend", "ROLLBACK")
            if armed == "ARMED":
                a.run("depend", "SELECT txanchor.take_commit_token(%s)", "cc-depend")

            # An invalidation that touches no pg_proc row: the counter forgets.
            query(b, "CREATE TEMPORARY TABLE txa_cc_temporary(id integer)")
            query(b, "DROP TABLE txa_cc_temporary")
            armed, arm_events, taken, take_events = capture("counter", "cc-counter")
            require(armed == "ARMED" and taken.startswith(EXACT), f"counter: {armed} {taken}")
            require(not candidate or arm_events[:2] == ["forgot", "stored txanchor.arm(text)"],
                    f"counter: arm events {arm_events}")
            require(none_or(arm_events, "forgot", "stored", "used") and
                    none_or(take_events, "stored", "used"),
                    f"counter: events {arm_events} {take_events}")

            # A pg_proc row: the callback forgets, silently, while BEGIN accepts the
            # message; the next call stores, and the counter finds nothing to forget.
            query(b, "CREATE OR REPLACE FUNCTION public.txa_cc_function() RETURNS text "
                     "LANGUAGE sql AS 'SELECT 1::text'")
            begun, begin_events = a.run("callback", "BEGIN")
            require(begun is None and begin_events == [], f"callback: BEGIN events {begin_events}")
            armed, events = a.run("callback", "SELECT txanchor.arm(%s)", "cc-callback")
            require(armed == "ARMED", f"callback: arm returned {armed}")
            require(not candidate or (events[:1] == ["stored txanchor.arm(text)"] and
                                      "forgot" not in events),
                    f"callback: arm events {events}")
            require(none_or(events, "stored", "used"), f"callback: arm events {events}")
            a.run("callback", "INSERT INTO txa_cc VALUES (%s, 'cc-callback')", next(key))
            a.run("callback", "COMMIT")
            taken, events = a.run("callback", "SELECT txanchor.take_commit_token(%s)",
                                  "cc-callback")
            require(taken.startswith(EXACT) and none_or(events, "stored", "used"),
                    f"callback: take {taken} {events}")

            # Z3: another connection holds pg_depend.
            query(b, "BEGIN")
            query(b, "LOCK TABLE pg_catalog.pg_depend IN ACCESS EXCLUSIVE MODE")
            a.run("lock", "SET lock_timeout = '200ms'")
            a.run("lock", "BEGIN")
            armed, events = a.run("lock", "SELECT txanchor.arm(%s)", "cc-lock")
            if candidate:
                require(armed == "ARMED" and only(events, "used"), f"lock: arm {armed} {events}")
                a.run("lock", "INSERT INTO txa_cc VALUES (%s, 'cc-lock')", next(key))
                a.run("lock", "COMMIT")
                taken, events = a.run("lock", "SELECT txanchor.take_commit_token(%s)", "cc-lock")
                require(taken.startswith(EXACT) and only(events, "used"),
                        f"lock: take {taken} {events}")
            else:
                require(armed == "ERROR 55P03" and events == [], f"lock: arm {armed} {events}")
                a.run("lock", "ROLLBACK")
            query(b, "ROLLBACK")
            a.run("lock", "RESET lock_timeout")
            rows = value(a_conn, "SELECT count(*) FROM txa_cc")
    finally:
        fixture.close()
    result = dict(result="PASS", expect=args.expect, rows=rows)
    (args.root / "result.json").write_text(json.dumps(result, sort_keys=True) + "\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
