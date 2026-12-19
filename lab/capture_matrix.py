"""G1-C1 concurrency and transaction eligibility cases."""

import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

from psycopg2 import sql

from capture_oracle import (
    EXACT, FLUSH_SQL, INSERT_SQL, LOW_XID, NO_TOKEN, Evidence, Lab, connect, lsn,
    main_lab, need_oracle, query, require, settle_catalogs, value, xid,
)


UNSUPPORTED = "UNAVAILABLE:UNSUPPORTED_EFFECT"
NO_WRITE = "UNAVAILABLE:NO_SUPPORTED_WRITE"
ABORTED = "UNAVAILABLE:ABORTED"
DURABILITY = "UNAVAILABLE:DURABILITY_UNPROVED"
MISMATCH = "UNAVAILABLE:REQUEST_MISMATCH"
LATE = "UNSUPPORTED:LATE_LOAD"
EXPLICIT = "UNSUPPORTED:EXPLICIT_TOP_LEVEL_TRANSACTION_REQUIRED"


def bulk(lab, workers, per_worker, report=False):
    """G1-C1, or with report TXA-44 T27: the same sample with report delivery."""
    case = "T27-report" if report else "G1-C1"
    require(workers >= 32 and workers * per_worker >= 10000, f"{case} sample below minimum")
    barrier = threading.Barrier(workers, timeout=60)
    positive = lab.positive_report if report else lab.positive

    def work(i):
        with lab.connect(f"txa2-client-{i:02d}") as conn, lab.connect() as observer:
            lab.warm(conn)
            if report:
                lab.negotiate(conn)
            barrier.wait()
            return [
                positive(conn, observer, case, f"b-{i:03d}-{j:05d}",
                         savepoints=j % 2, payload="concurrent logged INSERT")
                for j in range(per_worker)
            ]

    with lab.connect() as control:
        start = value(control, INSERT_SQL)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            groups = list(pool.map(work, range(workers)))
        attempts = [a for group in groups for a in group]
        end = value(control, FLUSH_SQL)
        require(len({a.pid for a in attempts}) == workers, "physical session count mismatch")
        require(len({a.request for a in attempts}) == len(attempts), "duplicate request")
        require(len({a.top for a in attempts}) == len(attempts) and
                all(a.top is not None for a in attempts), "missing or duplicate full XID")
        if report:
            # Each backend numbers its report arms one by one from its own start.
            for group in groups:
                numbers = [int(a.arm[len("ARMED:"):]) for a in group]
                require(numbers == list(range(numbers[0], numbers[0] + len(numbers))),
                        f"sequence numbers of backend {group[0].pid} are not consecutive")
            require(len({int(group[0].arm[len("ARMED:"):]) for group in groups}) == workers,
                    "two backends started at the same sequence number")
        lab.verify(control, attempts, start, end)

    lab.evidence.status(case, expected=workers * per_worker, verified=len(attempts),
                        sessions=workers, with_savepoint=workers * (per_worker // 2),
                        scan_start=start, scan_end=end)


def concurrency_and_tx(lab):
    with lab.connect() as writer, lab.connect() as other, lab.connect() as oracle:
        lab.warm(writer)
        lab.warm(other)
        start = value(oracle, INSERT_SQL)
        a = lab.attempt(writer, "T01/T02", "single")
        lab.begin(writer, a)
        lab.write(writer, a)
        a.top = xid(writer)
        query(writer, "COMMIT")

        # Complete B's commit and its retrieval while A keeps its result pending.
        b = lab.positive(other, oracle, "T02", "intervening")
        require(value(other, "SELECT txanchor.take_commit_token(%s)", a.request) == NO_TOKEN,
                "another physical backend returned A's token")
        lab.take(writer, oracle, a)

        no_xid_start = value(oracle, INSERT_SQL)
        after_earlier = lab.attempt(writer, "T03c", "no-wal-after-exact", NO_WRITE, False, None)
        lab.begin(writer, after_earlier)
        query(writer, "COMMIT")
        no_wal_end = value(oracle, INSERT_SQL)
        lab.take(writer, oracle, after_earlier)
        require(value(writer, "SELECT txanchor.take_commit_token(%s)", a.request) == NO_TOKEN,
                "earlier consumed exact token reissued")

        read_only = lab.attempt(writer, "T03-read-only", "read-only", UNSUPPORTED, False, None)
        lab.begin(writer, read_only, "BEGIN READ ONLY")
        require(value(writer, "SELECT 42") == 42, "read-only control did not execute")
        read_only.top = xid(writer)
        require(read_only.top is None, "read-only case assigned an XID")
        query(writer, "COMMIT")
        lab.take(writer, oracle, read_only)

        empty = lab.attempt(writer, "T03-empty", "empty", NO_WRITE, False, None)
        lab.begin(writer, empty)
        query(writer, "COMMIT")
        no_xid_end = value(oracle, INSERT_SQL)
        lab.take(writer, oracle, empty)

        aborted = lab.attempt(writer, "T03-rollback", "rollback", ABORTED, False, "ABORT")
        lab.begin(writer, aborted)
        lab.write(writer, aborted)
        aborted.top = xid(writer)
        query(writer, "ROLLBACK")
        lab.take(writer, oracle, aborted)

        saved = lab.positive(writer, oracle, "T04", "nested", savepoints=2)
        rolled = lab.attempt(writer, "T04-rolled-back-write", "nested-abort",
                             "UNAVAILABLE:SUBXACT_ABORT", False)
        lab.begin(writer, rolled)
        query(writer, "SAVEPOINT outer_savepoint")
        query(writer, "SAVEPOINT inner_savepoint")
        lab.write(writer, rolled)
        rolled.top = xid(writer)
        query(writer, "ROLLBACK TO SAVEPOINT outer_savepoint")
        query(writer, "RELEASE SAVEPOINT outer_savepoint")
        query(writer, "COMMIT")
        lab.take(writer, oracle, rolled)

        survives = lab.attempt(writer, "T04-surviving-write-after-subabort", "subabort-survives",
                               "UNAVAILABLE:SUBXACT_ABORT", True)
        lab.begin(writer, survives)
        lab.write(writer, survives)
        survives.top = xid(writer)
        query(writer, "SAVEPOINT s")
        query(writer, "ROLLBACK TO SAVEPOINT s")
        query(writer, "RELEASE SAVEPOINT s")
        query(writer, "COMMIT")
        lab.take(writer, oracle, survives)

        wal = lab.verify(oracle, [a, b, after_earlier, read_only, empty, aborted, saved, rolled,
                                  survives], start, value(oracle, FLUSH_SQL))
        by_xid = {r[2]: r for r in wal if r[4] == "COMMIT"}
        a_end, b_end = (by_xid[p.top & LOW_XID][1] for p in (a, b))
        require(lsn(a_end) < lsn(b_end) <= lsn(a.flush), "T02 did not place B before A retrieval")
        require("subxacts:" in by_xid[saved.top & LOW_XID][6],
                "nested positive has no children in decoded top COMMIT")
        require(lsn(no_xid_start) == lsn(no_wal_end), "no-WAL case advanced the insert pointer")
        require(not any(lsn(no_xid_start) <= lsn(r[0]) < lsn(no_xid_end)
                        for r in by_xid.values()), "no-XID fixtures generated a COMMIT")
        lab.evidence.status("T01/T02", writer=a.pid, intervening_writer=b.pid,
                            writer_end=a_end, intervening_end=b_end, writer_flush=a.flush)
        lab.evidence.status("T03/T03c", excluded=4, no_xid_start=no_xid_start,
                            no_xid_end=no_xid_end, no_wal_end=no_wal_end, commit_records=0)
        lab.evidence.status("T04", exact=1, excluded=2)


def hot_prune(lab):
    with lab.connect() as writer, lab.connect() as oracle:
        lab.warm(writer)
        table = sql.Identifier("hot_" + lab.run_id.replace("-", "_").replace(".", "_"))
        query(writer, sql.SQL("""CREATE TABLE {} (id int PRIMARY KEY, v int, pad text)
                                 WITH (fillfactor=50, autovacuum_enabled=false)""").format(table))
        query(writer, sql.SQL("INSERT INTO {} SELECT g, 0, repeat('x', 100) "
                              "FROM generate_series(1, 2000) g").format(table))
        query(writer, sql.SQL("VACUUM {}").format(table))
        query(writer, sql.SQL("UPDATE {} SET v = v + 1").format(table))
        query(writer, "CHECKPOINT")
        filenode = value(writer, "SELECT pg_relation_filenode(%s)", table.as_string(writer))
        a = lab.attempt(writer, "T03b", "hot-prune", UNSUPPORTED, False, None)
        start = value(oracle, INSERT_SQL)
        lab.begin(writer, a)
        before_xid = xid(writer)
        affected = query(writer, sql.SQL("UPDATE {} SET v = v + 1 WHERE v = -1").format(table))
        a.top = xid(writer)
        end_of_update = value(oracle, INSERT_SQL)
        query(writer, "COMMIT")
        end_of_commit = value(oracle, INSERT_SQL)
        lab.take(writer, oracle, a)
        query(oracle, "CHECKPOINT")
        require(before_xid is None and a.top is None and affected == 0,
                f"T03b precondition failed: XIDs {before_xid}, {a.top}; rows {affected}")

        def prove(wal):
            prunes = [r for r in wal if r[3:5] == ("Heap2", "PRUNE_ON_ACCESS") and
                      f"/{filenode} " in (r[7] or "") and
                      lsn(start) <= lsn(r[0]) < lsn(end_of_update)]
            commits = [r for r in wal if r[3:5] == ("Transaction", "COMMIT") and
                       lsn(start) <= lsn(r[0]) < lsn(end_of_commit)]
            lab.evidence.save("hot-prune", dict(start=start, update_end=end_of_update,
                              commit_end=end_of_commit, xid_before=before_xid, xid_after=a.top,
                              rows=affected, filenode=filenode, prunes=prunes, commits=commits))
            need_oracle(prunes and not commits,
                        f"T03b missing independent prune-only interval (prunes={len(prunes)})")
            lab.evidence.status("T03b", prune_records=len(prunes), commit_records=0)

        lab.verify(oracle, [a], start, value(oracle, FLUSH_SQL), prove)


def excluded_writes(lab):
    with lab.connect() as writer, lab.connect() as oracle:
        lab.warm(writer)
        query(writer, "CREATE TEMP TABLE txa2_temp(data text)")
        logged = sql.Identifier("logged_" + lab.run_id.replace("-", "_").replace(".", "_"))
        query(writer, sql.SQL("CREATE TABLE {}(op text PRIMARY KEY)").format(logged))
        unlogged = sql.Identifier("unlogged_" + lab.run_id.replace("-", "_").replace(".", "_"))
        query(writer, sql.SQL("CREATE UNLOGGED TABLE {}(data text)").format(unlogged))
        insert_unlogged = sql.SQL("INSERT INTO {} VALUES ('excluded')").format(unlogged)
        start = value(oracle, INSERT_SQL)
        attempts = []

        implicit = lab.attempt(writer, "T05-implicit", "implicit", NO_TOKEN, False)
        implicit.arm = value(writer, "SELECT txanchor.arm(%s)", implicit.request)
        lab.check_step(implicit, implicit.arm, EXPLICIT)
        implicit.top = int(value(writer, sql.SQL("INSERT INTO {} VALUES (%s) RETURNING "
                                                 "pg_current_xact_id_if_assigned()").format(logged),
                                 implicit.operation))
        lab.take(writer, oracle, implicit)
        attempts.append(implicit)

        for suffix, statement, mixed in (
            ("temp", "INSERT INTO txa2_temp VALUES ('excluded')", False),
            ("unlogged", insert_unlogged, False),
            ("mixed-unlogged", insert_unlogged, True),
            ("mixed-temp", "INSERT INTO txa2_temp VALUES ('mixed')", True),
        ):
            a = lab.attempt(writer, "T05c", suffix, UNSUPPORTED, mixed)
            lab.begin(writer, a)
            query(writer, "SET LOCAL synchronous_commit = on")
            if mixed:
                lab.write(writer, a)
            require(query(writer, statement) == 1, f"{suffix} did not write the excluded row")
            a.top = xid(writer)
            require(a.top is not None, f"{suffix} did not assign a top-level XID")
            query(writer, "COMMIT")
            lab.take(writer, oracle, a)
            attempts.append(a)

        query(writer, "CREATE EXTENSION IF NOT EXISTS postgres_fdw")
        role = value(writer, "SELECT current_user")
        server = sql.Identifier("loop_" + lab.run_id.replace("-", "_").replace(".", "_"))
        query(writer, sql.SQL("CREATE SERVER {} FOREIGN DATA WRAPPER postgres_fdw "
                              "OPTIONS (host '127.0.0.1', port %s, dbname %s)").format(server),
              str(lab.port), lab.database)
        query(writer, sql.SQL("CREATE USER MAPPING FOR CURRENT_USER SERVER {} OPTIONS (user %s)")
              .format(server), role)
        query(writer, sql.SQL("CREATE FOREIGN TABLE txa2_remote(op text) SERVER {} "
                              "OPTIONS (schema_name 'public', table_name %s)").format(server),
              logged.string)
        foreign = lab.attempt(writer, "T05c-foreign-mixed", "mixed-foreign", UNSUPPORTED)
        lab.begin(writer, foreign)
        lab.write(writer, foreign)
        require(query(writer, "INSERT INTO txa2_remote VALUES (%s)", foreign.operation) == 1,
                "foreign fixture did not write")
        foreign.top = xid(writer)
        query(writer, "COMMIT")
        lab.take(writer, oracle, foreign)
        require(value(oracle, sql.SQL("SELECT op FROM {} WHERE op=%s").format(logged),
                      foreign.operation) == foreign.operation, "foreign fixture row did not commit")
        attempts.append(foreign)
        query(writer, "DROP FOREIGN TABLE txa2_remote")

        trigger_func = sql.Identifier("txa2_trigger_" + lab.run_id.replace("-", "_").replace(".", "_"))
        query(writer, sql.SQL("CREATE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql "
                              "AS $$ BEGIN RETURN NEW; END $$").format(trigger_func))
        query(writer, sql.SQL("CREATE TRIGGER txa2_receipt_trigger BEFORE INSERT ON "
                              "txanchor.capture_receipts FOR EACH ROW EXECUTE FUNCTION {}()")
              .format(trigger_func))
        trigger = lab.attempt(writer, "T05-capture-table-trigger", "receipt-trigger",
                              UNSUPPORTED, False, None)
        lab.begin(writer, trigger)
        lab.write(writer, trigger, expect="UNAVAILABLE:CAPTURE_TABLE_INELIGIBLE")
        trigger.top = xid(writer)
        require(trigger.top is None, "ineligible table forced a top XID")
        query(writer, "COMMIT")
        lab.take(writer, oracle, trigger)
        attempts.append(trigger)
        query(writer, "DROP TRIGGER txa2_receipt_trigger ON txanchor.capture_receipts")

        dropped = lab.attempt(writer, "T05b", "on-commit-drop", UNSUPPORTED, False)
        lab.begin(writer, dropped)
        query(writer, "CREATE TEMP TABLE txa2_drop(x int) ON COMMIT DROP")
        dropped.top = xid(writer)
        query(writer, "COMMIT")
        lab.take(writer, oracle, dropped)
        require(value(writer, "SELECT to_regclass('pg_temp.txa2_drop')") is None,
                "ON COMMIT DROP did not run")
        attempts.append(dropped)

        prepared = lab.attempt(writer, "T05-2PC", "two-phase", "UNAVAILABLE:TWO_PHASE",
                               True, "COMMIT_PREPARED")
        lab.begin(writer, prepared)
        lab.write(writer, prepared)
        prepared.top = xid(writer)
        query(writer, "PREPARE TRANSACTION %s", prepared.request)
        lab.take(writer, oracle, prepared)
        query(writer, "COMMIT PREPARED %s", prepared.request)
        require(value(writer, "SELECT txanchor.take_commit_token(%s)", prepared.request) == NO_TOKEN,
                "COMMIT PREPARED produced a token")
        attempts.append(prepared)

        # A non-allowlisted SQL shape, including one the planner could simplify,
        # cannot certify the transaction after the controlled INSERT succeeded.
        query(writer, "CREATE TEMP SEQUENCE txa2_other_effect")
        for suffix, stmt in (
            ("other-effect", "SELECT nextval('pg_temp.txa2_other_effect')"),
            ("other-shape", "SELECT 1 WHERE true LIMIT 1"),
        ):
            a = lab.attempt(writer, "T05-unknown-effect", suffix, UNSUPPORTED, True)
            lab.begin(writer, a)
            lab.write(writer, a)
            a.top = xid(writer)
            query(writer, stmt)
            query(writer, "COMMIT")
            lab.take(writer, oracle, a)
            attempts.append(a)

        chained = lab.attempt(writer, "T28-commit-chain", "chain", NO_TOKEN, True)
        lab.begin(writer, chained)
        lab.write(writer, chained)
        chained.top = xid(writer)
        query(writer, "COMMIT AND CHAIN")
        query(writer, "ROLLBACK")
        lab.take(writer, oracle, chained)
        attempts.append(chained)

        # The normal minimum-size commit record has no receipt from the two
        # pure cases. Force any asynchronously scheduled WAL out for decoding.
        query(oracle, "CHECKPOINT")
        end = value(oracle, FLUSH_SQL)
        records = lab.verify(oracle, attempts, start, end)
        commits = {r[2]: r[1] for r in records if r[4] == "COMMIT"}
        pure = []
        for a in attempts:
            if a.case in ("T05c", "T05c-foreign-mixed"):
                commit_end = commits[a.top & LOW_XID]
                require(lsn(end) >= lsn(commit_end), f"{a.request}: COMMIT not flushed by checkpoint")
                if a.receipt:
                    require(lsn(a.flush) >= lsn(commit_end),
                            f"{a.request}: mixed transaction was not flushed at retrieval")
                else:
                    pure.append(dict(request=a.request, commit_end=commit_end,
                                     flush_before_take=a.flush, final_flush=end))
        lab.evidence.status("T05/T05b/T05c", excluded=len(attempts), pure=pure)


def durability_changes(lab):
    with lab.connect() as writer, lab.connect() as oracle:
        lab.warm(writer)
        start = value(oracle, INSERT_SQL)
        attempts = []
        for suffix, session_setting, local_setting, expect in (
            ("async", "off", None, DURABILITY),
            ("local-off", "on", "off", DURABILITY),
            ("local-on", "off", "on", EXACT),
        ):
            query(writer, sql.SQL("SET synchronous_commit = {}").format(sql.Literal(session_setting)))
            a = lab.attempt(writer, "T06/T29", suffix, expect)
            lab.begin(writer, a)
            lab.write(writer, a)
            a.top = xid(writer)
            if local_setting:
                query(writer, sql.SQL("SET LOCAL synchronous_commit = {}").format(sql.Literal(local_setting)))
            before = value(writer, "SHOW synchronous_commit")
            require(before == (local_setting or session_setting), "effective commit durability differs")
            a.note = f"session={session_setting} at_commit={before}"
            query(writer, "COMMIT")
            lab.take(writer, oracle, a)
            require(value(writer, "SHOW synchronous_commit") == session_setting,
                    "transaction-local durability setting leaked")
            attempts.append(a)
        query(oracle, "CHECKPOINT")
        lab.verify(oracle, attempts, start, value(oracle, FLUSH_SQL))
        lab.evidence.status("T06/T29", exact=1, excluded=2)


def context_reset(lab):
    with lab.connect() as writer, lab.connect() as other, lab.connect() as oracle:
        lab.warm(writer)
        lab.warm(other)
        start = value(oracle, INSERT_SQL)
        attempts = []
        for suffix, intervening, expected in (
            ("mismatch", None, MISMATCH),
            ("discard", "DISCARD ALL", NO_TOKEN),
            ("reload", "LOAD 'pg_txanchor'", NO_TOKEN),
            ("next-transaction", "BEGIN; COMMIT", NO_TOKEN),
        ):
            a = lab.attempt(writer, "T28/T33", suffix, expected)
            lab.begin(writer, a)
            lab.write(writer, a)
            a.top = xid(writer)
            query(writer, "COMMIT")
            require(value(other, "SELECT txanchor.take_commit_token(%s)", a.request) == NO_TOKEN,
                    "unbound session disclosed a token")
            if intervening:
                query(writer, intervening)
            lab.take(writer, oracle, a, request="unrelated-request" if not intervening else None)
            attempts.append(a)
            # Same request ID on a reused backend with an empty transaction.
            repeat = lab.attempt(writer, "T28/T33-reused-id", suffix, NO_WRITE, None, None)
            lab.begin(writer, repeat)
            query(writer, "COMMIT")
            lab.take(writer, oracle, repeat)
            attempts.append(repeat)

        late = lab.attempt(writer, "T33-late-load", "late-load", NO_TOKEN, False, None)
        with lab.connect() as cold:
            late.pid = cold.get_backend_pid()
            lab.begin(cold, late, expect=LATE)
            query(cold, "COMMIT")
            lab.take(cold, oracle, late)
            attempts.append(late)
            attempts.append(lab.positive(cold, oracle, "T33-after-late-load", "late-retry"))

        lab.verify(oracle, attempts, start, value(oracle, FLUSH_SQL))
        lab.evidence.status("T28/T33", exact=1, excluded=len(attempts) - 1)


def reinstall(lab):
    """Keep the original receipt table and verify a fresh extension incarnation."""
    name = "life_" + lab.run_id.replace("-", "_").replace(".", "_")
    with lab.connect() as admin:
        query(admin, sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    with connect(lab.port, name) as admin:
        query(admin, "CREATE EXTENSION pg_txanchor")
    sublab = Lab(lab.evidence, lab.data_dir, lab.port, name)
    with sublab.connect() as writer, sublab.connect() as oracle:
        sublab.warm(writer)
        settle_catalogs(oracle)
        start = value(oracle, INSERT_SQL)
        old = sublab.attempt(writer, "T33-reinstall-pending", "old-extension", NO_TOKEN)
        sublab.begin(writer, old)
        sublab.write(writer, old)
        old.top = xid(writer)
        query(writer, "COMMIT")
        before_oid = value(oracle, "SELECT oid FROM pg_extension WHERE extname='pg_txanchor'")
        query(writer, "CREATE SCHEMA retained")
        query(writer, "ALTER EXTENSION pg_txanchor DROP TABLE txanchor.capture_receipts")
        query(writer, "ALTER TABLE txanchor.capture_receipts SET SCHEMA retained")
        query(writer, "DROP EXTENSION pg_txanchor")
        query(writer, "CREATE EXTENSION pg_txanchor")
        sublab.take(writer, oracle, old)
        kept, = query(oracle, "SELECT op_id, full_xid FROM retained.capture_receipts WHERE request_id=%s",
                       old.request)
        sublab.check_step(old, kept, (old.operation, str(old.top)))
        after_oid = value(oracle, "SELECT oid FROM pg_extension WHERE extname='pg_txanchor'")
        require(before_oid != after_oid, "extension OID did not change")
        old.receipt = None
        settle_catalogs(oracle)
        new = sublab.positive(writer, oracle, "T33-reinstalled-positive", "new-extension")
        sublab.verify(oracle, [old, new], start, value(oracle, FLUSH_SQL))
        lab.evidence.status("T33-reinstall", old_extension=before_oid, new_extension=after_oid,
                            old_request=old.request, retained_relation="retained.capture_receipts",
                            retained_operation=kept[0], retained_full_xid=int(kept[1]))


def hook_chaining(lab):
    with lab.connect() as control:
        start = value(control, INSERT_SQL)
        attempts = []
        for suffix, order in (("trace-before", ("auto_explain", "pg_txanchor")),
                              ("trace-after", ("pg_txanchor", "auto_explain"))):
            with lab.connect() as conn:
                for module in order:
                    query(conn, sql.SQL("LOAD {}").format(sql.Literal(module)))
                query(conn, "SET auto_explain.log_level = notice")
                query(conn, "SET auto_explain.log_min_duration = 0")
                query(conn, "SET auto_explain.log_nested_statements = on")
                attempts.append(lab.positive(conn, control, "T33-hook-chain", suffix))
                notices = [notice for notice in conn.notices
                           if "INSERT INTO txanchor.capture_receipts" in notice]
                require(notices, f"auto_explain did not see nested INSERT for {order}")
                lab.evidence.save("hook-chain", dict(order=order, notices=notices))
        lab.verify(control, attempts, start, value(control, FLUSH_SQL))
        lab.evidence.status("T33-hook-chain", exact=len(attempts), module="auto_explain")


def main():
    lab = main_lab(Evidence(os.environ["TXA2_RUN_DIR"]))
    with lab.connect() as control:
        settle_catalogs(control)
    if sys.argv[1:] == ["report"]:
        bulk(lab, int(os.environ.get("CLIENTS", "32")),
             int(os.environ.get("TRANSACTIONS_PER_CLIENT", "313")), report=True)
        print(f"Report capture matrix validated in {lab.evidence.path}")
        return
    if sys.argv[1:] != ["cases"]:
        bulk(lab, int(os.environ.get("CLIENTS", "32")),
             int(os.environ.get("TRANSACTIONS_PER_CLIENT", "313")))
    concurrency_and_tx(lab)
    hot_prune(lab)
    excluded_writes(lab)
    durability_changes(lab)
    context_reset(lab)
    reinstall(lab)
    hook_chaining(lab)
    print(f"Capture matrix validated in {lab.evidence.path}")


if __name__ == "__main__":
    main()
