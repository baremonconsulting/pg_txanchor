"""Isolated fsync=off refusal and immediate shutdown/restart controls."""

import os
import tempfile
from pathlib import Path

from capture_boundaries import Programs, new_cluster
from capture_oracle import INSERT_SQL, FLUSH_SQL, Evidence, Lab, connect, query, require, value, xid
from capture_matrix import DURABILITY, NO_TOKEN


def prepare(evidence, port, data, fsync):
    with connect(port, "postgres") as admin:
        query(admin, "CREATE DATABASE txanchor_durability")
    with connect(port, "txanchor_durability") as admin:
        query(admin, "CREATE EXTENSION pg_txanchor")
    return Lab(evidence, data, port, "txanchor_durability", fsync=fsync)


def fsync_off(programs, evidence, data, port):
    with programs.server(data, "fsync-off"):
        lab = prepare(evidence, port, data, False)
        with lab.connect() as writer, lab.connect() as observer:
            lab.warm(writer)
            start = value(observer, INSERT_SQL)
            attempt = lab.attempt(writer, "T06b", "fsync-off", DURABILITY)
            lab.begin(writer, attempt)
            lab.write(writer, attempt)
            attempt.top = xid(writer)
            query(writer, "COMMIT")
            lab.take(writer, observer, attempt)
            records = lab.verify(observer, [attempt], start, value(observer, FLUSH_SQL))
            commit, = (r for r in records if r[4] == "COMMIT")
            evidence.status("T06b", excluded=1, setting="off", end=commit[1],
                            flush_before_take=attempt.flush)


def immediate_restart(programs, evidence, data, port):
    programs.start(data, "before-immediate-stop")
    running = True
    try:
        lab = prepare(evidence, port, data, True)
        with lab.connect() as writer, lab.connect() as observer:
            lab.warm(writer)
            start = value(observer, INSERT_SQL)
            control = lab.positive(writer, observer, "T06-restart-durable-control", "durable-before-stop")
            lab.verify(observer, [control], start, control.flush)

            query(writer, "SET synchronous_commit = off")
            attempt = lab.attempt(writer, "T06-restart-async", "async-before-stop", DURABILITY)
            lab.begin(writer, attempt)
            lab.write(writer, attempt)
            attempt.top = xid(writer)
            attempt.note = f"at_commit={value(writer, 'SHOW synchronous_commit')}"
            query(writer, "COMMIT")
            lab.take(writer, observer, attempt)
            lab.check_step(attempt, attempt.token, DURABILITY)
            lab.check_step(attempt, attempt.second, NO_TOKEN)
            before = value(observer, "SELECT full_xid FROM txanchor.capture_receipts WHERE request_id=%s",
                           attempt.request)
            require(int(before) == attempt.top, "async receipt was missing before immediate shutdown")
            evidence.save("restart", dict(stage="before", async_request=attempt.request, async_xid=before,
                          async_expected=attempt.want, async_outcome=attempt.token,
                          async_flush=attempt.flush, end_of_insert=value(observer, INSERT_SQL),
                          postmaster_start=str(value(observer, "SELECT pg_postmaster_start_time()"))))
        programs.stop(data, "immediate")
        running = False

        with programs.server(data, "after-immediate-stop"), lab.connect() as observer:
            durable_row = value(observer, "SELECT full_xid FROM txanchor.capture_receipts WHERE request_id=%s",
                                control.request)
            require(int(durable_row) == control.top, "durable receipt lost after immediate shutdown")
            rows = query(observer, "SELECT full_xid FROM txanchor.capture_receipts WHERE request_id=%s",
                         attempt.request)
            require(not rows or int(rows[0][0]) == attempt.top, "wrong async row after restart")
            evidence.save("restart", dict(stage="after", durable_request=control.request,
                          async_request=attempt.request, durable_xid=durable_row,
                          async_xid=rows[0][0] if rows else None,
                          postmaster_start=str(value(observer, "SELECT pg_postmaster_start_time()"))))
            evidence.status("T06-restart", exact=1, excluded=1, async_receipt_survived=bool(rows))
    finally:
        if running:
            programs.stop(data)


def main():
    evidence = Evidence(os.environ["TXA2_RUN_DIR"])
    programs = Programs(evidence)
    port = int(os.environ["PRIMARY_PORT"]) + 20
    root = Path(tempfile.mkdtemp(prefix="txa2-durability.", dir=os.environ["LAB_ROOT"]))
    data = new_cluster(programs, root, port, "fsync-off",
                       fsync="off", synchronous_commit="on", max_wal_senders=2)
    fsync_off(programs, evidence, data, port)
    data = new_cluster(programs, root, port + 1, "restart",
                       fsync="on", synchronous_commit="on", max_wal_senders=2, wal_writer_delay="10s")
    immediate_restart(programs, evidence, data, port + 1)
    print(f"T06 and T06b validated using retained clusters in {root}")


if __name__ == "__main__":
    main()
