"""Isolated fsync=off refusal and immediate shutdown/restart controls."""

import os
import tempfile
from pathlib import Path

from capture_boundaries import Programs, new_cluster
from capture_oracle import INSERT_SQL, FLUSH_SQL, Evidence, Lab, connect, query, require, settle_catalogs, value, xid
from capture_matrix import DURABILITY, NO_TOKEN
from loopback_ports import check_ports


def prepare(evidence, port, data, fsync, application):
    with connect(port, "postgres") as admin:
        query(admin, "CREATE DATABASE txanchor_durability")
    with connect(port, "txanchor_durability") as admin:
        query(admin, "CREATE EXTENSION pg_txanchor")
        if application:
            query(admin, "CREATE TABLE app_durability(request_id text PRIMARY KEY, op text NOT NULL)")
    lab = Lab(evidence, data, port, "txanchor_durability", fsync=fsync)
    with lab.connect() as control:
        settle_catalogs(control)
    return lab


def write(lab, writer, attempt, application):
    if application:
        require(query(writer, "INSERT INTO app_durability VALUES (%s,%s)",
                      attempt.request, attempt.operation) == 1, "application durability INSERT failed")
    else:
        lab.write(writer, attempt)


def read_write(observer, attempt, application):
    if application:
        return query(observer, "SELECT op FROM app_durability WHERE request_id=%s", attempt.request)
    return query(observer, "SELECT full_xid::text FROM txanchor.capture_receipts WHERE request_id=%s",
                 attempt.request)


def expected_write(attempt, application):
    return [(attempt.operation if application else str(attempt.top),)]


def fsync_off(programs, evidence, data, port, application):
    with programs.server(data, "fsync-off"):
        lab = prepare(evidence, port, data, False, application)
        with lab.connect() as writer, lab.connect() as observer:
            lab.warm(writer)
            start = value(observer, INSERT_SQL)
            case = "T06b-application" if application else "T06b"
            attempt = lab.attempt(writer, case, case, DURABILITY, receipt=not application)
            lab.begin(writer, attempt)
            write(lab, writer, attempt, application)
            attempt.top = xid(writer)
            query(writer, "COMMIT")
            lab.take(writer, observer, attempt)
            records = lab.verify(observer, [attempt], start, value(observer, FLUSH_SQL))
            commit, = (r for r in records if r[4] == "COMMIT")
            require(read_write(observer, attempt, application) == expected_write(attempt, application),
                    "fsync=off fixture did not write the expected data")
            evidence.status(case, excluded=1, setting="off", end=commit[1],
                            flush_before_take=attempt.flush)


def immediate_restart(programs, evidence, data, port, application):
    programs.start(data, "before-immediate-stop")
    running = True
    try:
        lab = prepare(evidence, port, data, True, application)
        with lab.connect() as writer, lab.connect() as observer:
            lab.warm(writer)
            start = value(observer, INSERT_SQL)
            cohort = "application" if application else "receipt"
            control = lab.attempt(writer, "T06-restart-durable-control", f"durable-stop-{cohort}",
                                  receipt=not application)
            lab.begin(writer, control)
            write(lab, writer, control, application)
            control.top = xid(writer)
            query(writer, "COMMIT")
            lab.take(writer, observer, control)
            lab.verify(observer, [control], start, control.flush)

            query(writer, "SET synchronous_commit = off")
            attempt = lab.attempt(writer, "T06-restart-async", f"async-stop-{cohort}", DURABILITY,
                                  receipt=not application)
            lab.begin(writer, attempt)
            write(lab, writer, attempt, application)
            attempt.top = xid(writer)
            attempt.note = f"at_commit={value(writer, 'SHOW synchronous_commit')}"
            query(writer, "COMMIT")
            lab.take(writer, observer, attempt)
            lab.check_step(attempt, attempt.token, DURABILITY)
            lab.check_step(attempt, attempt.second, NO_TOKEN)
            before = read_write(observer, attempt, application)
            require(before == expected_write(attempt, application),
                    "async write was missing before immediate shutdown")
            evidence.save("restart", dict(stage="before", cohort=cohort, async_request=attempt.request,
                          async_xid=attempt.top, observed=before,
                          async_expected=attempt.want, async_outcome=attempt.token,
                          async_flush=attempt.flush, end_of_insert=value(observer, INSERT_SQL),
                          postmaster_start=str(value(observer, "SELECT pg_postmaster_start_time()"))))
        programs.stop(data, "immediate")
        running = False

        with programs.server(data, "after-immediate-stop"), lab.connect() as observer:
            durable_row = read_write(observer, control, application)
            require(durable_row == expected_write(control, application),
                    "durable write lost after immediate shutdown")
            rows = read_write(observer, attempt, application)
            require(not rows or rows == expected_write(attempt, application),
                    "wrong async data after restart")
            evidence.save("restart", dict(stage="after", cohort=cohort, durable_request=control.request,
                          durable_xid=control.top, durable_observed=durable_row,
                          async_request=attempt.request, async_xid=attempt.top if rows else None,
                          async_observed=rows,
                          postmaster_start=str(value(observer, "SELECT pg_postmaster_start_time()"))))
            case = "T06-restart-application" if application else "T06-restart"
            evidence.status(case, exact=1, excluded=1, async_write_survived=bool(rows))
    finally:
        if running:
            programs.stop(data)


def main(application=False):
    port = int(os.environ["PRIMARY_PORT"]) + 20
    check_ports((port, port + 1))
    evidence = Evidence(os.environ["TXA2_RUN_DIR"])
    programs = Programs(evidence)
    root = Path(tempfile.mkdtemp(prefix="txa2-durability.", dir=os.environ["LAB_ROOT"]))
    data = new_cluster(programs, root, port, "fsync-off",
                       fsync="off", synchronous_commit="on", max_wal_senders=2)
    fsync_off(programs, evidence, data, port, application)
    data = new_cluster(programs, root, port + 1, "restart",
                       fsync="on", synchronous_commit="on", max_wal_senders=2, wal_writer_delay="10s")
    immediate_restart(programs, evidence, data, port + 1, application)
    print(f"T06 and T06b validated using retained clusters in {root}")


if __name__ == "__main__":
    main()
    main(application=True)
