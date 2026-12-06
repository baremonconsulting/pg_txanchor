"""Exercise the direct candidate under real SQL load and seeded fault timing."""

import argparse
import hashlib
import json
import random
import subprocess
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path

from capture_boundaries import configure
from capture_oracle import Evidence, FLUSH_SQL, lsn, query, require, settle_catalogs, value
from direct_fixture import ProtocolFixture
from direct_stock_cases import held_commit, read_case, wait_for_query
from lineage import parse_exact_token
from lineage_lab import observe
from record_verification import VERIFIED, record_verified
from verify_lineage import check_loopback_ports


PHASES = {
    "policy": ("pre_snapshot", "transaction_open", "snapshot", "before_release"),
    "backend": ("pre_snapshot", "transaction_open", "snapshot", "before_release", "waiting"),
    "promotion": ("waiting", "wait_finished", "transaction_open", "snapshot", "before_release"),
    "replay": ("preliminary", "waiting", "waiting"),
    "timeout": ("waiting", "waiting", "waiting"),
}


def workload(fixture, writer, reader, seed):
    configure(writer.data, autovacuum="on", autovacuum_naptime="1s")
    fixture.programs.run("cluster.log", "pg_ctl", "-D", writer.data, "reload")
    fixture.wait(writer, lambda db: value(db, "SHOW autovacuum") == "on", "autovacuum on")
    with writer.connection() as conn:
        query(conn, """
            CREATE TABLE txa7_accounts (id int PRIMARY KEY, balance bigint NOT NULL)
            WITH (fillfactor=75, autovacuum_vacuum_threshold=10, autovacuum_vacuum_scale_factor=0)
        """)
        query(conn, """
            CREATE TABLE txa7_ledger (account int NOT NULL, delta int NOT NULL)
        """)
        query(conn, "INSERT INTO txa7_accounts SELECT id, 0 FROM generate_series(1, 16) AS id")
        settle_catalogs(conn)
        sql_user = value(conn, "SELECT current_user")
    script = fixture.evidence.path / "account-transactions.sql"
    script.write_text(
        "\\set account random(1,16)\n"
        "BEGIN;\n"
        "UPDATE txa7_accounts SET balance = balance + 1 WHERE id = :account;\n"
        "INSERT INTO txa7_ledger VALUES (:account, 1);\n"
        "COMMIT;\n", encoding="utf-8")
    command = [str(fixture.programs.bin / "pgbench"), "-h", "127.0.0.1", "-p", str(writer.port),
               "-U", sql_user, "-n", "-c", "4", "-j", "2", "-T", "12",
               "--random-seed", str(seed), "-f", str(script), writer.db]
    fixture.evidence.save("runtime-commands", dict(argv=command))
    captures = []

    def changes(conn):
        return value(conn, "SELECT sum(balance)::bigint FROM txa7_accounts")

    with (fixture.evidence.path / "pgbench.log").open("w") as log:
        proc = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        try:
            before = fixture.wait(writer, changes, "four-session SQL load")
            with fixture.client.open(writer=True) as real_writer:
                for index in range(64):
                    request = f"production-load-{index:03d}"
                    require(proc.poll() is None, "pgbench stopped during capture")
                    captured = real_writer.capture(request, f"op-{request}")
                    require(captured.outcome == "EXACT", f"{request} returned {captured.outcome}")
                    captures.append(parse_exact_token(captured.token))
            with writer.connection() as conn:
                after = changes(conn)
            require(after > before, "no application commits overlapped token capture")
            require(proc.wait(timeout=30) == 0, "pgbench failed while processing SQL transactions")
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=10)
    with writer.connection() as conn:
        total = changes(conn)
        ledger = value(conn, "SELECT count(*) FROM txa7_ledger")
        vacuum = value(conn, "SELECT autovacuum_count FROM pg_stat_user_tables WHERE relname='txa7_accounts'")
        flush = lsn(value(conn, FLUSH_SQL))
        for anchor in captures:
            wal = record_verified(conn, anchor)
            require(wal.outcome == VERIFIED and anchor.end <= flush, f"missing durable WAL for {anchor.request}")
            fixture.evidence.save("runtime-load-wal", dict(request=anchor.request, token=anchor.token, **asdict(wal)))
    require(0 < before < after <= total == ledger and vacuum > 0, "application SQL or autovacuum did not finish")
    fixture.await_replay(reader, captures[-1].end, captures[-1].timeline)
    for index, anchor in enumerate(captures):
        read_case(fixture, reader, "runtime-load", anchor.token,
                  isolation="repeatable read" if index % 2 else "read committed")
    fixture.evidence.save("runtime-load", dict(sessions=4, application_commits=total,
                          commits_during_capture=after - before, autovacuums=vacuum, exact_reads=len(captures)))
    return len(captures)


def trials(seed):
    schedule = [(kind, phase) for kind, phases in PHASES.items() for phase in phases]
    random.Random(seed).shuffle(schedule)
    for offset, (kind, phase) in enumerate(schedule):
        rng = random.Random(seed + offset)
        isolation = rng.choice(("read committed", "repeatable read"))
        yield dict(seed=seed + offset, fault=kind, phase=phase, isolation=isolation,
                   timeout_ms=rng.randrange(35, 101) if kind == "timeout" else 15_000)


def fault_trial(fixture, writer, base, reader, trial):
    kind, phase = trial["fault"], trial["phase"]
    case = f"runtime-{trial['seed']}-{kind}"
    node = reader
    if kind == "promotion":
        node = fixture.standby(base, case, upstream=writer)
        fixture.ready(node)
    authority = fixture.authority(writer, [node])
    fixture.declare(authority, writer, [node])

    pending = phase in {"waiting", "wait_finished"} or kind == "replay"
    if kind == "promotion" and phase == "waiting":
        fixture.reconfigure_standby(node)
        fixture.wait(node, lambda conn: value(conn, "SELECT count(*) FROM pg_stat_wal_receiver") == 0,
                     "streaming stopped before capture")
        token = fixture.capture(case)
        with node.connection() as conn:
            require(observe(node, conn).completed.end < parse_exact_token(token).end, "WAIT target already replayed")
    elif pending:
        token = held_commit(fixture, writer, node, case)
    else:
        token = fixture.capture(case)
        anchor = parse_exact_token(token)
        fixture.await_replay(node, anchor.end, anchor.timeline)

    fired = []

    def inject(pid):
        if kind == "policy":
            fixture.declare(fixture.authority(writer, []), writer, [])
        elif kind == "backend":
            with node.connection() as conn:
                require(value(conn, "SELECT pg_terminate_backend(%s,5000)", pid), "termination was not delivered")
        elif kind == "promotion":
            fixture.promote(node)
        elif kind == "replay":
            fixture.resume(node)
        fired.append(phase)

    expected = {"replay": "SATISFIED", "timeout": "TIMEOUT"}.get(kind, "TOPOLOGY_CHANGED")
    wait_ms = trial["timeout_ms"] if pending else None
    with ThreadPoolExecutor(max_workers=1) as pool:
        actions = []

        def handler(session, actual, detail):
            pid = session._identity[2]
            if actual == "preliminary" and pending and phase != "preliminary":
                require(detail["verdict"] == "BEHIND", "WAIT was not required")

                def while_waiting():
                    if kind == "timeout":
                        # WAIT's returned status provides the timeout witness.
                        return
                    wait_for_query(fixture, node, pid, "WAIT FOR LSN%")
                    if phase == "waiting":
                        inject(pid)
                    else:
                        fixture.resume(node)

                actions.append(pool.submit(while_waiting))
            if actual == phase and phase != "waiting":
                inject(pid)

        trace = read_case(fixture, node, case, token, expected, handler=handler,
                          isolation=trial["isolation"], wait_ms=wait_ms)
        for action in actions:
            action.result(timeout=30)
    wait_status = [event["status"] for event in trace if event["phase"] == "wait_finished"]
    if kind == "timeout":
        require(wait_status == ["timeout"], "no bounded WAIT timeout")
        fired.append(phase)
    elif kind == "replay" or phase == "wait_finished":
        require(wait_status == ["success"], "no covering WAIT")
    elif kind == "promotion" and phase == "waiting":
        require(wait_status == ["not in recovery"], "promotion did not interrupt WAIT")
    require(fired == [phase], f"{case} did not reach the selected fault point")
    if kind == "promotion":
        fixture.stop(node)
    else:
        if pending and kind != "replay":
            fixture.resume(node)
        fixture.declare(authority, writer, [node])
        anchor = parse_exact_token(token)
        fixture.await_replay(node, anchor.end, anchor.timeline)
        read_case(fixture, node, case + "-revalidated", token, isolation=trial["isolation"])
    fixture.evidence.save("runtime-fault", dict(**trial, actual=expected, wait_status=wait_status,
                                               revalidated=kind != "promotion"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--seed", type=int, default=44011)
    parser.add_argument("--source-manifest", type=Path, required=True)
    args = parser.parse_args()
    require(args.root.is_absolute(), "root must be a fresh absolute directory")
    check_loopback_ports(args.port, 1)
    args.root.mkdir()
    evidence = Evidence(args.root)
    data = args.root / "fixture-data"
    data.mkdir()
    fixture = ProtocolFixture(data, evidence, args.port)
    postgres = fixture.programs.bin / "postgres"
    config = fixture.programs.bin / "pg_config"
    flags = subprocess.check_output([config, "--configure"], text=True).strip()
    require("--enable-cassert" not in flags and "--enable-injection-points" not in flags,
            "runtime workload requires an assertion-free build without replay hooks")
    with postgres.open("rb") as stream:
        binary = hashlib.file_digest(stream, "sha256").hexdigest()
    source = hashlib.sha256(args.source_manifest.read_bytes()).hexdigest()
    evidence.save("runtime-build", dict(configure=flags, postgres_sha256=binary, source_manifest_sha256=source))
    schedule = list(trials(args.seed))
    evidence.save("runtime-schedule", dict(seed=args.seed, trials=schedule))
    try:
        writer = fixture.init_writer("runtime-writer")
        base = fixture.backup(writer, "runtime-base")
        reader = fixture.standby(base, "runtime-reader", upstream=writer)
        fixture.ready(reader)
        fixture.declare(fixture.authority(writer, [reader]), writer, [reader])
        exact = workload(fixture, writer, reader, args.seed)
        for trial in schedule:
            fault_trial(fixture, writer, base, reader, trial)
    finally:
        fixture.close()
    counts = Counter(trial["fault"] for trial in schedule)
    result = dict(result="PASS", load_exact=exact, faults=len(schedule), counts=counts)
    evidence.save("runtime-result", result)
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
