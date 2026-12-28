"""Stock PostgreSQL and PgBouncer checks of the TXA-04 protocol."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict
from hashlib import sha256

import psycopg2
from psycopg2 import sql

from capture_oracle import FLUSH_SQL, INSERT_SQL, Lab, lsn, lsn_text, query, require, value
from backend_lease import BackendLease
from contract_sql import WAIT_SQL
from direct_fixture import decided, pooler
from lineage import COVERED, coverage, parse_exact_token
from lineage_lab import observe
from outcomes import Refusal

NO_TOKEN_REASON = "NO_TOKEN"
NO_TOKEN = f"UNAVAILABLE:{NO_TOKEN_REASON}"


def read_case(fixture, node, case, token, wanted="SATISFIED", *, handler=None, isolation="read committed",
              wait_ms=None, request=None, witnesses=()):
    anchor = parse_exact_token(token)
    request = anchor.request if request is None else request
    before_policy = fixture.client.authority_file.load()
    with fixture.client.open(node.name) as session:
        session.handler = handler
        session.witnesses = list(witnesses)
        result = session.protected_read(request, token, isolation=isolation, wait_ms=wait_ms)
        fixture.trace(case, session)
        trace = session.trace
    after_policy = fixture.client.authority_file.load()
    declared = before_policy.authority
    expected_receipt = (request, f"op-{request}", anchor.xid) if wanted == "SATISFIED" else None
    fixture.evidence.save("reads", dict(case=case, request=request, token=token, expected=wanted,
                                        expected_receipt=expected_receipt, isolation=isolation,
                                        authority=dict(system=declared.system, database=declared.database,
                                                       history=asdict(declared.history),
                                                       readers=sorted(declared.endpoints)),
                                        policy_before=before_policy.revision, policy_after=after_policy.revision,
                                        outcome=result.outcome, receipt=result.receipt, **decided(result)))
    require((result.outcome, result.receipt) == (wanted, expected_receipt),
            f"{case}: expected {wanted}/{expected_receipt}, got {result}")
    fixture.evidence.status(case, outcome=result.outcome, request=request)
    return trace


def wait_for_query(fixture, node, pid, pattern, *, wait_event=None):
    try:
        return fixture.wait(node, lambda conn: value(conn, """
            SELECT EXISTS (
                SELECT FROM pg_stat_activity WHERE pid=%s AND state='active' AND query LIKE %s
                    AND (%s::text IS NULL OR wait_event=%s)
            )
        """, pid, pattern, wait_event, wait_event), f"backend executing {pattern}", timeout=15)
    except RuntimeError as error:
        if isinstance(error.__cause__, psycopg2.OperationalError):
            raise RuntimeError("active query observation failed") from error
        raise


def caught(action, states):
    try:
        action()
    except psycopg2.Error as error:
        require(error.pgcode in states, f"unexpected SQLSTATE {error.pgcode}")
        return error.pgcode
    raise RuntimeError(f"expected a PostgreSQL error in {states}")


def refusal(action, want):
    try:
        action()
    except Refusal as error:
        require(error.outcome == want, f"expected {want}, got {error.outcome}")
        return error.outcome
    raise RuntimeError(f"expected route refusal {want}")


def held_commit(fixture, writer, reader, request):
    fixture.pause(reader)
    token = fixture.capture(request)
    anchor = parse_exact_token(token)
    fixture.wait(reader, lambda conn: (position := value(conn, "SELECT pg_last_wal_receive_lsn()")) is not None
                 and lsn(position) >= anchor.end, "receipt of the WAL while replay remains paused")
    with reader.connection() as conn:
        state = observe(reader, conn)
    require(state.completed.end < anchor.end, "paused target applied the new commit")
    return token


def stock(fixture, pgbouncer, cycles):
    writer = fixture.init_writer("writer")
    base = fixture.backup(writer, "base")
    reader = fixture.standby(base, "reader", upstream=writer)
    fixture.ready(reader)
    authority = fixture.authority(writer, [reader])
    policy = fixture.declare(authority, writer, [reader])
    transport(fixture, writer, reader, cycles)
    routes(fixture, writer, reader, authority, pgbouncer)
    token = fixture.capture("direct-positive")
    anchor = parse_exact_token(token)
    fixture.await_replay(reader, anchor.end, anchor.timeline)
    read_case(fixture, reader, "direct-RC", token)
    read_case(fixture, reader, "direct-RR", token, isolation="repeatable read")
    read_case(fixture, reader, "T24-cross-request", token, "INVALID_TOKEN", request="different-request")
    permissions(fixture, writer)
    continuity(fixture, reader, token)
    wait_cases(fixture, writer, reader)
    stale_snapshots(fixture, writer, reader)
    advances_during_history(fixture, writer, reader)
    authority_replacement(fixture, reader, token, policy)


def transport(fixture, writer, reader, cycles):
    lab = Lab(fixture.evidence, writer.data, writer.port, writer.db)
    attempts = []
    with lab.connect() as oracle, ExitStack() as stack:
        first = value(oracle, INSERT_SQL)
        sessions = [stack.enter_context(fixture.client.open(writer=True)) for _ in range(4)]
        require(len({session._identity[2] for session in sessions}) == 4, "writer sessions were not independent")
        for index in range(cycles):
            client = sessions[index % len(sessions)]
            attempt = lab.attempt(client._connection, "G1-C5", f"transport-{index:04}")
            answer = client.capture(attempt.request, attempt.operation)
            if answer.outcome != "EXACT":
                fixture.trace("G1-C5-failure", client)
            require(answer.outcome == "EXACT", f"eligible transport refused {attempt.request}: {answer.outcome}")
            attempt.arm, attempt.write = "ARMED", "CAPTURED"
            attempt.token, attempt.top = answer.token, parse_exact_token(answer.token).xid
            attempt.flush = value(oracle, FLUSH_SQL)
            attempt.second = value(client._connection, "SELECT txanchor.take_commit_token(%s)", attempt.request)
            require(attempt.second == NO_TOKEN, "a captured token was exposed twice")
            fixture.evidence.save("transport", asdict(attempt))
            attempts.append(attempt)
        lab.verify(oracle, attempts, first, value(oracle, FLUSH_SQL))
    last = parse_exact_token(attempts[-1].token)
    fixture.await_replay(reader, last.end, last.timeline)
    with fixture.client.open(reader.name) as reader_client:
        for index, attempt in enumerate(attempts):
            isolation = "repeatable read" if index % 2 else "read committed"
            found = reader_client.protected_read(attempt.request, attempt.token, isolation=isolation)
            expected = (attempt.request, attempt.operation, attempt.top)
            fixture.evidence.save("reads", dict(case="G1-C5", request=attempt.request, token=attempt.token,
                                                expected="SATISFIED", expected_receipt=expected,
                                                isolation=isolation, outcome=found.outcome, receipt=found.receipt,
                                                **decided(found)))
            require((found.outcome, found.receipt) == ("SATISFIED", expected), f"wrong transport receipt {found}")
            reader_client.trace.clear()
    require(len({a.token for a in attempts}) == cycles, "transport exposed duplicate anchors")
    fixture.evidence.status("G1-C5", count=cycles, writer_sessions=4, replayed=cycles)
    interleaving(fixture)


def interleaving(fixture):
    with (fixture.client.open(writer=True) as outer, fixture.client.open(writer=True) as second,
          fixture.client.open(writer=True) as unused):
        witnesses = {}

        def overlapping(session, phase, fields):
            if phase == "before_take":
                pending = fields["request"]
                witnesses["different_backend"] = value(unused._connection,
                                                       "SELECT txanchor.take_commit_token(%s)", pending)
                nested = second.capture("interleaved-b", "op-interleaved-b")
                require(nested.outcome == "EXACT", nested)
                witnesses["nested"] = parse_exact_token(nested.token).request

        outer.handler = overlapping
        first = outer.capture("interleaved-a", "op-interleaved-a")
        require(first.outcome == "EXACT" and parse_exact_token(first.token).request == "interleaved-a", first)
        require(witnesses == {"different_backend": NO_TOKEN, "nested": "interleaved-b"}, witnesses)
        fixture.trace("T28-interleave", outer)
        fixture.trace("T28-interleave-nested", second)
        fixture.evidence.status("T28-interleave", **witnesses)

        def mismatched(session, phase, fields):
            if phase == "before_take":
                witnesses["mismatch"] = value(session._connection, "SELECT txanchor.take_commit_token(%s)",
                                              "interleaved-a")
                witnesses["after_mismatch"] = value(session._connection,
                                                     "SELECT txanchor.take_commit_token(%s)", fields["request"])

        second.handler = mismatched
        refused = second.capture("interleaved-c", "op-interleaved-c")
        # The client reads NO_TOKEN and cannot know that its own connection consumed the token: the same
        # answer comes from a backend that never ran the transaction.
        require((refused.outcome, refused.reason, refused.token) == ("COMMIT_UNKNOWN", NO_TOKEN_REASON, None), refused)
        require(witnesses["mismatch"].startswith("UNAVAILABLE:") and
                witnesses["after_mismatch"] == NO_TOKEN, witnesses)
        fixture.evidence.status("T28-mismatch", wrong_request=witnesses["mismatch"],
                                after_mismatch=witnesses["after_mismatch"], outcome=refused.outcome)


def routes(fixture, writer, reader, authority, pgbouncer):
    with pooler(fixture, reader, pgbouncer) as (port, raw):
        pools = {f"{kind}-pool": dict(route=f"{kind}-pool", host=f"{kind}.txa4.invalid",
                                     address="127.0.0.1", port=port)
                 for kind in ("session", "transaction")}
        policy = fixture.declare(authority, writer, [reader], other=pools.items())
        with raw("session_lab") as connection:
            first = query(connection, """
                SELECT pg_backend_pid(), (SELECT backend_start FROM pg_stat_activity
                                          WHERE pid=pg_backend_pid())::text
            """)[0]
            connection.commit()
            second = query(connection, """
                SELECT pg_backend_pid(), (SELECT backend_start FROM pg_stat_activity
                                          WHERE pid=pg_backend_pid())::text
            """)[0]
        require(first == second and first[1] is not None, "session pool did not preserve its physical backend")
        with raw("transaction_lab") as connection:
            require(value(connection, "SELECT pg_is_in_recovery()"), "transaction pool did not reach the standby")

        def connect(label, writer=False):
            with fixture.client.open(label, writer=writer):
                raise RuntimeError("an undeclared route reached the protocol")

        before = len(fixture.client.dials)
        decisions = []
        for label in (*pools, "not-provisioned"):
            want = "UNSUPPORTED" if label in pools else "AUTHORITY_UNKNOWN"
            for writer_route in (False, True):
                outcome = refusal(lambda: connect(label, writer=writer_route), want)
                decisions.append(dict(route=label, writer=writer_route, outcome=outcome))
        require(len(fixture.client.dials) == before, "pool or undeclared route reached the socket")
        fixture.evidence.status("T21", decisions=decisions, dials=len(fixture.client.dials) - before)

        fixture.declare(authority, writer, [reader])
        undeclared_read = refusal(lambda: connect("session-pool"), "AUTHORITY_UNKNOWN")
        undeclared_write = refusal(lambda: connect("session-pool", writer=True), "AUTHORITY_UNKNOWN")
        require(len(fixture.client.dials) == before, "undeclared session pool reached the socket")
        fixture.evidence.status("T21a", first_backend=first, second_backend=second,
                                read=undeclared_read, write=undeclared_write,
                                dials=len(fixture.client.dials) - before)

        wrong = dict(policy, endpoints=dict(policy["endpoints"]))
        wrong["endpoints"][reader.name] = dict(wrong["endpoints"][reader.name],
                                               ca=wrong["endpoints"][writer.name]["ca"])
        fixture.replace_declaration(wrong)
        refusal(lambda: connect(reader.name), "AUTHORITY_UNKNOWN")
        fixture.evidence.status("direct-wrong-node-certificate", outcome="AUTHORITY_UNKNOWN")
    fixture.declare(authority, writer, [reader])


def permissions(fixture, writer):
    initial = fixture.client.authority_file.load()
    before = sha256(fixture.document.read_bytes()).hexdigest()
    with fixture.client.open(writer.name, writer=True) as app:
        blocked = caught(lambda: query(app._connection, sql.SQL("COPY (SELECT 'test') TO {}")
                                       .format(sql.Literal(str(fixture.document)))), {"42501"})
        require(not value(app._connection, "SELECT pg_has_role(current_user, 'pg_write_server_files', 'USAGE')"),
                "probe inherited server file write access")
    require(fixture.client.authority_file.load().revision == initial.revision and
            sha256(fixture.document.read_bytes()).hexdigest() == before, "application changed authority")
    fixture.evidence.status("T25b", sqlstate=blocked, unchanged_digest=before)


class Lookalike:
    def __init__(self, replacement, diagnostics):
        self.replacement = replacement
        self.diagnostics = diagnostics

    def get_backend_pid(self):
        return self.diagnostics[0]

    def __getattr__(self, name):
        return getattr(self.replacement, name)


def continuity(fixture, reader, token):
    with ExitStack() as reconnect:
        def reconnect_after_validation(session, phase, details):
            if phase == "pre_snapshot":
                original = session._identity[2]
                session._connection.close()
                replacement = reconnect.enter_context(fixture.client.open(reader.name))
                session._connection = replacement._connection
                new = replacement._identity[2]
                require(original != new, "reconnect did not open a new backend")
                fixture.evidence.save("continuity", dict(
                    case="T19", original_pid=original, replacement_pid=new))

        read_case(fixture, reader, "T19", token, "TOPOLOGY_CHANGED", handler=reconnect_after_validation)

    for barrier in ("before_history", "pre_snapshot", "transaction_open", "snapshot", "before_release"):
        case = f"T36-replace-{barrier}"
        with fixture.client.open(reader.name) as other:
            def replace_with_lookalike(session, phase, details):
                if phase != barrier:
                    return
                diagnostic = (session._identity[2], session._identity[3])
                lookalike = Lookalike(other._connection, diagnostic)
                require(lookalike.get_backend_pid() == diagnostic[0] and
                        other._identity[2] != diagnostic[0], "no distinct replacement session")
                session._connection = lookalike
                fixture.evidence.save("continuity", dict(case=case, original_pid=diagnostic[0],
                                                         replacement_pid=other._identity[2],
                                                         claimed_pid=lookalike.get_backend_pid(),
                                                         original_start=diagnostic[1].isoformat(),
                                                         claimed_start=lookalike.diagnostics[1].isoformat()))

            read_case(fixture, reader, case, token, "TOPOLOGY_CHANGED", handler=replace_with_lookalike,
                      isolation="repeatable read")
    fixture.evidence.status("T19b", barriers=5)
    read_case(fixture, reader, "T36-fresh-retry", token, isolation="repeatable read")


def wait_cases(fixture, writer, reader):
    token = held_commit(fixture, writer, reader, "wait-positive")
    anchor = parse_exact_token(token)
    with fixture.client.open(reader.name) as client:
        for timeout in (0, 0.4):
            refusal_result = client.protected_read(anchor.request, token, wait_ms=timeout)
            require(refusal_result.outcome == "UNSUPPORTED" and not client.trace, "unsafe WAIT timeout")
        fixture.evidence.status("T30-unsafe-timeouts", refused=[0, 0.4])
        query(client._connection, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        value(client._connection, "SELECT count(*) FROM txanchor.capture_receipts")
        blocked = caught(lambda: value(client._connection, WAIT_SQL, lsn_text(anchor.end), "50ms"),
                         {"25001", "0A000", "55000"})
        query(client._connection, "ROLLBACK")
        fixture.evidence.status("T30-held-transaction", sqlstate=blocked)
    read_case(fixture, reader, "T09-bounded-timeout", token, "TIMEOUT", wait_ms=30)

    def start_actor(session, phase, details):
        if phase == "preliminary" and details["verdict"] == "BEHIND":
            pid = session._identity[2]

            def resume_during_wait():
                wait_for_query(fixture, reader, pid, "WAIT FOR LSN%")
                fixture.resume(reader)

            waits.append(pool.submit(resume_during_wait))

    with ThreadPoolExecutor(max_workers=1) as pool:
        waits = []
        trace = read_case(fixture, reader, "T30-standalone-wait", token, wait_ms=10000, handler=start_actor,
                          isolation="repeatable read")
        require(len(waits) == 1, "did not overlap WAIT and replay resume")
        waits[0].result(timeout=20)
    waits_seen = [event for event in trace if event["phase"] == "wait_finished"]
    replay = [event["observation"] for event in trace if event["phase"] == "replay"]
    require(waits_seen == [{"phase": "wait_finished", "status": "success"}] and
            len({obs["backend"] for obs in replay}) == 1 and replay[0]["completed"]["end"] < anchor.end <=
            replay[1]["completed"]["end"], "WAIT did not cover on the original verified backend")

    token = held_commit(fixture, writer, reader, "wait-cancelled")
    anchor = parse_exact_token(token)

    def interrupt(session, phase, details):
        if phase == "preliminary" and details["verdict"] == "BEHIND":
            pid = session._identity[2]

            def cancel_wait():
                wait_for_query(fixture, reader, pid, "WAIT FOR LSN%")
                with reader.connection() as control:
                    require(value(control, "SELECT pg_cancel_backend(%s)", pid), "cancel was not delivered")
            cancelled.append(pool.submit(cancel_wait))

    with ThreadPoolExecutor(max_workers=1) as pool:
        cancelled = []
        read_case(fixture, reader, "T09-cancelled-wait", token, "CANCELLED", wait_ms=10000, handler=interrupt)
        require(len(cancelled) == 1, "WAIT never became active for cancellation")
        cancelled[0].result(timeout=20)

    def disconnect(session, phase, details):
        if phase == "preliminary":
            with reader.connection() as control:
                require(value(control, "SELECT pg_terminate_backend(%s,5000)", session._identity[2]),
                        "disconnect was not delivered")

    read_case(fixture, reader, "T09-disconnect", token, "TOPOLOGY_CHANGED", wait_ms=10000, handler=disconnect)
    fixture.resume(reader)
    fixture.await_replay(reader, anchor.end, anchor.timeline)
    read_case(fixture, reader, "T31-retry", token)

    token = held_commit(fixture, writer, reader, "after-wait-cancelled")

    def cancel_between_wait_and_snapshot(session, phase, details):
        if phase == "preliminary":
            start_actor(session, phase, details)
        if phase == "wait_finished":
            require(details["status"] == "success", "cancellation preceded successful WAIT")
            pid = session._identity[2]

            def cancel_active_probe():
                wait_for_query(fixture, reader, pid, "SELECT pg_sleep(%")
                with reader.connection() as control:
                    require(value(control, "SELECT pg_cancel_backend(%s)", pid), "no cancellation after WAIT")

            waits.append(pool.submit(cancel_active_probe))
            # The disposable driver gives the cancellation a deterministic SQL boundary.
            query(session._connection, "SELECT pg_sleep(20)")

    with ThreadPoolExecutor(max_workers=2) as pool:
        waits = []
        read_case(fixture, reader, "T31-cancel-after-wait", token, "CANCELLED", wait_ms=10000,
                  handler=cancel_between_wait_and_snapshot)
        require(len(waits) == 2, "cancellation did not reach the intended phase")
        for task in waits:
            task.result(timeout=20)
    read_case(fixture, reader, "T31-after-wait-fresh-retry", token)


def stale_snapshots(fixture, writer, reader):
    token = held_commit(fixture, writer, reader, "stale-snapshot")
    anchor = parse_exact_token(token)
    with fixture.client.open(reader.name) as session:
        connection = session._connection
        query(connection, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        before = value(connection, "SELECT pg_current_snapshot()::text")
        fixture.resume(reader)
        fixture.await_replay(reader, anchor.end, anchor.timeline)
        observation, local = BackendLease(session._backend).observe(token)
        declaration = fixture.client.authority_file.load()
        ready = coverage(declaration.authority, observation, anchor)
        require(ready == local == COVERED, (ready, local))
        snapshot, present = query(connection, """
            SELECT pg_current_snapshot()::text, EXISTS (
                SELECT FROM txanchor.capture_receipts WHERE request_id=%s
            )
        """, anchor.request)[0]
        require(before == snapshot and not present, "repeatable read control did not keep a stale snapshot")
        refused = session.protected_read(anchor.request, token, isolation="repeatable read")
        require(refused.outcome == "UNSUPPORTED" and refused.receipt is None, refused)
        query(connection, "ROLLBACK")
        fixture.trace("T20b", session)
        fixture.evidence.status("T20", initial_snapshot=before, reused_snapshot=snapshot,
                                missing_receipt=not present, candidate=refused.outcome)
        fixture.evidence.status("T20b", stale_transaction_coverage=ready, candidate=refused.outcome)
    read_case(fixture, reader, "T20b-fresh-snapshot", token, isolation="repeatable read")

    token = held_commit(fixture, writer, reader, "numeric-snapshot-control")
    anchor = parse_exact_token(token)
    sql_read = """
        WITH barrier AS MATERIALIZED(SELECT pg_advisory_xact_lock(%s))
        SELECT pg_current_snapshot()::text, pg_last_wal_replay_lsn()::text,
               EXISTS (SELECT FROM txanchor.capture_receipts WHERE request_id=%s)
        FROM barrier
    """
    with reader.connection() as control, reader.connection() as baseline:
        key = 74004
        query(control, "SELECT pg_advisory_lock(%s)", key)
        pid = baseline.get_backend_pid()
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(query, baseline, sql_read, key, anchor.request)
            try:
                fixture.wait(reader, lambda conn: value(conn, """
                    SELECT EXISTS(SELECT FROM pg_stat_activity WHERE pid=%s AND wait_event='advisory')
                """, pid), "numeric statement took its snapshot and waited for the barrier", timeout=15)
                fixture.resume(reader)
                fixture.await_replay(reader, anchor.end, anchor.timeline)
            finally:
                query(control, "SELECT pg_advisory_unlock(%s)", key)
            (snapshot, position, receipt), = result.result(timeout=15)
        require(lsn(position) >= anchor.end and not receipt, "single-statement numeric baseline lacked sensitivity")
        fixture.evidence.status("T36-numeric-snapshot", baseline="SATISFIED", receipt=receipt, snapshot=snapshot,
                                position=position, end=lsn_text(anchor.end))
    read_case(fixture, reader, "T36-after-numeric-control", token)


def advances_during_history(fixture, writer, reader):
    token = held_commit(fixture, writer, reader, "advances-during-history")
    anchor = parse_exact_token(token)
    phases = []

    def advance_between_samples(session, phase, details):
        if phase == "before_history" and details["stage"] == "initial" and not phases:
            with reader.connection() as control:
                phases.append(lsn(value(control, "SELECT pg_last_wal_replay_lsn()::text")))
            fixture.resume(reader)
            fixture.await_replay(reader, anchor.end, anchor.timeline)

    trace = read_case(fixture, reader, "T32-replay-reobserved", token, handler=advance_between_samples)
    initial = next(row["observation"] for row in trace if row["phase"] == "replay" and row["stage"] == "initial")
    require(phases[0] < anchor.end <= initial["completed"]["end"], "target did not advance between samples")


def authority_replacement(fixture, reader, token, policy):
    snapshots = []

    def replace_while_reading_history(session, phase, details):
        if phase == "before_history" and details["stage"] == "initial" and not snapshots:
            prior = fixture.client.authority_file.load()
            fixture.replace_declaration(policy)
            after = fixture.client.authority_file.load()
            snapshots.append((prior.revision, after.revision))
            require(prior.authority == after.authority and prior.revision != after.revision,
                    "same-content authority replacement was invisible")

    read_case(fixture, reader, "T32-authority-replaced", token, "TOPOLOGY_CHANGED",
              handler=replace_while_reading_history)
    require(len(snapshots) == 1, "authority was not replaced at the selected barrier")

