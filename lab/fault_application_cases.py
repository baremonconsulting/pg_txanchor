"""Receipt-independent controls for the shared consistency protocol."""

import time
from dataclasses import asdict
from concurrent.futures import ThreadPoolExecutor

from capture_oracle import require
from direct_fixture import served
from fault_schedule import plan
from lineage import parse_exact_token
from lineage_lab import advance
from record_verification import record_verified
from verify_application_profile import read_case, replay, sample


def application_boundaries(fixture, seed):
    schedule = plan("application", seed)
    fixture.evidence.save("schedule", dict(group="application", seed=seed, plan=schedule))
    old = fixture.init_writer("original")
    fixture.declare(fixture.authority(old, []), old, [])
    base = fixture.backup(old, "base")
    common = fixture.capture_app(old, "common", "insert", 400, 50)
    fork = parse_exact_token(common.token)
    prefix = fixture.path / "prefix"
    fixture.seal(old, prefix, fork.timeline, fork.end)
    lost = fixture.capture_app(old, "lost", "update", 400, 51)
    fixture.stop(old)
    writer = fixture.promote_archive(base, "designated", prefix, fork)
    authority = fixture.authority(writer, [])
    fixture.declare(authority, writer, [])
    advance(writer, parse_exact_token(lost.token).end)
    horizon = fixture.capture_app(writer, "horizon", "insert", 1400, 60)
    marker = fixture.capture_app(writer, "marker", "insert", 1401, 61)
    reader_base = fixture.backup(writer, "designated-base")
    reader = fixture.standby(reader_base, "reader", upstream=writer)
    fixture.ready(reader)
    replay(fixture, reader, marker)
    policy = fixture.declare(fixture.authority(writer, [reader]), writer, [reader])
    fixture.evidence.save("app-fork", dict(fork_token=common.token, excluded_token=lost.token,
                          history=asdict(authority.history)))
    cases = {"inherited": (common, "SATISFIED"), "stable-fork": (lost, "DIVERGED"),
             "authority-replaced": (lost, "TOPOLOGY_CHANGED")}
    for entry in schedule:
        case, key = entry["case"], 400
        dependency, expected = cases[case]
        changes = []

        def changed(session, phase, fields):
            if case == "authority-replaced" and phase == "preliminary":
                before = fixture.app_client._reader.authority_file.load()
                # A material change: the operator withdraws the reader.
                fixture.declare(fixture.authority(writer, []), writer, [])
                after = fixture.app_client._reader.authority_file.load()
                changes.append(dict(at_ns=time.monotonic_ns(), before=before.revision, after=after.revision,
                                    readers_before=sorted(before.authority.endpoints),
                                    readers_after=sorted(after.authority.endpoints)))

        row = read_case(fixture, writer, reader, case, dependency, key, expected,
                        isolation=entry["isolation"], handler=changed)
        with reader.connection() as conn:
            actual = fixture.row(conn, key)
        final = sample(reader)
        fixture.evidence.save("app-fault-observations", dict(case=case, changed=changes, actual=actual,
                              at_ns=time.monotonic_ns(), final=final))
        fixture.replace_declaration(policy)

    with fixture.app_client.open(reader.name) as reader_session:
        events = []

        def overlapping(session, phase, fields):
            if phase == "before_release" and not events:
                before = time.monotonic_ns()
                traces_before = len(session.trace)
                target = sample(reader)
                sampled_ns = time.monotonic_ns()
                with ThreadPoolExecutor(max_workers=1) as pool:
                    response = pool.submit(reader_session.read, horizon, 1400).result(timeout=15)
                events.append(dict(start_ns=before, end_ns=time.monotonic_ns(),
                                   response=served(session, response, "rows", since=traces_before),
                                   traces_before=traces_before, traces_after=len(session.trace), target=target,
                                   sampled_ns=sampled_ns))
        reader_session._session.handler = overlapping
        start = time.monotonic_ns()
        direct = reader_session._session
        first = served(direct, reader_session.read(common, 400), "rows")
        finish = time.monotonic_ns()
        direct.handler, steps = None, len(direct.trace)
        sequential = served(direct, reader_session.read(horizon, 1400), "rows", since=steps)
        fixture.evidence.save("app-ownership", dict(
            kind="read", start_ns=start, finished_ns=finish, overlaps=events, first=first, sequential=sequential))

    with fixture.app_client.open(writer=True) as writer_session:
        events = []

        def overlapping(session, phase, fields):
            if phase == "before_take" and not events:
                before = time.monotonic_ns()
                traces_before = len(session.trace)
                with ThreadPoolExecutor(max_workers=1) as pool:
                    response = pool.submit(writer_session.capture, "app-inner", "insert", 1501, 71).result(timeout=15)
                events.append(dict(served(session, response, since=traces_before), start_ns=before,
                                    end_ns=time.monotonic_ns(), has_dependency=response.dependency is not None,
                                    traces_before=traces_before, traces_after=len(session.trace)))
        writer_session._session.handler = overlapping
        start = time.monotonic_ns()
        first = writer_session.capture("app-outer", "insert", 1500, 70)
        finish = time.monotonic_ns()
        require(first.outcome == "EXACT", "application capture owner failed")
        with writer.connection() as conn:
            record = record_verified(conn, parse_exact_token(first.dependency.token))
            actual = fixture.row(conn, 1500)
            inner = fixture.row(conn, 1501)
        fixture.evidence.save("app-ownership", dict(served(writer_session._session, first), kind="capture",
                                start_ns=start, finished_ns=finish, overlaps=events, token=first.dependency.token,
                                record=asdict(record), outer=actual, inner=inner))
