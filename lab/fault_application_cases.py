"""Receipt-independent controls for the shared consistency protocol."""

import random
import time
from dataclasses import asdict
from concurrent.futures import ThreadPoolExecutor

from capture_oracle import require
from lineage import parse_exact_token
from lineage_lab import advance
from record_verification import record_verified
from verify_application_profile import read_case, replay, sample


def application_boundaries(fixture, seed):
    rng = random.Random(seed)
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
    cases = [("inherited", common, 400, "SATISFIED"),
             ("stable-fork", lost, 400, "DIVERGED"),
             ("authority-replaced", lost, 400, "TOPOLOGY_CHANGED")]
    rng.shuffle(cases)
    for case, dependency, key, expected in cases:
        changes = []

        def changed(session, phase, fields):
            if case == "authority-replaced" and phase == "preliminary":
                before = fixture.app_client._reader.authority_file.load().revision
                fixture.replace_declaration(policy)
                changes.append(dict(at_ns=time.monotonic_ns(), before=before,
                                    after=fixture.app_client._reader.authority_file.load().revision))

        row = read_case(fixture, writer, reader, case, dependency, key, expected,
                        isolation=rng.choice(("read committed", "repeatable read")), handler=changed)
        with reader.connection() as conn:
            actual = fixture.row(conn, key)
        final = sample(reader)
        fixture.evidence.save("app-fault-observations", dict(case=case, changed=changes, actual=actual,
                              at_ns=time.monotonic_ns(), final=final))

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
                events.append(dict(start_ns=before, end_ns=time.monotonic_ns(), response=asdict(response),
                                   traces_before=traces_before, traces_after=len(session.trace), target=target,
                                   sampled_ns=sampled_ns))
        reader_session._session.handler = overlapping
        start = time.monotonic_ns()
        first = reader_session.read(common, 400)
        finish = time.monotonic_ns()
        reader_session._session.handler = None
        sequential = reader_session.read(horizon, 1400)
        fixture.evidence.save("app-ownership", dict(kind="read", start_ns=start, finished_ns=finish,
                                overlaps=events, first=asdict(first), sequential=asdict(sequential)))

    with fixture.app_client.open(writer=True) as writer_session:
        events = []

        def overlapping(session, phase, fields):
            if phase == "before_take" and not events:
                before = time.monotonic_ns()
                traces_before = len(session.trace)
                with ThreadPoolExecutor(max_workers=1) as pool:
                    response = pool.submit(writer_session.capture, "app-inner", "insert", 1501, 71).result(timeout=15)
                events.append(dict(start_ns=before, end_ns=time.monotonic_ns(), outcome=response.outcome,
                                    has_dependency=response.dependency is not None, traces_before=traces_before,
                                    traces_after=len(session.trace)))
        writer_session._session.handler = overlapping
        start = time.monotonic_ns()
        first = writer_session.capture("app-outer", "insert", 1500, 70)
        finish = time.monotonic_ns()
        require(first.outcome == "EXACT", "application capture owner failed")
        with writer.connection() as conn:
            record = record_verified(conn, parse_exact_token(first.dependency.token))
            actual = fixture.row(conn, 1500)
            inner = fixture.row(conn, 1501)
        fixture.evidence.save("app-ownership", dict(kind="capture", start_ns=start, finished_ns=finish,
                                overlaps=events, outcome=first.outcome, token=first.dependency.token,
                                record=asdict(record), outer=actual, inner=inner))
