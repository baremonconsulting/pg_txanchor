"""Promotion, authority and precise replay barriers for TXA-04."""

import json
import random
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict

from capture_oracle import query, require, value
from direct_fixture import REPLAY_BARRIER
from direct_stock_cases import held_commit, read_case, wait_for_query
from lineage import COVERED, Authority, History, Point, baselines, coverage, parse_exact_token
from lineage_lab import observe
from record_verification import VERIFIED, record_verified
from verify_lineage import initial_writer


def promotions(fixture):
    writer = fixture.init_writer("promotion-writer")
    base = fixture.backup(writer, "promotion-base")
    for barrier in ("waiting", "wait_finished", "before_history", "snapshot"):
        group = barrier.replace("_", "-")
        node = fixture.standby(base, f"promotion-{group}", upstream=writer)
        fixture.ready(node)
        fixture.declare(fixture.authority(writer, [node]), writer, [node])
        request = f"promote-{group}"
        case = f"T22-{group}"
        if barrier in {"waiting", "wait_finished"}:
            if barrier == "waiting":
                fixture.reconfigure_standby(node)
                fixture.wait(node, lambda conn: value(conn, "SELECT count(*) FROM pg_stat_wal_receiver") == 0,
                             "streaming stopped before generating the target commit")
                token = fixture.capture(request)
                anchor = parse_exact_token(token)
                with node.connection() as conn:
                    require(observe(node, conn).completed.end < anchor.end, "WAIT target was already replayed")
            else:
                token = held_commit(fixture, writer, node, request)
            wait_promotion(fixture, node, token, barrier, case)
        else:
            token = fixture.capture(request)
            anchor = parse_exact_token(token)
            fixture.await_replay(node, anchor.end, anchor.timeline)
            events = []

            def promote_at_phase(session, name, details):
                if name == barrier and not events:
                    events.append(name)
                    fixture.promote(node)

            read_case(fixture, node, case, token, "TOPOLOGY_CHANGED", handler=promote_at_phase,
                      isolation="repeatable read")
            require(events == [barrier], f"promotion missed {barrier}")
        fixture.stop(node)
    fixture.evidence.status("T22a", promoted_after_wait="success")


def wait_promotion(fixture, node, token, barrier, case):
    actions = []
    statuses = []
    with ThreadPoolExecutor(max_workers=1) as pool:
        def arrange_promotion(session, name, details):
            if name == "preliminary" and details["verdict"] == "BEHIND":
                pid = session._identity[2]

                def on_wait():
                    wait_for_query(fixture, node, pid, "WAIT FOR LSN%")
                    if barrier == "waiting":
                        fixture.promote(node)
                    else:
                        fixture.resume(node)

                actions.append(pool.submit(on_wait))
            if name == "wait_finished":
                statuses.append(details["status"])
                if barrier == "wait_finished":
                    require(statuses == ["success"], "target was promoted before the WAIT succeeded")
                    fixture.promote(node)

        read_case(fixture, node, case, token, "TOPOLOGY_CHANGED", wait_ms=15000, handler=arrange_promotion)
        require(len(actions) == 1, "promotion did not overlap an active WAIT")
        actions[0].result(timeout=30)
    expected = ["not in recovery"] if barrier == "waiting" else ["success"]
    require(statuses == expected, f"expected WAIT status {expected}, saw {statuses}")


def replay_barriers(fixture):
    old_writer, base, stale, prefix, _, common, lost, _ = initial_writer(fixture, random.Random(42001), 4, 2)
    fork = common[-1]
    marker = lost[0]
    new_writer = fixture.promote_archive(base, "authority-writer", prefix, fork)
    new_authority = fixture.authority(new_writer, [stale])
    old_authority = Authority(fork.system, fork.database, History(1), frozenset({stale.port}))
    fixture.declare(old_authority, old_writer, [stale])

    changed = []

    def change_authority(session, name, details):
        if name == "before_release":
            declaration = fixture.declare(new_authority, new_writer, [stale])
            changed.append(declaration["writer"])

    read_case(fixture, stale, "T18-authority-changed", fork.token, "TOPOLOGY_CHANGED",
              handler=change_authority)
    require(changed == [new_writer.name], "the authority was not changed to the promoted branch")
    read_case(fixture, stale, "T35-inside", fork.token, isolation="repeatable read")
    verify_in_flight(fixture, stale, new_authority, fork, marker)

    fixture.await_replay(stale, lost[-1].end, 1)
    read_case(fixture, stale, "T35-completed-outside", fork.token, "TOPOLOGY_CHANGED")
    fixture.stop(stale)

    child_token = fixture.capture("new-authoritative-branch")
    child = parse_exact_token(child_token)
    with new_writer.connection() as connection:
        commit = record_verified(connection, child)
    require(commit.outcome == VERIFIED, "could not independently decode the child COMMIT")
    fixture.evidence.save("authority-child", dict(token=child_token, record=asdict(commit)))
    recent_base = fixture.backup(new_writer, "new-authority-base")
    fixture.programs.run("authority-backup.log", "pg_verifybackup", recent_base)
    wal_ranges = json.loads((recent_base / "backup_manifest").read_text())["WAL-Ranges"]
    require(wal_ranges and child.timeline == new_authority.history.tli and
            all(item["Timeline"] == child.timeline for item in wal_ranges),
            "base backup WAL does not belong to the promoted writer's timeline")
    fixture.evidence.save("authority-backup", dict(timeline=child.timeline, wal_ranges=wal_ranges))
    eligible = fixture.standby(recent_base, "authority-standby", upstream=new_writer)
    fixture.ready(eligible)
    fixture.await_replay(eligible, child.end, child.timeline)
    fixture.declare(fixture.authority(new_writer, [eligible]), new_writer, [eligible])
    with eligible.connection() as connection:
        observed = observe(eligible, connection)
        receipts = {
            request: (operation, int(xid))
            for request, operation, xid in query(connection, """
                SELECT request_id, op_id, full_xid FROM txanchor.capture_receipts
                WHERE request_id = ANY(%s)
            """, [fork.request, marker.request, child.request])
        }
    require(receipts == {anchor.request: (f"op-{anchor.request}", anchor.xid)
                         for anchor in (fork, child)}, "promoted branch retained the wrong receipts")
    fixture.evidence.save("authority-receipts", dict(
        inherited=fork.request, excluded=marker.request, child=child.request,
        observation=asdict(observed), receipts=receipts))
    read_case(fixture, eligible, "T35-inherited-on-authority", fork.token)
    read_case(fixture, eligible, "authority-child-token", child_token)
    trace = read_case(fixture, eligible, "T35-lost-on-authority", marker.token, "DIVERGED")
    validation = next(row for row in trace if row["phase"] == "replay" and row["stage"] == "initial")
    require(validation["local_outcome"] == "HISTORY_UNKNOWN", "C validator did not find the excluding fork")


def verify_in_flight(fixture, stale, authority, fork, marker):
    witness = []
    armed = "SELECT public.injection_points_attach(%s, 'wait')"
    detached = "SELECT public.injection_points_detach(%s)"
    wakeup = "SELECT public.injection_points_wakeup(%s)"
    with stale.connection() as control:
        query(control, armed, REPLAY_BARRIER)
        try:
            def at_gate(session, phase, details):
                if phase != "pre_snapshot":
                    return
                require(details["observation"].completed == Point(fork.end, 1),
                        "the initial observation missed the inherited prefix")
                fixture.resume(stale)
                fixture.wait(stale, lambda conn: value(conn, """
                    SELECT EXISTS(SELECT FROM pg_stat_activity
                                  WHERE backend_type='startup' AND wait_event=%s)
                """, REPLAY_BARRIER), "replay stopped after redo and before publishing completion", timeout=15)
                observed = observe(stale, control)
                require(observed.completed == Point(fork.end, 1) and observed.started == Point(marker.end, 1),
                        "independent sample missed the in-flight marker COMMIT")
                require(coverage(authority, observed, fork) == COVERED,
                        "completed-only baseline did not accept the anchor")
                witness.append(observed)

            trace = read_case(fixture, stale, "T35-in-flight", fork.token, "TOPOLOGY_CHANGED", handler=at_gate,
                              isolation="repeatable read", witnesses=[marker.request])
            require(len(witness) == 1, "handler did not witness the replay barrier")
            held = next(row["receipts"] for row in trace if row["phase"] == "snapshot")
            validation = next(row for row in trace if row["phase"] == "replay" and row["stage"] == "release")
            require(validation["local_outcome"] == COVERED, "C validator did not observe local coverage")
            candidate = validation["observation"]
            observed = witness[0]
            comparisons = baselines(observed, fork)
            require(all(comparisons.values()), "the T35 baseline comparisons missed the visible commit")
            require(held[marker.request] == (marker.request, f"op-{marker.request}", marker.xid) and
                    held[fork.request] == (fork.request, f"op-{fork.request}", fork.xid),
                    "protected snapshot did not include both the marker and the surviving receipt")
            require(candidate["completed"] == {"end": observed.completed.end, "tli": observed.completed.tli} and
                    candidate["started"] == {"end": observed.started.end, "tli": observed.started.tli} and
                    candidate["backend"] != observed.backend,
                    "independent and candidate observations disagree or used the same backend")
            fixture.evidence.save("replay-barrier", dict(
                mode="injection-point", point=REPLAY_BARRIER, completed=observed.completed.end,
                started=observed.started.end, completed_tli=observed.completed.tli, started_tli=observed.started.tli,
                fork=fork.end, marker_end=marker.end, marker_receipt=held[marker.request],
                baselines=comparisons, completed_only="SATISFIED", candidate="TOPOLOGY_CHANGED"))
        finally:
            query(control, detached, REPLAY_BARRIER)
            if value(control, "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE wait_event=%s)", REPLAY_BARRIER):
                query(control, wakeup, REPLAY_BARRIER)

