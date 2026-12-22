"""Cluster, WAL and replay observations for the isolated TXA-03 lab."""

import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path

import psycopg2

from capture_boundaries import Programs, configure
from capture_oracle import (
    FLUSH_SQL, INSERT_SQL, LOW_XID, Lab, connect, lsn, lsn_text, need_oracle, query, require,
    settle_catalogs, value,
)
from lineage import (
    COVERED, Authority, HistoryError, Observation, Point, baselines, coverage, coverage_token,
    eligibility, history_bytes, parse_exact_token, parse_history, release, token_fields_only,
)
from record_verification import observe_records


DB = "postgres"
SEGMENT = 1 << 20
PORTS_PER_SEED = 24
_WAL = re.compile(r"[0-9A-F]{24}")
REPLAY_SQL = """
    SELECT (pg_control_system()).system_identifier,
           (SELECT oid FROM pg_database WHERE datname=current_database()),
           pg_backend_pid(), pg_is_in_recovery(), last_replayed_end_lsn,
           last_replayed_tli, replay_end_lsn, replay_end_tli,
           (SELECT received_tli FROM pg_stat_wal_receiver),
           current_setting('data_directory')
    FROM pg_stat_recovery
"""


@dataclass(frozen=True)
class Node:
    name: str
    data: Path
    port: int
    db: str = DB

    def connection(self, **options):
        return connect(self.port, self.db, f"txa3-{self.name}", **options)


class Fixture:
    def __init__(self, path, evidence, port, *, verify_records=False):
        self.path = path
        self.evidence = evidence
        self.programs = Programs(evidence)
        self.port = port
        self.port_limit = port + PORTS_PER_SEED
        self.running = {}
        self.verify_records = verify_records

    def allocate_port(self):
        require(self.port < self.port_limit, "seed exhausted its loopback port block")
        port = self.port
        self.port += 1
        return port

    def init_writer(self, name):
        node = Node(name, self.path / name, self.allocate_port())
        self.programs.run("cluster.log", "initdb", "--no-locale", "--encoding=UTF8",
                          "--auth-local=trust", "--auth-host=trust", "--wal-segsize=1",
                          "-D", node.data)
        configure(node.data, listen_addresses="127.0.0.1", port=node.port,
                  unix_socket_directories="", wal_level="replica", max_wal_senders=6,
                  wal_keep_size="64MB", autovacuum="off", checkpoint_timeout="1h",
                  hot_standby="on", synchronous_commit="on", fsync="on",
                  wal_retrieve_retry_interval="200ms", wal_receiver_status_interval="200ms",
                  recovery_target_timeline="latest")
        self.start(node)
        with node.connection() as conn:
            query(conn, "CREATE EXTENSION pg_txanchor")
            query(conn, "CREATE EXTENSION pg_walinspect")
            settle_catalogs(conn)
        return node

    def start(self, node):
        self.running[node.name] = node
        try:
            self.programs.start(node.data, node.name)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            output = self.evidence.path / f"{node.name}.log"
            log = output.read_text(errors="replace") if output.is_file() else ""
            markers = ("No space left on device", "Disk quota exceeded",
                       "Cannot allocate memory", "Address already in use", "Permission denied")
            failure = dict(node=node.name, port=node.port,
                           disk_free_bytes=shutil.disk_usage(node.data.parent).free,
                           log_markers=[marker for marker in markers if marker in log])
            print(json.dumps({"startup_failure": failure}), flush=True)
            try:
                self.evidence.save("startup-failure", failure)
            except OSError:
                pass  # The job log still has the diagnostic if the disk is full.
            raise

    def stop(self, node):
        status = subprocess.run([self.programs.bin / "pg_ctl", "-D", node.data, "status"],
                                stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT, timeout=10)
        if status.returncode == 0:
            self.programs.stop(node.data)
        else:
            require(status.returncode == 3, f"unknown pg_ctl status for {node.name}")
        self.running.pop(node.name, None)

    def close(self):
        for node in reversed(tuple(self.running.values())):
            self.stop(node)

    def backup(self, origin, name):
        data = self.path / name
        with origin.connection() as conn:
            role = value(conn, "SELECT current_user")
        self.programs.run("cluster.log", "pg_basebackup", "-D", data, "-h", "127.0.0.1",
                          "-p", origin.port, "-U", role, "-X", "stream", "-c", "fast")
        return data

    def copy_node(self, base, name, **options):
        node = Node(name, self.path / name, self.allocate_port())
        command = ["cp", "-a", "--reflink=auto", str(base), str(node.data)]
        self.evidence.save("commands", dict(argv=command))
        subprocess.run(command, check=True, timeout=60)
        configure(node.data, port=node.port, **options)
        return node

    def standby(self, base, name, archive=None, upstream=None, start=True):
        # A base backup taken after a targeted promotion inherits its recovery settings.
        node = self.copy_node(base, name, **recovery_options(archive, upstream),
                              recovery_target_xid="", recovery_target_timeline="latest",
                              recovery_target_action="pause")
        (node.data / "standby.signal").touch()
        self.evidence.save("nodes", dict(role="standby", target=name, port=node.port,
                          archive=str(archive) if archive else None,
                          upstream=upstream.name if upstream else None))
        if start:
            self.start(node)
        return node

    def promote_archive(self, base, name, archive, anchor):
        node = self.copy_node(base, name, **recovery_options(archive),
                              recovery_target_xid=str(anchor.xid & LOW_XID),
                              recovery_target_inclusive="on", recovery_target_action="promote",
                              recovery_target_timeline=str(anchor.timeline))
        (node.data / "recovery.signal").touch()
        self.evidence.save("nodes", dict(role="targeted promotion", target=name, port=node.port,
                          archive=str(archive), target_xid=anchor.xid & LOW_XID,
                          target_end=lsn_text(anchor.end)))
        self.start(node)
        self.ready(node, recovery=False)
        return node

    def ready(self, node, recovery=True):
        return self.wait(node, lambda c: value(c, "SELECT pg_is_in_recovery()") == recovery,
                         f"recovery role {recovery}")

    def wait(self, node, predicate, description, timeout=45):
        stop = time.monotonic() + timeout
        error = None
        while time.monotonic() < stop:
            try:
                with node.connection() as conn:
                    result = predicate(conn)
                    if result:
                        return result
            except psycopg2.OperationalError as exc:
                error = exc
            time.sleep(0.1)
        raise RuntimeError(f"BLOCKED: {node.name} did not reach {description}") from error

    def pause(self, node):
        with node.connection() as conn:
            query(conn, "SELECT pg_catalog.pg_wal_replay_pause()")
        self.wait(node, lambda conn: value(conn, "SELECT pg_catalog.pg_get_wal_replay_pause_state()") == "paused",
                  "paused replay")

    def await_replay(self, node, end, tli=None):
        def replayed(conn):
            status = observe(node, conn)
            return status if status.completed.end >= end and (tli is None or tli == status.completed.tli) else None

        return self.wait(node, replayed, f"replay {lsn_text(end)} on timeline {tli}")

    def reconfigure_standby(self, node, archive=None, upstream=None):
        options = recovery_options(archive, upstream)
        configure(node.data, **options)
        self.programs.run("cluster.log", "pg_ctl", "-D", node.data, "reload")
        self.wait(node, lambda c: all(value(c, f"SHOW {name}") == setting
                                     for name, setting in options.items()), "reload of recovery settings")
        self.evidence.save("nodes", dict(role="reconfigure standby", target=node.name,
                          archive=str(archive) if archive else None,
                          upstream=upstream.name if upstream else None))

    def seal(self, node, archive, timeline, end):
        """Copy the observed prefix, zeroing bytes after the exact cutoff in its tail segment."""
        archive.mkdir(exist_ok=True)
        last_segment = segment_name(timeline, end - 1)
        copied = []
        for source in sorted((node.data / "pg_wal").iterdir()):
            if (not _WAL.fullmatch(source.name) or source.name[:8] != f"{timeline:08X}" or
                    source.name > last_segment):
                continue
            target = archive / source.name
            raw = source.read_bytes()
            need_oracle(len(raw) == SEGMENT, f"unexpected size of {source}")
            if source.name == last_segment and end % SEGMENT:
                offset = end % SEGMENT
                raw = raw[:offset] + bytes(SEGMENT - offset)
            target.write_bytes(raw)
            copied.append((target.name, hashlib.sha256(raw).hexdigest()))
        need_oracle(copied and copied[-1][0] == last_segment, f"missing WAL through {lsn_text(end)}")
        for history in sorted((node.data / "pg_wal").glob("*.history")):
            shutil.copyfile(history, archive / history.name)
            copied.append((history.name, hashlib.sha256(history.read_bytes()).hexdigest()))
        self.evidence.save("wal-copies", dict(node=node.name, archive=str(archive), timeline=timeline,
                          through=lsn_text(end), files=copied))

    def authority(self, writer, readers):
        identified = Lab(self.evidence, writer.data, writer.port, writer.db)
        authority = Authority(identified.system, identified.db_oid,
                              read_history(writer.data / "pg_wal", identified.timeline),
                              frozenset(node.port for node in readers))
        self.evidence.save("authority", dict(writer=writer.name, system=authority.system,
                          database=authority.database, timeline=authority.history.tli,
                          forks=authority.history.forks, eligible=sorted(authority.endpoints)))
        return authority


def recovery_options(archive=None, upstream=None):
    restore = f'cp -- {shlex.quote(str(archive))}/%f "%p"' if archive else ""
    conninfo = f"host=127.0.0.1 port={upstream.port} application_name=txa3-stream" if upstream else ""
    return dict(restore_command=restore, primary_conninfo=conninfo)


def segment_name(tli, position):
    log, seg = divmod(position // SEGMENT, 2**32 // SEGMENT)
    return f"{tli:08X}{log:08X}{seg:08X}"


def read_history(directory, tli):
    return parse_history(tli, history_bytes(directory, tli))


def observe(node, connection, history_dir=None, unsupported=False):
    row, = query(connection, REPLAY_SQL)
    system, database, pid, recovery, completed, complete_tli, started, start_tli, receiver, data = row
    require(Path(data).resolve() == node.data.resolve(), f"wrong endpoint connected for {node.name}")
    history = None
    if complete_tli and start_tli:
        try:
            history = read_history(history_dir or node.data / "pg_wal", max(complete_tli, start_tli))
        except HistoryError:
            pass
    return Observation(node.port, system, database, history, Point(lsn(completed) if completed else 0,
                        complete_tli or 0), Point(lsn(started) if started else 0, start_tli or 0),
                       receiver, recovery, pid, unsupported)


def decode(lab, observer, attempts, start, end):
    lab.verify(observer, attempts, start, end)
    return [parse_exact_token(attempt.token) for attempt in attempts]


def add_anchors(lab, seed, label, count):
    with lab.connect() as writer, lab.connect() as observer:
        lab.warm(writer)
        before = value(observer, INSERT_SQL)
        attempts = [lab.positive(writer, observer, "lineage", f"{label}-{i:03d}",
                                 savepoints=seed.randrange(2), payload="z" * seed.randrange(13, 420))
                    for i in range(count)]
        return decode(lab, observer, attempts, before, value(observer, FLUSH_SQL))


def advance(node, end):
    """Advance the writer's WAL on its current branch beyond a recorded LSN."""
    with node.connection() as conn:
        for _ in range(64):
            if lsn(value(conn, FLUSH_SQL)) > end:
                return
            value(conn, "SELECT pg_logical_emit_message(false,'txa3-advance',repeat('x', 8192))")
            value(conn, "SELECT pg_switch_wal()")
    need_oracle(False, f"{node.name} could not advance beyond {lsn_text(end)}")


def observational_read(fixture, label, node, authority, anchors, expected, *, gate=None,
                       history_dir=None, unsupported=False, marker=None, missing_receipts=False,
                       log_case=True, compare_v1=False):
    """Measure protected rows and the release decision in the controlled lab."""
    with node.connection() as conn:
        before = observe(node, conn, history_dir, unsupported)
        initial = [coverage(authority, before, anchor) if anchor.watermark else
                   coverage_token(authority, before, anchor.token) for anchor in anchors]
        reference_read = getattr(fixture, "reference_read", None)
        if reference_read is not None:
            reference_read(label, node, authority, anchors, expected, before=before, gate=gate,
                           history_dir=history_dir, unsupported=unsupported, marker=marker,
                           missing_receipts=missing_receipts)
        elif gate:
            gate()
        query(conn, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        snapshot, time_seen = query(conn, "SELECT pg_current_snapshot()::text, clock_timestamp()::text")[0]
        requests = [a.request for a in anchors]
        if marker:
            requests.append(marker.request)
        if missing_receipts:
            require(value(conn, "SELECT to_regclass('txanchor.capture_receipts')") is None,
                    "the replacement database still has the old receipt table")
        rows = ({} if missing_receipts else
                {req: (op, int(top)) for req, op, top in query(conn, """
                    SELECT request_id, op_id, full_xid FROM txanchor.capture_receipts
                    WHERE request_id=ANY(%s)
                    """, requests)})
        after = observe(node, conn, history_dir, unsupported)
        independent = None
        if marker:
            with node.connection() as stats_conn:
                independent = observe(node, stats_conn)
            require((after.completed, after.started) == (independent.completed, independent.started),
                    "independent replay sample changed during gate")
            need_oracle(rows.get(marker.request) == (f"op-{marker.request}", marker.xid),
                        "T35 marker not visible in the protected snapshot")
        query(conn, "COMMIT")
    outcomes = []
    for anchor, pre in zip(anchors, initial, strict=True):
        actual = release(authority, before, after, anchor, pre_snapshot=pre)
        want = expected(anchor) if callable(expected) else expected
        receipt = rows.get(anchor.request)
        recorded = receipt == (f"op-{anchor.request}", anchor.xid)
        comparison = baselines(after, anchor)
        comparison["completed_only"] = (pre == COVERED and
                                        coverage(authority, after, anchor) == COVERED)
        if compare_v1:
            comparison["token_fields_only"] = token_fields_only(authority, before, after, anchor)
        item = dict(request=anchor.request, actual=actual, expected=want,
                    origin=anchor.timeline, xid=anchor.xid, start=anchor.start,
                    end=anchor.end, receipt=receipt, baseline=comparison)
        outcomes.append(item)
        if actual != want or (actual == "SATISFIED" and not recorded):
            fixture.evidence.save("failed-observation", dict(case=label, target=node.name,
                                  before=asdict(before), after=asdict(after), observation=item))
            require(False, f"{label} wanted {want} for {anchor.request}; got {actual}, receipt={receipt}")
    scope = dict(system=authority.system, database=authority.database,
                 history=asdict(authority.history), endpoints=sorted(authority.endpoints))
    fixture.evidence.save("observations", dict(case=label, target=node.name, authority=scope,
                          before=asdict(before), after=asdict(after), observations=outcomes, snapshot=snapshot,
                          snapshot_time=time_seen, marker=marker.request if marker else None,
                          marker_receipt=rows.get(marker.request) if marker else None,
                          replay_oracle=asdict(independent) if independent else None))
    if log_case:
        fixture.evidence.status(label, count=len(anchors), target=node.name)
    if fixture.verify_records:
        observe_records(fixture.evidence, label, node, anchors, outcomes)
    return before, after, outcomes


@contextmanager
def replay_breakpoint(fixture, node, label, end, *, preceding_end=None):
    """Stop only a verified disposable startup process at a pinned PG19 source line."""
    source = Path(os.environ["TXA3_PG_SRC"])
    file = source / "src/backend/access/transam/xlogrecovery.c"
    raw = file.read_text()
    landmark = ("Update shared replayEndRecPtr before replaying this record" if preceding_end is not None else
                "Update lastReplayedEndRecPtr after this record has been successfully")
    after = raw.index(landmark)
    line = raw[:raw.index("SpinLockAcquire(&XLogRecoveryCtl->info_lck);", after)].count("\n") + 1
    postmaster = int((node.data / "postmaster.pid").read_text().splitlines()[0])
    children = Path(f"/proc/{postmaster}/task/{postmaster}/children").read_text().split()
    ids = []
    for child in children:
        proc = Path("/proc") / child
        try:
            command = (proc / "cmdline").read_bytes()
            status = (proc / "status").read_text()
            status_parent = re.search(r"^PPid:\s+(\d+)$", status, re.M)
            if (b": startup " in command or b": startup\x00" in command) and status_parent and (
                    int(status_parent[1]) == postmaster):
                require(os.path.samefile(proc / "exe", fixture.programs.bin / "postgres"),
                        "unexpected startup executable")
                ids.append(int(child))
        except (FileNotFoundError, ProcessLookupError):
            continue
    need_oracle(len(ids) == 1, f"could not identify the isolated startup of {node.name}")
    state = fixture.path / f"gdb-{label}"
    state.mkdir()
    ready, reached, released = (state / name for name in ("ready", "reached", "release"))
    gdb = os.environ.get("TXA3_GDB", "gdb")
    # Use published fields because the optimized stock build can elide xlogreader at these lines.
    field, pointer = (("lastReplayedEndRecPtr", preceding_end) if preceding_end is not None else
                      ("replayEndRecPtr", end))
    instructions = state / "gate.gdb"
    wait = shlex.join(["timeout", "30s", "sh", "-c",
                       f"while test ! -f {shlex.quote(str(released))}; do sleep .05; done"])
    instructions.write_text(
        "handle SIGHUP SIGUSR1 SIGUSR2 nostop noprint pass\n"
        f"directory {file.parent}\n"
        f"break xlogrecovery.c:{line} if XLogRecoveryCtl->{field} == {pointer}\n"
        "commands 1\n"
        'printf "Reached approved replay breakpoint\\n"\n'
        "bt 3\n"
        f"shell touch {shlex.quote(str(reached))}\n"
        f"shell {wait}\n"
        "detach\n"
        "quit\n"
        "end\n"
        f"shell touch {shlex.quote(str(ready))}\n"
        "continue\n"
    )
    command = shlex.split(os.environ.get("TXA3_GDB_PREFIX", "")) + [gdb, "--batch", "--nx",
              "-iex", "set auto-load off", "-iex", "set debuginfod enabled off",
              "-p", str(ids[0]), "-x", str(instructions)]
    fixture.evidence.save("debugger", dict(node=node.name, pid=ids[0], end=lsn_text(end),
                          label=label, line=line, field=field, pointer=lsn_text(pointer), argv=command))
    logfile = fixture.evidence.path / f"gdb-{label}.log"
    with logfile.open("w") as log:
        proc = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        def until(path):
            limit = time.monotonic() + 40
            while not path.exists() and proc.poll() is None and time.monotonic() < limit:
                time.sleep(0.05)
            need_oracle(path.exists(), f"debugger gate {path.name} missed for {label}; see {logfile}")
        try:
            until(ready)
            yield lambda: until(reached)
        finally:
            released.touch()
            try:
                proc.wait(timeout=45)
            except subprocess.TimeoutExpired:
                proc.terminate()
                proc.wait(timeout=5)
            log.flush()
            fixture.evidence.save("debugger-result", dict(label=label, pid=ids[0],
                                  exit_code=proc.returncode, reached=reached.exists(),
                                  log_sha256=hashlib.sha256(logfile.read_bytes()).hexdigest()))
    need_oracle(proc.returncode == 0 and reached.exists(), f"debugger gate incomplete for {label}")
