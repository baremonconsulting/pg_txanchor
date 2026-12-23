"""Prove T12a and T12b against decoded WAL and paused inclusive recovery."""

import hashlib
import itertools
import os
import re
import shlex
import shutil
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

import psycopg2

from capture_oracle import (
    INSERT_SQL, LOW_XID, WAL_SHORT_HEADER, WAL_LONG_HEADER, Evidence, Lab, connect,
    lsn, lsn_text, need_oracle, query, require, settle_catalogs, value, xid,
)
from loopback_ports import check_ports


class Programs:
    def __init__(self, evidence):
        self.evidence = evidence
        pg_config = Path(os.environ["PG_CONFIG"]).resolve(strict=True)
        self.bin = Path(subprocess.check_output([pg_config, "--bindir"], text=True).strip())

    def run(self, log, program, *args):
        argv = [str(self.bin / program), *(str(arg) for arg in args)]
        self.evidence.save("commands", dict(argv=argv, log=log))
        with (self.evidence.path / log).open("a") as out:
            subprocess.run(argv, stdout=out, stderr=subprocess.STDOUT, check=True, timeout=180)

    def start(self, data, name):
        self.run("pg-ctl.log", "pg_ctl", "-D", data, "-l", self.evidence.path / f"{name}.log",
                 "-w", "-t", "60", "start")

    def stop(self, data, mode="fast"):
        self.run("pg-ctl.log", "pg_ctl", "-D", data, "-m", mode, "-w", "-t", "60", "stop")

    @contextmanager
    def server(self, data, name):
        self.start(data, name)
        try:
            yield
        finally:
            self.stop(data)


def configure(data, **options):
    with (data / "postgresql.auto.conf").open("a") as config:
        for name, value in options.items():
            quoted = str(value).replace("\\", "\\\\").replace("'", "''")
            config.write(f"{name} = '{quoted}'\n")


def new_cluster(programs, root, port, name, **options):
    data = root / name
    programs.run("initdb.log", "initdb", "--no-locale", "--encoding=UTF8",
                 "--auth-local=trust", "--auth-host=trust", "-D", data)
    configure(data, listen_addresses="127.0.0.1", port=port, unix_socket_directories="",
              wal_level="replica", autovacuum="off", checkpoint_timeout="1h",
              wal_keep_size="128MB", **options)
    return data


class Geometry:
    """Map physical LSNs to PG19 usable WAL positions on the x86-64 build."""

    ALIGNMENT = 8
    SHORT_HEADER = WAL_SHORT_HEADER
    LONG_HEADER = WAL_LONG_HEADER
    RECORD_HEADER = 24
    MESSAGE_HEADER = 24

    def __init__(self, lab):
        self.segment_size = lab.segment_size
        self.page_size = lab.page_size
        self.data_per_page = self.page_size - self.SHORT_HEADER
        self.extra_first_header = self.LONG_HEADER - self.SHORT_HEADER
        self.data_per_segment = (self.segment_size // self.page_size * self.data_per_page -
                                 self.extra_first_header)

    def usable(self, pointer):
        seg, in_seg = divmod(pointer, self.segment_size)
        page, in_page = divmod(in_seg, self.page_size)
        previous = page * self.data_per_page - (self.extra_first_header if page else 0)
        header = self.SHORT_HEADER if page else self.LONG_HEADER
        return seg * self.data_per_segment + previous + max(in_page - header, 0)


PREFIX = "txa2-boundary-padding"


def emit_padding(conn, length):
    return lsn(value(conn, "SELECT pg_logical_emit_message(false, %s, repeat('x', %s))",
                     PREFIX, length))


def padding_length(geometry, aligned_bytes):
    # xloginsert uses a 2-byte main-data header through length 255 and
    # a 5-byte header for longer messages (including their prefix).
    fixed_data = geometry.MESSAGE_HEADER + len(PREFIX) + 1
    for data_header, short in ((2, True), (5, False)):
        upper = aligned_bytes - geometry.RECORD_HEADER - data_header - fixed_data
        for payload in range(upper, max(-1, upper - geometry.ALIGNMENT), -1):
            if (fixed_data + payload <= 255) == short:
                return payload
    raise RuntimeError(f"unable to construct a {aligned_bytes}-byte padding record")


def pad_to(writer, observer, geometry, target, min_pad):
    here = geometry.usable(lsn(value(observer, INSERT_SQL)))
    require((target - here) % geometry.ALIGNMENT == 0, "target is off the WAL alignment grid")
    while here < target:
        remaining = target - here
        require(remaining >= min_pad, f"padding record cannot fit in {remaining} bytes")
        chunk = min(remaining, 1 << 20)
        if 0 < remaining - chunk < min_pad:
            chunk = remaining - min_pad
        observed = geometry.usable(emit_padding(writer, padding_length(geometry, chunk)))
        require(observed == here + chunk, f"WAL padding mismatch: {here=} {chunk=} {observed=}")
        here = observed


def sample(lab, writer, observer, geometry, counter, application):
    pre_lsn = value(observer, INSERT_SQL)
    if application:
        a = lab.attempt(writer, "boundary-application-candidate", f"app-bnd-{next(counter):04d}",
                        receipt=False)
        lab.begin(writer, a)
        require(query(writer, "INSERT INTO application_boundary VALUES (%s,%s,%s)",
                      a.request, a.operation, "x" * 100) == 1, "boundary application INSERT failed")
        a.top = xid(writer)
        query(writer, "COMMIT")
        lab.take(writer, observer, a)
        require(value(observer, "SELECT op FROM application_boundary WHERE request_id=%s",
                      a.request) == a.operation, "boundary application operation missing")
    else:
        a = lab.positive(writer, observer, "boundary-candidate", f"bnd-{next(counter):04d}",
                         payload="x" * 100)
    wal = lab.verify(observer, [a], pre_lsn, a.flush)
    commit, = (r for r in wal if r[4] == "COMMIT" and r[2] == (a.top & LOW_XID))
    start, end = map(lsn, commit[:2])
    before = geometry.usable(lsn(pre_lsn))
    lab.evidence.save("alignment", dict(
        request=a.request, input=pre_lsn, record_start=commit[0], record_end=commit[1],
        dml_bytes=geometry.usable(start) - before,
        through_commit_bytes=geometry.usable(end) - before))
    return a, before, commit


def aligned_commit(lab, writer, observer, geometry, counter, minimum, calibration, case, application):
    stride = geometry.page_size if case == "T12a" else geometry.segment_size
    for _ in range(10):
        _, old_before, old_record = calibration
        begin, end = map(lsn, old_record[:2])
        distance = (geometry.usable(end if case == "T12a" else begin) -
                    old_before)
        current_lsn = lsn(value(observer, INSERT_SQL))
        goal = (current_lsn // stride + 1) * stride
        while True:
            target = geometry.usable(goal) - distance
            if case == "T12b":
                target -= geometry.ALIGNMENT  # COMMIT starts 8 bytes before the segment end.
            good_page = case == "T12b" or goal % geometry.segment_size != 0
            if good_page and target - geometry.usable(current_lsn) >= minimum:
                break
            goal += stride
        pad_to(writer, observer, geometry, target, minimum)
        calibration = sample(lab, writer, observer, geometry, counter, application)
        attempt, _, record = calibration
        start, end = map(lsn, record[:2])
        lab.evidence.save("alignment-targets", dict(case=case, application=application, target=lsn_text(goal),
                               request=attempt.request, start=record[0], end=record[1]))
        if (case == "T12a" and end == goal and start < goal or
                case == "T12b" and start < goal < end):
            return attempt, record
    raise RuntimeError(f"BLOCKED: {case} missed the required COMMIT geometry")


def copy_wal(primary, archive, timeline, last_segment):
    pattern = re.compile(rf"{timeline:08X}[A-F0-9]{{16}}")
    for segment in sorted((primary / "pg_wal").iterdir()):
        if pattern.fullmatch(segment.name) and segment.name <= last_segment:
            shutil.copyfile(segment, archive / segment.name)
    files = sorted(archive.iterdir())
    need_oracle(files and files[-1].name == last_segment, f"missing archived WAL {last_segment}")
    with (archive / "SHA256SUMS").open("w") as sums:
        for file in files:
            with file.open("rb") as stream:
                sums.write(f"{hashlib.file_digest(stream, 'sha256').hexdigest()}  {file.name}\n")


def prove_recovery(programs, lab, root, base, archive, port, case, attempt, commit, application):
    data = root / case
    argv = ["cp", "-a", "--reflink=auto", str(base), str(data)]
    lab.evidence.save("commands", dict(argv=argv))
    subprocess.run(argv, check=True, timeout=180)
    restore = f"cp -- {shlex.quote(str(archive))}/%f \"%p\""
    configure(data, port=port, restore_command=restore, hot_standby="on",
              recovery_target_xid=str(attempt.top & LOW_XID), recovery_target_inclusive="on",
              recovery_target_action="pause", recovery_target_timeline=lab.timeline)
    (data / "recovery.signal").touch()
    lab.evidence.save("recovery-config", dict(case=case, data_dir=str(data), port=port,
                       restore_command=restore, xid=attempt.top & LOW_XID,
                       timeline=lab.timeline, inclusive=True, action="pause"))

    log = f"{case}-waldump.log"
    try:
        programs.run(log, "pg_waldump", "--path", archive, "--timeline", lab.timeline,
                     "--start", commit[0], "--xid", attempt.top & LOW_XID, "--rmgr=Transaction",
                     "--limit=1")
    except subprocess.SubprocessError as error:
        raise RuntimeError(f"BLOCKED: {case} pg_waldump failed; see {log}") from error
    dump = (lab.evidence.path / log).read_text()
    need_oracle(f"lsn: {int(commit[0].split('/')[0], 16):X}/{int(commit[0].split('/')[1], 16):08X}" in dump
                and "desc: COMMIT" in dump, f"{case} pg_waldump did not cross-check the COMMIT")

    deadline = time.monotonic() + 90
    with programs.server(data, f"{case}-recovery"):
        while time.monotonic() < deadline:
            try:
                with connect(port, lab.database) as standby:
                    paused = value(standby, """
                        SELECT pg_is_in_recovery() AND pg_get_wal_replay_pause_state() = 'paused'
                        """)
                    if paused:
                        witness = (
                            "SELECT op FROM application_boundary WHERE request_id=%s" if application else
                            "SELECT full_xid::text FROM txanchor.capture_receipts WHERE request_id=%s"
                        )
                        row, = query(standby, f"""
                            SELECT last_replayed_end_lsn, last_replayed_tli,
                                   (pg_control_system()).system_identifier,
                                   ({witness}), current_setting('data_directory')
                            FROM pg_stat_recovery
                            """, attempt.request)
                        end, timeline, system, replayed_write, actual_data_dir = row
                        lab.evidence.save("boundary-replay", dict(
                            case=case, token=attempt.token, xid=attempt.top, expected_end=commit[1],
                            replayed_end=end, replayed_tli=timeline, system=system,
                            witness=replayed_write, application=application, data_dir=actual_data_dir))
                        require(lsn(end) == lsn(commit[1]) and timeline == lab.timeline and
                                system == lab.system and
                                replayed_write == (attempt.operation if application else str(attempt.top)) and
                                Path(actual_data_dir).resolve() == data.resolve(),
                                f"{case}: targeted replay did not match WAL end and logged data: {row}")
                        lab.evidence.status(case, commit_start=commit[0], commit_end=commit[1],
                                            replay_end=end, timeline=timeline)
                        return
            except psycopg2.OperationalError:
                # Connections can be refused until hot standby reaches consistency.
                pass
            time.sleep(0.1)
    raise RuntimeError(f"BLOCKED: {case} recovery pause at the inclusive target was unobserved")


def main(application=False):
    port = int(os.environ["PRIMARY_PORT"]) + 30
    # The writer listens on port; the T12a and T12b recoveries on port + 1 and port + 2.
    check_ports((port, port + 1, port + 2))
    evidence = Evidence(os.environ["TXA2_RUN_DIR"])
    programs = Programs(evidence)
    root = Path(tempfile.mkdtemp(prefix="txa2-boundary.", dir=os.environ["LAB_ROOT"]))
    data = new_cluster(programs, root, port, "writer", fsync="on",
                       synchronous_commit="on", max_wal_senders=3)
    archive = root / "archive"
    archive.mkdir()
    base = root / "base"
    with programs.server(data, "boundary-writer"):
        with connect(port, "postgres") as admin:
            query(admin, "CREATE DATABASE txanchor_boundary")
        with connect(port, "txanchor_boundary") as admin:
            query(admin, "CREATE EXTENSION pg_txanchor")
            if application:
                query(admin, """
                    CREATE TABLE application_boundary(request_id text PRIMARY KEY, op text, payload text)
                """)
            login = value(admin, "SELECT current_user")
        lab = Lab(evidence, data, port, "txanchor_boundary")
        with lab.connect() as control:
            settle_catalogs(control)
        programs.run("basebackup.log", "pg_basebackup", "-h", "127.0.0.1", "-p", port,
                     "-U", login, "-D", base, "-X", "stream", "-c", "fast")
        geometry = Geometry(lab)
        counter = itertools.count()
        with lab.connect() as writer, lab.connect() as observer:
            lab.warm(writer)
            first = lsn(value(observer, INSERT_SQL))
            minimum = geometry.usable(emit_padding(writer, 0)) - geometry.usable(first)
            require(minimum > 0 and minimum % geometry.ALIGNMENT == 0, "invalid padding calibration")
            calibration = sample(lab, writer, observer, geometry, counter, application)
            page = aligned_commit(lab, writer, observer, geometry, counter, minimum,
                                  calibration, "T12a", application)
            segment = aligned_commit(lab, writer, observer, geometry, counter, minimum,
                                     calibration, "T12b", application)
            last_segment = value(observer, "SELECT pg_walfile_name(%s)", segment[1][1])
            value(observer, "SELECT pg_switch_wal()")
        copy_wal(data, archive, lab.timeline, last_segment)
    for port_offset, case, target in ((1, "T12a", page), (2, "T12b", segment)):
        label = f"{case}-application" if application else case
        prove_recovery(programs, lab, root, base, archive, port + port_offset, label, *target,
                       application=application)
    print(f"T12a and T12b validated using retained clusters in {root}")


if __name__ == "__main__":
    main()
    main(application=True)
