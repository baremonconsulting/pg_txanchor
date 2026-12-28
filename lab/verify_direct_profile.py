#!/usr/bin/env python3
"""Qualify the pinned direct physical profile with a single reproducible run."""

import argparse
import hashlib
import json
import os
import platform
import shlex
import subprocess
import sys
import time
from pathlib import Path

from issuing_lineage_schedule import QUALIFICATION, SEEDS as LINEAGE_SEEDS
from runtime_diagnostics import PHASES, TRIAL_COUNT, public_failure_summary
from scan_server_logs import log_files

PG_COMMIT = "5c839a2a08b9b87a349be97371fac6c5a2873b10"
PG_TAG = "REL_19_0"
TLC_SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
SEED = 43002
RUNS = 20
COUNT = 100
CYCLES = 1000
RUNTIME_SEED = 44011
ADDITIONAL_RUNTIME_SEED = 44012
FAULT_SEEDS = (19001, 19002)


class QualificationBlocked(RuntimeError):
    """The required evidence for a qualification phase is incomplete."""


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def output(*command, cwd=None, env=None):
    return subprocess.check_output(command, cwd=cwd, env=env, text=True).strip()


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def run(log, command, *, cwd, env, stdout=None):
    """Keep commands, tool output and fixture details in private evidence."""
    with log.open("ab") as stream:
        stream.write(("\n$ " + shlex.join(map(str, command)) + "\n").encode())
        stream.flush()
        if stdout is None:
            result = subprocess.run(command, cwd=cwd, env=env, stdout=stream,
                                    stderr=subprocess.STDOUT)
        else:
            with stdout.open("wb") as result_file:
                result = subprocess.run(command, cwd=cwd, env=env, stdout=result_file,
                                        stderr=stream)
        stream.write(f"\nexit_status={result.returncode}\n".encode())
        result.check_returncode()


def pinned_tree(source, revision):
    actual = output("git", "-C", source, "rev-parse", "HEAD")
    if actual != revision or output("git", "-C", source, "status", "--porcelain"):
        raise RuntimeError("expected a clean source checkout at the requested revision")
    return output("git", "-C", source, "rev-parse", "HEAD^{tree}")


def source_entries(source, revision):
    """Enumerate regular files and their committed Git modes and blob IDs."""
    entries = subprocess.check_output(["git", "-C", source, "ls-tree", "-r", "-z", revision])
    for entry in entries.split(b"\0"):
        if not entry:
            continue
        metadata, raw_path = entry.split(b"\t", 1)
        mode, kind, identity = metadata.split()
        path = os.fsdecode(raw_path)
        if mode not in {b"100644", b"100755"} or kind != b"blob" or "\n" in path or "\r" in path:
            raise RuntimeError("unsupported source manifest entry")
        yield path, mode, identity


def source_manifest(source, revision=None):
    """Hash the committed blobs, independently of the working tree and index."""
    revision = revision if revision is not None else output("git", "-C", source, "rev-parse", "HEAD")
    lines = []
    for path, _, identity in source_entries(source, revision):
        committed = subprocess.check_output(["git", "-C", source, "cat-file", "blob", identity])
        lines.append(f"{hashlib.sha256(committed).hexdigest()}  {path}\n")
    return "".join(lines)


def snapshot(source, revision, target, env=None):
    """Export a pinned tree into a new directory, without modifying its checkout."""
    target.mkdir()
    with subprocess.Popen(["git", "-C", source, "archive", "--format=tar", revision],
                          stdout=subprocess.PIPE, env=env) as archive:
        try:
            subprocess.run(["tar", "-xf", "-", "-C", target], stdin=archive.stdout,
                           env=env, check=True)
        finally:
            archive.stdout.close()
        if archive.wait():
            raise RuntimeError("could not export pinned source")


def verify_snapshot(tree, manifest):
    for line in manifest.read_text(encoding="utf-8").splitlines():
        expected, path = line.split("  ", 1)
        if digest(tree / path) != expected:
            raise RuntimeError("tracked source bytes changed during qualification")


def build_profile(args, profile, root, env, log, *, barrier=False):
    work = root / profile
    work.mkdir()
    extension = work / "extension"
    snapshot(args.source, args.revision, extension, env)
    postgresql = work / "postgresql"
    snapshot(args.postgres_source, PG_COMMIT, postgresql, env)
    if barrier:
        patch = extension / "lab/txa4-replay-barrier.patch"
        run(log, ["git", "apply", "--check", patch], cwd=postgresql, env=env)
        run(log, ["git", "apply", patch], cwd=postgresql, env=env)
    build = work / "build"
    build.mkdir()
    prefix = work / "prefix"
    flags = ["--enable-debug", "--with-openssl"]
    flags += (["--enable-cassert", "--enable-injection-points"] if barrier else
              ["--disable-cassert", "--disable-injection-points"])
    run(log, [postgresql / "configure", f"--prefix={prefix}", *flags],
        cwd=build, env=env)
    run(log, ["make", f"-j{args.build_jobs}", "world-bin"], cwd=build, env=env)
    run(log, ["make", "install-world-bin"], cwd=build, env=env)
    if barrier:
        # world-bin does not install this PostgreSQL test module, which the
        # replay-barrier fixture preloads in its disposable servers.
        module = build / "src/test/modules/injection_points"
        run(log, ["make", f"-j{args.build_jobs}"], cwd=module, env=env)
        run(log, ["make", "install"], cwd=module, env=env)

    config = prefix / "bin/pg_config"
    if output(prefix / "bin/postgres", "--version") != "postgres (PostgreSQL) 19.0":
        raise RuntimeError("unexpected PostgreSQL binary version")
    if Path(output(config, "--bindir")).resolve() != (prefix / "bin").resolve():
        raise RuntimeError("pg_config describes a different installation")
    if shlex.split(output(config, "--configure")) != [f"--prefix={prefix}", *flags]:
        raise RuntimeError("pg_config reports unexpected build options")
    run(log, ["make", f"-j{args.build_jobs}", f"PG_CONFIG={config}"],
        cwd=extension, env=env)
    run(log, ["make", "install", f"PG_CONFIG={config}"], cwd=extension, env=env)
    identity = {"configure_flags": flags, "postgres_version": "19.0"}
    return extension, postgresql, config, identity


def binary_hashes(config):
    bindir = Path(output(config, "--bindir"))
    pkglibdir = Path(output(config, "--pkglibdir"))
    binaries = {name: bindir / name for name in
                ("postgres", "pg_config", "pg_ctl", "pg_waldump", "psql", "pgbench",
                 "initdb", "pg_basebackup", "pg_verifybackup")}
    binaries.update({name: pkglibdir / name for name in ("pg_txanchor.so", "pg_walinspect.so")})
    if "--enable-injection-points" in shlex.split(output(config, "--configure")):
        binaries["injection_points.so"] = pkglibdir / "injection_points.so"
    return {name: digest(path) for name, path in binaries.items()}


def local_environment():
    # Keep child processes away from the caller's connection settings,
    # credentials and CI file-command channels. Logs stay in the run directory.
    allowed = {"PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "LC_CTYPE",
               "TZ", "TMPDIR", "LD_LIBRARY_PATH", "PKG_CONFIG_PATH"}
    env = {key: value for key, value in os.environ.items() if key in allowed}
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


def scan_logs(source, log, directory, env):
    if directory.exists():
        run(log, [sys.executable, "-B", "lab/scan_server_logs.py",
                  "--known-issues", "lab/known_server_log_issues.json",
                  "--pg-ref", PG_TAG, directory], cwd=source, env=env)


def read_pass(path):
    if not path.is_file() or path.stat().st_size == 0:
        raise QualificationBlocked("required audit result was not retained")
    result = json.loads(path.read_text(encoding="utf-8"))
    if result.get("result") == "BLOCKED":
        raise QualificationBlocked("audit reports incomplete evidence")
    if result.get("result") != "PASS":
        raise RuntimeError("audit did not report PASS")
    return result


def run_audit(log, command, *, cwd, env, stdout):
    try:
        run(log, command, cwd=cwd, env=env, stdout=stdout)
    except subprocess.CalledProcessError as error:
        if error.returncode == 2:
            read_pass(stdout)
        raise
    return read_pass(stdout)


def only_record(path):
    records = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    if len(records) != 1:
        raise RuntimeError("expected exactly one evidence record")
    return records[0]


def single_record(path):
    record = only_record(path)
    if record.get("result") != "PASS":
        raise RuntimeError("expected exactly one successful test result")
    return record


def qualify_runtime(source, private, public, env, port, source_hash, postgres_hash, *,
                    seed=RUNTIME_SEED, name="runtime"):
    directory = private / "tests" / name
    manifest_path = public / "source.sha256"
    diagnostic = None
    runtime_exit_code = None
    stage = "runtime"
    scan_result = "NOT_AVAILABLE"
    try:
        try:
            run(private / f"{name}.log",
                [sys.executable, "-B", "lab/verify_candidate_runtime.py", "--root", directory,
                 "--port", port, "--seed", str(seed), "--source-manifest", manifest_path],
                cwd=source, env=env)
        except Exception as error:
            if isinstance(error, subprocess.CalledProcessError):
                runtime_exit_code = error.returncode
            try:
                path = directory / "runtime-failure.json"
                if path.stat().st_size <= 65536:
                    diagnostic = public_failure_summary(json.loads(path.read_text(encoding="utf-8")),
                                                        seed, source_hash)
            except (OSError, ValueError, KeyError, TypeError):
                # The child may have stopped before it could retain its
                # diagnostic. Keep the failed qualification in that case too.
                pass
            raise
        finally:
            if directory.exists():
                try:
                    # A validated failure before fixture construction can
                    # legitimately have no server log to inspect.
                    if diagnostic is None or diagnostic["cleanup"] != "not_started" or any(log_files(directory)):
                        scan_logs(source, private / f"{name}-scan.log", directory, env)
                        scan_result = "PASS"
                except Exception:
                    stage, scan_result = "server-log-scan", "FAIL"
                    raise
        stage = "result-audit"
        result = single_record(directory / "runtime-result.jsonl")
        build = only_record(directory / "runtime-build.jsonl")
        if (build["source_manifest_sha256"] != source_hash or build["postgres_sha256"] != postgres_hash):
            raise RuntimeError("runtime used unexpected inputs")
        if (result["load_exact"] != 64 or result["faults"] != TRIAL_COUNT or
                result["counts"] != {kind: len(phases) for kind, phases in PHASES.items()}):
            raise RuntimeError("runtime did not prove the configured workload")
        write_json(public / f"{name}.json", result)
    except Exception as error:
        blocked = (stage == "runtime" and scan_result != "FAIL" and
                   isinstance(error, subprocess.CalledProcessError) and error.returncode == 2 and
                   diagnostic is not None and diagnostic["result"] == "BLOCKED" and
                   diagnostic["cleanup"] in {"complete", "not_started"})
        failure = dict(result="BLOCKED" if blocked else "FAIL", seed=seed,
                       stage=stage, server_log_scan=scan_result, diagnostic=diagnostic)
        if runtime_exit_code is not None:
            failure["runtime_exit_code"] = runtime_exit_code
        if isinstance(error, subprocess.CalledProcessError):
            failure["exit_code"] = error.returncode
        write_json(public / f"{name}-failure.json", failure)
        if blocked:
            raise QualificationBlocked("runtime reports incomplete evidence") from error
        raise
    return digest(directory / "runtime-result.jsonl")


def audited_inputs(result, source_hash, hashes):
    """Whether an audit judged evidence of this source and of these binaries, and of no others."""
    return (result["source_manifest_sha256"] == source_hash and
            result["binaries"] == [dict(postgres_sha256=hashes["postgres"],
                                        extension_sha256=hashes["pg_txanchor.so"])])


def lineage_summary(result, source_hash, hashes):
    """Check what the issuing-lineage audit proved and return its public summary."""
    if (not audited_inputs(result, source_hash, hashes) or result["step"] != QUALIFICATION or
            result["seeds"] != list(LINEAGE_SEEDS) or set(result["callers"]) != {"application", "receipt"} or
            result["false_satisfied"] or result["false_diverged"] or result["eligible_refusals"] or
            result["not_as_required"] or not result["satisfied"] or not result["refused"]):
        raise RuntimeError("issuing lineage audit did not prove the requested inputs and outcomes")
    # Per-read observations remain with the private qualification.
    return {name: value for name, value in result.items() if name != "groups"}


def core_summary(result, source_hash, hashes):
    """Check what the shared-core audit proved and return its report, which names no input but these."""
    if (not audited_inputs(result, source_hash, hashes) or result["findings"] or result["untrue_results"] or
            result["core_disagreements"] or not result["writes"].get("EXACT") or
            not result["reads"].get("SATISFIED")):
        raise RuntimeError("shared core audit did not prove the requested inputs and outcomes")
    return result


def qualification(args, private, public, manifest, report):
    env = local_environment()
    if args.source != Path(__file__).resolve().parents[1]:
        raise RuntimeError("run the qualification entry point from the selected source checkout")
    source_tree = pinned_tree(args.source, args.revision)
    pinned_tree(args.postgres_source, PG_COMMIT)
    if digest(args.tlc) != TLC_SHA256:
        raise RuntimeError("expected the pinned TLA+ tools JAR")
    manifest_path = public / "source.sha256"
    manifest_path.write_text(source_manifest(args.source, args.revision), encoding="utf-8")
    verify_snapshot(args.source, manifest_path)
    source_hash = digest(manifest_path)
    os_release = platform.freedesktop_os_release()
    import psycopg2
    from psycopg2 import extensions

    java = subprocess.run([args.java, "-version"], check=True, capture_output=True,
                          text=True, env=env).stderr.splitlines()[0]
    if 'version "17.' not in java:
        raise RuntimeError("expected Java 17")
    manifest.update(source_revision=args.revision, source_tree=source_tree,
                    source_manifest_sha256=source_hash, runner_sha256=digest(Path(__file__)),
                    postgres_tag=PG_TAG, postgres_revision=PG_COMMIT,
                    replay_barrier_patch_sha256=digest(args.source / "lab/txa4-replay-barrier.patch"),
                    os={"id": os_release["ID"], "version": os_release.get("VERSION_ID"),
                        "architecture": platform.machine(), "kernel": platform.release()},
                    compiler=output("cc", "--version", env=env).splitlines()[0],
                    python=platform.python_version(), psycopg2=psycopg2.__version__.split()[0],
                    libpq=extensions.libpq_version(), java=java,
                    pgbouncer=output(args.pgbouncer, "--version", env=env).splitlines()[0],
                    pgbouncer_sha256=digest(args.pgbouncer), tlc_sha256=TLC_SHA256,
                    inputs={"first_seed": SEED, "seeds": RUNS, "anchors_per_seed": COUNT,
                            "transport_cycles": CYCLES, "runtime_seed": RUNTIME_SEED,
                            "additional_runtime_seed": ADDITIONAL_RUNTIME_SEED,
                            "fault_seeds": FAULT_SEEDS,
                            "lineage_seeds": LINEAGE_SEEDS,
                            "matrix_jobs": args.jobs, "build_jobs": args.build_jobs,
                            "first_port": args.port, "capture_clients": 32,
                            "transactions_per_client": 313},
                    builds={})
    write_json(public / "manifest.json", manifest)
    tests = private / "tests"
    tests.mkdir()

    def phase(name, action):
        started = time.monotonic_ns()
        last_verified = next(reversed(report["phases"]), None)
        report["phases"][name] = "RUNNING"
        print(f"{name}: START", flush=True)
        try:
            action()
        except BaseException as error:
            result = "BLOCKED" if isinstance(error, QualificationBlocked) else "FAIL"
            report["phases"][name] = result
            report["failure"] = dict(phase=name, last_verified_phase=last_verified,
                                     elapsed_ms=(time.monotonic_ns() - started) // 1_000_000)
            print(f"{name}: {result}", flush=True)
            raise
        report["phases"][name] = "PASS"
        print(f"{name}: PASS", flush=True)

    port = str(args.port)
    port_check = [str(n) for n in range(args.port, args.port + RUNS * 24)]
    phase("loopback-ports", lambda: run(
        private / "ports.log", [sys.executable, "-B", "lab/loopback_ports.py", *port_check],
        cwd=args.source, env=env))

    profiles = {}

    def build(name, barrier=False):
        extension, pg_source, config, identity = build_profile(
            args, name, private, env, private / f"{name}-build.log", barrier=barrier)
        verify_snapshot(extension, manifest_path)
        identity["sha256"] = binary_hashes(config)
        manifest["builds"][name] = identity
        profiles[name] = (extension, pg_source, config)
        write_json(public / "manifest.json", manifest)

    phase("build-stock", lambda: build("stock"))
    phase("build-replay-barrier", lambda: build("replay-barrier", barrier=True))
    stock, pg_source, stock_config = profiles["stock"]
    barrier, _, barrier_config = profiles["replay-barrier"]
    stock_env = dict(env, PG_CONFIG=str(stock_config), TXA3_PG_SRC=str(pg_source),
                     TXA3_GDB_PREFIX=args.gdb_prefix)
    barrier_env = dict(env, PG_CONFIG=str(barrier_config))

    def capture():
        directory = tests / "capture"
        capture_env = dict(stock_env, LAB_ROOT=str(directory), PRIMARY_PORT=port,
                           STANDBY_PORT=str(args.port + 1), PYTHON=sys.executable,
                           CLIENTS="32", TRANSACTIONS_PER_CLIENT="313")
        log = private / "capture.log"
        try:
            run(log, ["bash", "lab/start_lab.sh"], cwd=stock, env=capture_env)
            # start_lab installs the extension again from these same source bytes.
            manifest["builds"]["stock"]["sha256"] = binary_hashes(stock_config)
            write_json(public / "manifest.json", manifest)
            run(log, ["bash", "lab/verify_exact_capture.sh"], cwd=stock, env=capture_env)
            run(log, ["make", "installcheck", f"PG_CONFIG={stock_config}"],
                cwd=stock, env=dict(capture_env, PGHOST="127.0.0.1", PGPORT=port))
            run(log, ["bash", "lab/verify_replay.sh"], cwd=stock, env=capture_env)
        finally:
            try:
                run(log, ["bash", "lab/stop_lab.sh"], cwd=stock, env=capture_env)
            finally:
                scan_logs(stock, private / "capture-scan.log", directory, stock_env)

    phase("production-capture-pgxs-replay", capture)

    def capture_audit():
        (cases,) = (tests / "capture/evidence").glob("txa2-*/cases.jsonl")
        records = [json.loads(line) for line in cases.read_text().splitlines()]
        (receipt,) = [record for record in records if record["case"] == "G1-C1"]
        (application,) = [record for record in records if record["case"] == "B4-G1-C1-bulk"]
        expected = 32 * 313
        if (any(record["result"] != "PASS" for record in records) or
                receipt["expected"] != expected or receipt["verified"] != expected or
                application["eligible"] != expected or application["exact"] != expected or
                receipt["sessions"] != 32 or application["sessions"] != 32):
            raise RuntimeError("production capture did not prove the configured workload")
        write_json(public / "capture-audit.json", {
            "result": "PASS", "cases": len(records), "sessions": receipt["sessions"],
            "verified_receipt_commits": receipt["verified"],
            "verified_application_commits": application["exact"]})
        for name in ("cases.jsonl", "attempts.jsonl", "oracle.jsonl", "application-oracle.jsonl"):
            report["audit_sha256"][f"capture/{name}"] = digest(cases.parent / name)

    phase("production-capture-audit", capture_audit)

    def suite(name, script, options, source=stock, environment=stock_env):
        directory = tests / name
        log = private / f"{name}.log"
        try:
            run(log, [sys.executable, "-B", f"lab/{script}.py", "--root", directory,
                      "--port", port, *options], cwd=source, env=environment)
        finally:
            scan_logs(source, private / f"{name}-scan.log", directory, environment)

    source_option = ["--source-manifest", manifest_path]
    phase("candidate-installation", lambda: suite("candidate", "verify_candidate", source_option))
    candidate_cases = tests / "candidate/cases.jsonl"
    records = [json.loads(line) for line in candidate_cases.read_text().splitlines()]
    if not records or any(record["result"] != "PASS" for record in records):
        raise RuntimeError("missing successful candidate installation cases")
    candidate_build = only_record(tests / "candidate/build.jsonl")
    stock_hashes = manifest["builds"]["stock"]["sha256"]
    if (candidate_build["source_manifest_sha256"] != source_hash or
            candidate_build["postgres_sha256"] != stock_hashes["postgres"] or
            candidate_build["extension_sha256"] != stock_hashes["pg_txanchor.so"]):
        raise RuntimeError("candidate installation used unexpected inputs")
    write_json(public / "candidate.json", {"result": "PASS", "cases": len(records)})
    report["audit_sha256"]["candidate"] = digest(candidate_cases)
    phase("direct-stock", lambda: suite("direct", "verify_direct_protocol",
          ["--mode", "stock", "--cycles", str(CYCLES), "--pgbouncer", args.pgbouncer, *source_option]))
    phase("direct-replay-barrier", lambda: suite("barrier", "verify_direct_protocol",
          ["--mode", "replay-barrier", *source_option], barrier, barrier_env))

    def direct_audit():
        path = private / "direct-audit.json"
        result = run_audit(private / "direct-audit.log",
                           [sys.executable, "-B", "lab/audit_direct_protocol.py", "--stock", tests / "direct",
                            "--barrier", tests / "barrier", *source_option], cwd=stock, env=stock_env, stdout=path)
        if (result["source_manifest_sha256"] != source_hash or
                result["false_satisfied"] or result["false_diverged"]):
            raise RuntimeError("direct audit did not prove the requested inputs and outcomes")
        for name, profile in (("stock", "stock"), ("replay-barrier", "replay-barrier")):
            hashes = manifest["builds"][profile]["sha256"]
            if (result["builds"][name]["postgres_sha256"] != hashes["postgres"] or
                    result["builds"][name]["extension_sha256"] != hashes["pg_txanchor.so"]):
                raise RuntimeError("direct audit did not use the recorded binaries")
        write_json(public / "direct-audit.json", result)
        report["audit_sha256"]["direct"] = digest(path)

    phase("direct-audit", direct_audit)
    phase("application-stock", lambda: suite("application", "verify_application_profile",
          ["--mode", "stock", *source_option]))
    phase("application-replay-barrier", lambda: suite("application-barrier", "verify_application_profile",
          ["--mode", "replay-barrier", *source_option], barrier, barrier_env))

    def application_audit():
        path = private / "application-audit.json"
        result = run_audit(private / "application-audit.log", [sys.executable, "-B", "lab/audit_application_profile.py",
                           "--stock", tests / "application", "--barrier", tests / "application-barrier", *source_option],
                           cwd=stock, env=stock_env, stdout=path)
        if (result["source_manifest_sha256"] != source_hash or result["false_satisfied"] or
                result["false_diverged"] or not result["satisfied"] or not result["diverged"]):
            raise RuntimeError("application audit did not prove the requested inputs and outcomes")
        for group in result["groups"]:
            profile = "replay-barrier" if group["group"] == "replay-barrier" else "stock"
            hashes = manifest["builds"][profile]["sha256"]
            build = group["build"]
            if (build["postgres_sha256"] != hashes["postgres"] or
                    build["extension_sha256"] != hashes["pg_txanchor.so"]):
                raise RuntimeError("application audit did not use the recorded binaries")
            # The configure string contains the private installation prefix.
            del build["configure"]
        write_json(public / "application-audit.json", result)
        report["audit_sha256"]["application"] = digest(path)

    phase("application-audit", application_audit)
    phase("record-verification", lambda: suite("records", "verify_record_verification", []))
    record_result = tests / "records/result.json"
    read_pass(record_result)
    report["audit_sha256"]["record-verification"] = digest(record_result)
    phase("seeded-candidate-matrix", lambda: suite("matrix", "verify_candidate_matrix",
          ["--seed", str(SEED), "--runs", str(RUNS), "--count", str(COUNT),
           "--jobs", str(args.jobs), *source_option]))

    def matrix_audit():
        path = private / "matrix-audit.json"
        result = run_audit(private / "matrix-audit.log", [sys.executable, "-B", "lab/audit_candidate_matrix.py",
                           tests / "matrix"], cwd=stock, env=stock_env, stdout=path)
        if (result["source_manifest_sha256"] != source_hash or
                result["seeds"] != list(range(SEED, SEED + RUNS)) or
                result["false_satisfied"] or result["false_diverged"] or
                result["eligible_refusals"]):
            raise RuntimeError("candidate audit did not prove the requested inputs and outcomes")
        evidence = result["evidence_checks"]
        if any(evidence[name] != RUNS for name in ("T12_wal_proofs", "T14_debugger_logs",
                                                    "T35_debugger_logs", "T23_startup_logs")):
            raise QualificationBlocked("incomplete independent seed evidence")
        write_json(public / "matrix-audit.json", result)
        report["audit_sha256"]["matrix"] = digest(path)

    phase("candidate-audit", matrix_audit)
    def production_runtime():
        report["audit_sha256"]["runtime"] = qualify_runtime(
            stock, private, public, stock_env, port, source_hash, stock_hashes["postgres"])

    phase("production-runtime", production_runtime)

    def fault_timing():
        report["audit_sha256"]["runtime-additional"] = qualify_runtime(
            stock, private, public, stock_env, port, source_hash, stock_hashes["postgres"],
            seed=ADDITIONAL_RUNTIME_SEED, name="runtime-additional")
        try:
            suite("fault-timing", "verify_fault_timing", [
                *[option for seed in FAULT_SEEDS for option in ("--seed", str(seed))], *source_option])
        except subprocess.CalledProcessError as error:
            path = tests / "fault-timing/result.json"
            if error.returncode == 2 and path.is_file() and json.loads(path.read_text())["result"] == "BLOCKED":
                raise QualificationBlocked("fault timing has incomplete observations") from error
            raise

    phase("seeded-fault-timing", fault_timing)

    def fault_audit():
        path = private / "fault-timing-audit.json"
        result = run_audit(private / "fault-timing-audit.log", [sys.executable, "-B", "lab/audit_fault_timing.py",
                           "--root", tests / "fault-timing", "--runtime", tests / "runtime",
                           "--runtime", tests / "runtime-additional", *source_option],
                           cwd=stock, env=stock_env, stdout=path)
        hashes = manifest["builds"]["stock"]["sha256"]
        if (result["source_manifest_sha256"] != source_hash or result["postgres_sha256"] != hashes["postgres"] or
                result["extension_sha256"] != hashes["pg_txanchor.so"] or result["seeds"] != list(FAULT_SEEDS) or
                result["runtime_seeds"] != [RUNTIME_SEED, ADDITIONAL_RUNTIME_SEED] or
                result["false_satisfied"] or result["false_diverged"] or result["outcome_mismatches"] or
                not result["distinct_lost_writes"] or not result["outcomes"].get("SATISFIED")):
            raise RuntimeError("fault timing did not prove the configured inputs and outcomes")
        # Per-request observations remain with the private qualification.
        del result["comparisons"]
        write_json(public / "fault-timing-audit.json", result)
        report["audit_sha256"]["fault-timing"] = digest(path)

    phase("fault-timing-audit", fault_audit)

    def observed_suite(name, script, options):
        """A suite that says itself whether its observations are complete."""
        try:
            suite(name, script, options)
        except subprocess.CalledProcessError as error:
            path = tests / name / "result.json"
            if error.returncode == 2 and path.is_file() and json.loads(path.read_text())["result"] == "BLOCKED":
                raise QualificationBlocked(f"{name} has incomplete observations") from error
            raise

    def observed_audit(name, script, summary, target):
        path = private / f"{name}-audit.json"
        result = run_audit(private / f"{name}-audit.log", [
            sys.executable, "-B", script, "--root", tests / name, *source_option],
            cwd=stock, env=stock_env, stdout=path)
        write_json(target, summary(result, source_hash, manifest["builds"]["stock"]["sha256"]))
        report["audit_sha256"][name] = digest(path)

    phase("issuing-lineage", lambda: observed_suite("issuing-lineage", "verify_issuing_lineage", [
        *[option for seed in LINEAGE_SEEDS for option in ("--seed", str(seed))], *source_option]))
    phase("issuing-lineage-audit", lambda: observed_audit(
        "issuing-lineage", "lab/audit_issuing_lineage.py", lineage_summary, public / "issuing-lineage-audit.json"))
    phase("shared-core", lambda: observed_suite("shared-core", "verify_shared_core", source_option))
    phase("shared-core-audit", lambda: observed_audit(
        "shared-core", "lab/audit_shared_core.py", core_summary, public / "shared-core-audit.json"))

    def model(name, script, filename):
        run(private / f"{name}.log", [sys.executable, "-B", f"lab/{script}.py",
            "--root", tests / name, "--tlc", args.tlc, "--java", args.java],
            cwd=stock, env=stock_env)
        path = tests / name / "audit.json"
        result = read_pass(path)
        if (result["model_sha256"] != digest(stock / "model" / filename) or
                result["tlc_sha256"] != TLC_SHA256):
            raise RuntimeError("TLC audit did not use the recorded model and tool")
        # Commands in the original audit contain machine-local paths.
        for case in result["cases"]:
            del case["argv"]
        write_json(public / f"{name}-audit.json", result)
        report["audit_sha256"][name] = digest(path)

    phase("tlc-model", lambda: model("model", "verify_model", "TXAnchor.tla"))
    phase("tlc-application-model", lambda: model("application-model", "verify_application_model", "TXAnchorApplication.tla"))

    def verify_inputs():
        pinned_tree(args.source, args.revision)
        pinned_tree(args.postgres_source, PG_COMMIT)
        verify_snapshot(args.source, manifest_path)
        for name, (extension, _, config) in profiles.items():
            verify_snapshot(extension, manifest_path)
            if binary_hashes(config) != manifest["builds"][name]["sha256"]:
                raise RuntimeError("qualification binaries changed during the run")
        if (digest(manifest_path) != source_hash or
                digest(Path(__file__)) != manifest["runner_sha256"] or
                digest(args.pgbouncer) != manifest["pgbouncer_sha256"] or
                digest(args.tlc) != TLC_SHA256):
            raise RuntimeError("qualification inputs changed during the run")

    phase("verify-inputs", verify_inputs)


def finalize(public, manifest, report):
    write_json(public / "manifest.json", manifest)
    report["manifest_sha256"] = digest(public / "manifest.json")
    write_json(public / "report.json", report)
    (public / "SHA256SUMS").write_text(
        "".join(f"{digest(path)}  {path.name}\n" for path in sorted(public.iterdir())
                if path.name != "SHA256SUMS"), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--revision", required=True, help="exact source commit")
    parser.add_argument("--postgres-source", type=Path, required=True)
    parser.add_argument("--root", type=Path, required=True, help="new run directory")
    parser.add_argument("--pgbouncer", type=Path, required=True)
    parser.add_argument("--tlc", type=Path, required=True)
    parser.add_argument("--java", default="java")
    parser.add_argument("--port", type=int, default=25000)
    parser.add_argument("--jobs", type=int, default=2)
    parser.add_argument("--build-jobs", type=int, default=2)
    parser.add_argument("--gdb-prefix", default="timeout -k 5s 85s")
    args = parser.parse_args()
    for name in ("source", "postgres_source", "pgbouncer", "tlc"):
        setattr(args, name, getattr(args, name).resolve(strict=True))
    root = args.root.resolve()
    if root.is_relative_to(args.source) or root.is_relative_to(args.postgres_source):
        parser.error("run directory must be outside the source checkouts")
    if not 1 <= args.jobs <= RUNS or args.build_jobs < 1:
        parser.error("invalid job count")
    root.mkdir(mode=0o700)
    private, public = root / "private", root / "public"
    private.mkdir(mode=0o700)
    public.mkdir()
    manifest = {"source_revision": args.revision}
    report = {"result": "FAIL", "phases": {}, "audit_sha256": {}}
    try:
        qualification(args, private, public, manifest, report)
        report["result"] = "PASS"
    except Exception as error:
        # Do not publish raw diagnostic strings or arbitrary fixture output.
        (private / "failure.txt").write_text(repr(error) + "\n", encoding="utf-8")
        report["error_type"] = type(error).__name__
        if isinstance(error, QualificationBlocked):
            report["result"] = "BLOCKED"
        if isinstance(error, subprocess.CalledProcessError):
            report["exit_code"] = error.returncode
        print(f"Qualification {report['result']} ({type(error).__name__}).", file=sys.stderr)
    finally:
        finalize(public, manifest, report)
    return {"PASS": 0, "FAIL": 1, "BLOCKED": 2}[report["result"]]


if __name__ == "__main__":
    sys.exit(main())
