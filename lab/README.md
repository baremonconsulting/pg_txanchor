# TXAnchor PostgreSQL 19 lab

The lab uses disposable PostgreSQL clusters and synthetic data on loopback-only ports. TXA-1 uses a primary and streaming standby for ordinary physical replay. TXA-2 also uses separate clusters for the WAL boundary and durability controls.

## Build and validate

```bash
sudo apt-get install bison flex libicu-dev libipc-run-perl libreadline-dev libssl-dev zlib1g-dev python3-psycopg2 shellcheck
export TXA_BUILD_ROOT="$(mktemp -d /var/tmp/pg_txanchor-build.XXXXXX)"
LAB_ROOT="$TXA_BUILD_ROOT" ./lab/build_pg19.sh
export PG_CONFIG="$TXA_BUILD_ROOT/pg/REL_19_0/bin/pg_config"
export LAB_ROOT="$(mktemp -d /var/tmp/pg_txanchor-lab.XXXXXX)"
export PRIMARY_PORT=55491 STANDBY_PORT=55492
./lab/start_lab.sh
./lab/verify_exact_capture.sh
PGHOST=127.0.0.1 PGPORT="$PRIMARY_PORT" make installcheck PG_CONFIG="$PG_CONFIG"
./lab/verify_replay.sh
./lab/stop_lab.sh
```

The build checks that `REL_19_0` resolves to `5c839a2a08b9b87a349be97371fac6c5a2873b10`. It installs `pg_walinspect`, enables assertions, debug symbols, OpenSSL and TAP support, and writes the resolved source and build options to `$TXA_BUILD_ROOT/pg19-build-identity.txt`. The matrix uses Python 3.11 or newer with psycopg2.

The first successful start stores the `pg_config` path and port assignments in `$LAB_ROOT/lab.conf`. Use a fresh `LAB_ROOT` for TXA-2 because the fixture enables prepared transactions. The boundary and durability scripts run independently with the same environment variables once the extension is installed. The fixture reserves `PRIMARY_PORT + 20`, `+ 21`, and `+ 30` through `+ 32`. Test cleanup stops the instances and preserves their data directories, logs and synthetic receipts.

## Evidence

Use a neutral root such as `/var/tmp/pg_txanchor/<ticket>-<run-id>` for each new build and lab. GitHub-hosted runner paths under `/home/runner/` are acceptable. Keep secrets, hostnames, IP addresses, and email addresses out of published evidence. Keep raw WAL outside Git and keep each committed archive under 2 MB.

Preserve the raw files in `final/` and `failures/`, along with archives, logs, and `source.sha256`. Each source manifest identifies the tree validated in that run. Add a dated Amendments line to changes in a narrative file such as `result.md` and regenerate that directory's `SHA256SUMS`. The repository test checks new home-directory paths against the frozen baseline list in `test/evidence_path_exemptions.txt`.

## Exact capture protocol

On an operator-provisioned direct connection, preload the probe with a standalone `SELECT txanchor.probe_version()`. Send each command as a separate statement.

```sql
BEGIN;
SELECT txanchor.arm('request-1');
SELECT txanchor.capture_write('request-1', 'operation-1', 'payload');
COMMIT;
SELECT txanchor.take_commit_token('request-1');
```

Check for `ARMED` and `CAPTURED` before committing a request that needs an anchor. The probe supports one INSERT into its protected receipt table. It accepts a scalar API call with literal text or text parameters, savepoint creation and release, and changes to `synchronous_commit`. `pg_current_xact_id_if_assigned()` can read the top-level XID in the armed transaction. The operator owns the extension objects and keeps their definitions and server durability settings stable while clients use capture.

The result belongs to that request and physical backend. Consume it once, in the first standalone statement after COMMIT. A mismatched request discards it. Savepoint rollback, 2PC, arbitrary application SQL, changed receipt table semantics, and asynchronous commits are ineligible. A rolled-back or failed write can also return an unavailable result. The exact token carries format version, system identifier, database OID, WAL insertion timeline, top-level `xid8`, COMMIT end LSN and request ID.

The schema and API are restricted by default. Grant schema usage and only the four API functions to the designated client role. `capture_write` runs as the extension owner with a fixed `search_path` to insert into the protected table. Keep direct table access and DDL with the operator.

The full matrix checks at least 10,000 eligible transactions across at least 32 direct sessions. For each exact token it records an independently observed full XID, COMMIT record and writer flush before retrieval. T12a and T12b also match the completed replay end on separate paused inclusive recovery targets. [Evidence and recorded commands](../evidence/TXA-2/result.md)
