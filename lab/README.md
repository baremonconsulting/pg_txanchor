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

On an operator-provisioned direct connection, preload the probe with a standalone
`SELECT txanchor.probe_version()`. Send each command as a separate statement.
Start the transaction with a simple-query `BEGIN`. The probe supports bound
parameters and cached DML plans when it can verify the original statement,
the resolved parameter types and the executed target.

```sql
BEGIN;
SELECT txanchor.arm('request-1');
INSERT INTO app_widget (id, label) VALUES (10, 'new');
UPDATE app_widget SET label = 'ready' WHERE id = 10;
COMMIT;
SELECT txanchor.take_commit_token('request-1');
```

Check for `ARMED` before using application DML capture. Version 0.3.0 accepts
direct `INSERT ... VALUES` or `DEFAULT VALUES`, single-table `UPDATE` and
single-table `DELETE` on ordinary permanent heaps. The probe checks the
original relation, the single executed target, the expressions and the
relation metadata. It accepts proved core scalar operations and core B-tree
index support on the allowed types. Native TOAST on the target is eligible.
Foreign-key checks qualify for the separately verified immediate,
nondeferrable `NO ACTION` and `RESTRICT` scope. Capture invalidates the
request on unproved effects, including rewrite rules, user triggers,
partitioning, sequence access and writes to temporary, unlogged or foreign
tables.

Savepoint creation and release and changes to `synchronous_commit` remain
eligible. Use standalone `SELECT pg_current_xact_id_if_assigned()` to observe
the top-level XID during the armed transaction. The 0.2.0 SQL API retains its
receipt-only scope until `ALTER EXTENSION pg_txanchor UPDATE`. On either
version, tests can call `txanchor.capture_write(request_id, op_id, payload)`
once to insert an explicit receipt and verify its `CAPTURED` outcome.

The result belongs to that request and physical backend. Consume it once, in
the first standalone statement after COMMIT. A mismatched request discards
it. Savepoint rollback, 2PC, an ineligible receipt table and asynchronous
commits are refused. Abort and durability outcomes follow the existing
transaction lifecycle. The token carries the format version, system
identifier, database OID, WAL insertion timeline, top-level `xid8`, COMMIT
end LSN and request ID.

The schema and API are restricted by default. Grant schema usage and only the four API functions to the designated client role. `capture_write` runs as the extension owner with a fixed `search_path` to insert into the protected table. Keep direct table access and DDL with the operator.

The full matrix checks at least 10,000 eligible application transactions across
at least 32 direct sessions and reruns the receipt-only controls. It matches
operation IDs, heap WAL and the top-level COMMIT independently of the token.
The paired WAL test compares armed and unarmed application writes. T12a and
T12b also match the completed replay end on separate paused inclusive recovery
targets. [Evidence and recorded commands](../evidence/TXA-2/result.md)
