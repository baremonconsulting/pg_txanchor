# TXA-03 lineage and authority proof

This lab checks exact-token lineage at model level on PostgreSQL 19.0. The Python model uses both replay positions from privileged `pg_stat_recovery` observations and checks the protected snapshot against TXA-2 receipts. Exact anchors come from v2 tokens. The harness supplies the operator's endpoint designation and authority history. An independent oracle checks each token against WAL and the writer's history, including tokens minted on timelines 2 and 3. [Token format](README.md#exact-token-v2)

## Run

Build and install the pinned PostgreSQL and extension as in the [lab guide](README.md). The probe needs the assertion/debug build and its clean `REL_19_0` source checkout. It needs Python with psycopg2 and GDB that can attach to the lab's own PostgreSQL startup processes. Set `TXA3_GDB_PREFIX` to an authorized debugger invocation if the lab's ptrace configuration requires it.

```bash
export PG_CONFIG="$TXA_BUILD_ROOT/pg/REL_19_0/bin/pg_config"
export TXA3_PG_SRC="$TXA_BUILD_ROOT/src/postgresql-REL_19_0"
export TXA3_ROOT="$(mktemp -d /var/tmp/pg_txanchor-txa3.XXXXXX)/proof"
export TXA3_PORT=16500
export TXA3_SEED=41031 TXA3_RUNS=20 TXA3_JOBS=2
make all install PG_CONFIG="$PG_CONFIG"
./lab/verify_lineage.sh
python3 -B lab/audit_lineage.py "$TXA3_ROOT/matrix" --case-counts "$TXA3_ROOT/case-counts.tsv"
```

Choose a fresh root with room for the clusters. The runner checks that its block of 24 sequential loopback ports per seed is available and lies outside Linux's ephemeral client port range. The test topology has one primary and up to two active standbys. Alternate promotion branches and unsupported controls use isolated data directories. The scripts stop their own servers and preserve the case records and diagnostics.

The runner requires the pinned `REL_19_0` commit. An early-warning run on a later PostgreSQL 19 commit sets `TXA3_PG_COMMIT` to the checked-out commit, as the workflow's `REL_19_STABLE` job does. Such a run is not release evidence.

The GitHub workflow sets `TXA3_PRUNE_SUCCESSFUL_FIXTURES=1` to release each seed's physical scratch files after the servers stop, the seed audit passes, and the final sealed archive files match their recorded hashes. The workflow retains evidence and startup diagnostics for failed seeds. Local runs keep their stopped clusters and WAL copies by default.

The matrix prepares an independently archived original WAL stream and a bounded prefix. It creates the prefix before the marker COMMIT is written and zeros the tail after the inherited record. The lossy promotion server receives its backup and prefix from that isolated archive. The other archive retains the old marker and lost writes for the oracle. The ordinary and lossy scenarios include at least 100 tracked exact tokens. T27 also measures distinct conservative watermark positions against the surviving receipts.

The T35 debugger stops startup after redo of the first out-of-prefix COMMIT and before completed replay publication. The proof compares the protected snapshot's marker receipt with both replay pairs from a separate session. The T14 gate stops before publication of the first new-timeline replay record and measures the received timeline at the downstream standby. These are fixture controls on the stock binary, with the source lines derived from the verified release checkout.

## Branch identity controls

- T16–T16d exercise the bounded Python parser against a fixture directory. The PostgreSQL backend uses its normal history files.
- T17b presents an untrusted target on a reused timeline number. T17b-anchor reverses the direction and presents a v2 token from the conflicting branch to an eligible, caught-up standby. The validator returns `HISTORY_UNKNOWN` from the conflicting digest. The v1 baseline adopts the authority's ancestry and uses only the encoded end LSN.
- T23 records three readings on the divergent node. The operator marks the first unsupported. The other readings measure the effect of placing the endpoint outside or inside the declared set. If PostgreSQL refuses the attempted rejoin, the same storage is observed offline on its original timeline and the startup witness is retained.
- T17c and T34b retain the original operator-based refusals. The lab records separate limitation witnesses by admitting those endpoints and reevaluating the original observations against the actual receipts.

## Evidence

Each seed records the source anchors and decoded WAL, sealed archive hashes, branch and authority observations, snapshot receipts, and comparisons with the baselines. `audit_lineage.py` derives lost commits from the recorded fork, counts incorrect candidate verdicts, reports the limitation witnesses and operator-declaration refusals separately, and emits `case-counts.tsv` beside `audit.json`. T11 and T12 must be separately recorded reads. The T12 audit rehashes the three retained synthetic WAL segments against their archive inventory and checks both decoded COMMIT witnesses. The T14 and T35 debugger logs and the T23 startup log are required evidence.

The audit reports `PASS` for complete, consistent observations, `BLOCKED` for missing evidence and `FAIL` for an inconsistent observation. Both `BLOCKED` and `FAIL` return a nonzero exit status. The strengthened audit needs the private segment witnesses from a new run. Historical archives remain reproducible with their recorded auditor revision.

Keep the raw observation, log and segment files in private evidence storage. New hosted lineage artifacts contain checked source and build metadata and audit summaries. The private WAL segment directory is excluded from publication.

The client proof in TXA-4 covers the initial coverage decision, authority configuration and change detection, production endpoint identity, and token transport. TXA-6 covers token v2 and the bounded history and replay checks under application privileges. TXA-7 reruns the evidence against the C validator with varied fork placement and write load. TXA-8 measures extra WAL in the capture path. [Carried-over acceptance items](../docs/decisions.md#carried-over-acceptance-items)

[TXA-03 result](../evidence/TXA-3/result.md) · [Validation matrix](../docs/validation.md)

## Optional target WAL verification

B6 uses the start and end LSN, low 32 bits of the XID, and microsecond commit time in the exact v2 token. It compares all four fields with a `Transaction/COMMIT` from `pg_get_wal_record_info` on the standby. The lab records each baseline release decision and the optional gate's result. The gate preserves baseline refusals and requires a verified record for a candidate release.

The record check reports `VERIFIED` for an exact match, `RECORD_MISMATCH` for a different record, `WAL_UNKNOWN` for unreadable WAL and `WAL_PRIVILEGE_UNKNOWN` for insufficient SQL privilege. The lab's inspection connections run in autocommit. The MVP continues to use the operator's endpoint designation and the scope in D2. [Decisions](../docs/decisions.md)

Run the focused checks against the pinned installed build with psycopg2. Reserve three consecutive 24-port blocks outside the ephemeral range. The runner exercises promotion and rollback cases, a repeated first transaction from a stopped snapshot, normal standby WAL recycling, and the stock privilege grants.

```bash
export PG_CONFIG="$TXA_BUILD_ROOT/pg/REL_19_0/bin/pg_config"
b6_parent=$(mktemp -d /var/tmp/pg_txanchor-b6.XXXXXX)
python3 -B lab/verify_record_verification.py --root "$b6_parent/run" --port 21480
```

Set `TXA3_VERIFY_RECORDS=1` for `verify_lineage.sh` to include the optional check in the full debugger matrix. The optional audit reconciles the target WAL rows with the existing scenario observations and the independent writer oracle.
