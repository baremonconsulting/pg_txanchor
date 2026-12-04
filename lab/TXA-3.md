# TXA-03 lineage and authority proof

This lab checks the exact-token lineage on PostgreSQL 19.0. It uses TXA-2 to capture logged receipts, a bounded Python history reader and a separate SQL snapshot to verify which receipts are present. The operator designation is part of each fixture and binds the direct loopback endpoints to the authoritative writer. Use TXA-04 for the client and the full protected-read protocol.

## Run

Build and install the pinned PostgreSQL and extension as in the [lab guide](README.md). The probe needs the assertion/debug build and its clean `REL_19_0` source checkout. It needs Python with psycopg2 and GDB that can attach to the lab's own PostgreSQL startup processes. Set `TXA3_GDB_PREFIX` to an authorized debugger invocation if the lab's ptrace configuration requires it.

```bash
export PG_CONFIG="$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config"
export TXA3_PG_SRC="$HOME/.local/pg_txanchor/src/postgresql-REL_19_0"
export TXA3_ROOT="$HOME/.local/pg_txanchor/txa3-run-41031"
export TXA3_PORT=55801
export TXA3_SEED=41031 TXA3_RUNS=20 TXA3_JOBS=2
make all install PG_CONFIG="$PG_CONFIG"
./lab/verify_lineage.sh
python3 -B lab/audit_lineage.py "$TXA3_ROOT/matrix"
```

Choose a fresh root with room for retained clusters and an unused port range. The runner reserves 24 sequential loopback ports per seed. The test topology has one primary and up to two active standbys. Alternate promotion branches and unsupported controls use isolated data directories. The scripts stop their own servers and keep the data, WAL copies and diagnostics.

The matrix prepares an independently archived original WAL stream and a bounded prefix. It creates the prefix before the marker COMMIT is written and zeros the tail after the inherited record. The lossy promotion server receives its backup and prefix from that isolated archive. The other archive retains the old marker and lost writes for the oracle. The ordinary and lossy scenarios include at least 100 tracked exact tokens. T27 also measures distinct conservative watermark positions against the surviving receipts.

The T35 debugger stops startup after redo of the first out-of-prefix COMMIT and before completed replay publication. The proof compares the protected snapshot's marker receipt with both replay pairs from a separate session. The T14 gate stops before publication of the first new-timeline replay record and measures the received timeline at the downstream standby. These are fixture controls on the stock binary, with the source lines derived from the verified release checkout.

## Evidence

Each seed records the source anchors and decoded WAL, sealed archive hashes, branch and authority observations, snapshot receipts, comparisons with the baselines and exact outcomes. `audit_lineage.py` reconciles the recorded case results with the original capture records, checks the required cohort sizes and independently checks the replay gate observations. A missing oracle or fixture barrier leaves the run blocked. The baseline comparisons demonstrate sensitivity when numeric or completed-only checks would accept a missing receipt or stale topology.

[TXA-03 result](../evidence/TXA-3/result.md) · [Validation matrix](../docs/validation.md)
