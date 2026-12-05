# pg_txanchor

TXAnchor explores failover-aware read-your-writes validation for PostgreSQL physical replication. The initial scope is PostgreSQL 19 on Linux x86-64, direct PostgreSQL connections, one database, and one operator-designated authoritative writer lineage.

## Validation status

TXA-1 established the PostgreSQL 19 PGXS and physical replay lab. TXA-2 proved exact commit capture for the approved D5 application DML and receipt-only cohorts on PostgreSQL 19.0. The v2 matrix matched 10,016 application commits and 10,016 receipt commits against independent WAL and writer history. [TXA-2 evidence](evidence/TXA-2/result.md)

TXA-3 proves lineage and authority rules at the model level. Exclusion of clones and snapshot-restored nodes relies on the operator's endpoint designation. [TXA-3 evidence](evidence/TXA-3/result.md) · [Lineage lab guide](lab/TXA-3.md)

TXA-4 passed the direct PostgreSQL 19.0 proof for 46 cases and 1,032 protected-read attempts, with zero false `SATISFIED` and zero false `DIVERGED` results. Jan accepted the laboratory proof at Human Review on 5 December 2026. [TXA-4 evidence](evidence/TXA-4/result.md)

## Build and test

```bash
export TXA_BUILD_ROOT="$(mktemp -d /var/tmp/pg_txanchor-build.XXXXXX)"
LAB_ROOT="$TXA_BUILD_ROOT" ./lab/build_pg19.sh
export PG_CONFIG="$TXA_BUILD_ROOT/pg/REL_19_0/bin/pg_config"
export LAB_ROOT="$(mktemp -d /var/tmp/pg_txanchor-lab.XXXXXX)"
./lab/start_lab.sh
./lab/verify_replay.sh
./lab/stop_lab.sh
```

See [the lab guide](lab/README.md) and [TXA-1 evidence](evidence/TXA-1/result.md).

## Project documents

- [Scope](docs/scope.md)
- [Consistency contract](docs/consistency-contract.md)
- [Architecture](docs/architecture.md)
- [Validation plan](docs/validation.md)

Jan Suchánek is the sole merge and release authority. No release is created automatically from CI.

## License

PostgreSQL License (SPDX identifier `PostgreSQL`). [License text](LICENSE)
