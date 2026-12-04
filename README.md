# pg_txanchor

TXAnchor explores failover-aware read-your-writes validation for PostgreSQL physical replication. The initial scope is PostgreSQL 19 on Linux x86-64, direct PostgreSQL connections, one database, and one operator-designated authoritative writer lineage.

## TXA-1 status

The repository currently contains a minimal PGXS probe and a reproducible disposable PostgreSQL 19 primary/standby lab. TXA-1 proves extension build/loading and ordinary physical replay only. It does **not** yet prove exact commit capture, timeline authority, the protected-read protocol, pooling support, or release readiness.

## Build and test

```bash
./lab/build_pg19.sh
PG_CONFIG="$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config" \
  LAB_ROOT="$HOME/.local/pg_txanchor/lab" \
  ./lab/start_lab.sh
PG_CONFIG="$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config" \
  LAB_ROOT="$HOME/.local/pg_txanchor/lab" \
  ./lab/verify_replay.sh
PG_CONFIG="$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config" \
  LAB_ROOT="$HOME/.local/pg_txanchor/lab" \
  ./lab/stop_lab.sh
```

See [the lab guide](lab/README.md) and [TXA-1 evidence](evidence/TXA-1/result.md).

## Project documents

- [Scope](docs/scope.md)
- [Consistency contract](docs/consistency-contract.md)
- [Architecture](docs/architecture.md)
- [Validation plan](docs/validation.md)

Jan Suchánek is the sole merge and release authority. No release is created automatically from CI.
