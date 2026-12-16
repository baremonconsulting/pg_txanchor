# TXA-1 — PostgreSQL 19 lab result

## Actual result

PASS. A reproducible PostgreSQL 19 development build, PGXS probe, synthetic receipt table, primary and physical streaming standby were created on the lab host. The extension regression test passed and a committed receipt was observed on the standby after completed replay reached the writer's flush LSN.

## PostgreSQL identity

- Source tag: `REL_19_0`
- Source commit: `5c839a2a08b9b87a349be97371fac6c5a2873b10`
- Server: `PostgreSQL 19.0`
- Configure: `--enable-debug --enable-cassert --enable-tap-tests --with-openssl`
- Build prefix: `/var/tmp/pg_txanchor/workspace/pg_txanchor-txa1/.lab-build/pg/REL_19_0`

## Commands

```bash
LAB_ROOT=/var/tmp/pg_txanchor/workspace/pg_txanchor-txa1/.lab-build JOBS=4 ./lab/build_pg19.sh

PG_CONFIG=/var/tmp/pg_txanchor/workspace/pg_txanchor-txa1/.lab-build/pg/REL_19_0/bin/pg_config \
LAB_ROOT=/var/tmp/pg_txanchor/workspace/pg_txanchor-txa1/.lab-runtime-final.hofKlQ \
PRIMARY_PORT=55491 STANDBY_PORT=55492 \
./lab/start_lab.sh

PGHOST=127.0.0.1 PGPORT=55491 PGUSER=lab-user PGDATABASE=txanchor_lab \
make installcheck PG_CONFIG=/var/tmp/pg_txanchor/workspace/pg_txanchor-txa1/.lab-build/pg/REL_19_0/bin/pg_config

PG_CONFIG=/var/tmp/pg_txanchor/workspace/pg_txanchor-txa1/.lab-build/pg/REL_19_0/bin/pg_config \
LAB_ROOT=/var/tmp/pg_txanchor/workspace/pg_txanchor-txa1/.lab-runtime-final.hofKlQ \
PRIMARY_PORT=55491 STANDBY_PORT=55492 \
./lab/verify_replay.sh
```

## Observed replay

- Operation: `txa1-20261204T074556Z-14798`
- Writer flush LSN: `0/03464C38`
- Standby replay LSN: `0/03464C38`
- Standby row: `txa1-20261204T074556Z-14798|physical-replay-proof`
- Primary system identifier: `7715351910063924295`, recovery `false`
- Standby system identifier: `7715351910063924295`, recovery `true`
- PGXS regression: `1/1` passed
- Reuse guard: changing the primary port for the same lab root returned exit `2` with `REFUSE: PRIMARY_PORT differs from existing lab` before any SQL mutation.

The disposable clusters were stopped after evidence capture. The lab retained the build, data directories and raw outputs. This directory contains the publication copy.

## Scope and limitation

This result demonstrates the TXA-1 baseline only. It does not claim exact COMMIT-record capture, timeline/authority proof, protected reads, or release readiness.

## Lessons Learned

PostgreSQL reserves the `pg_` prefix for system schemas. The extension remains named `pg_txanchor`, but its SQL objects use schema `txanchor`. A reusable lab root also needs an immutable identity file and live server identity checks; the presence of `PG_VERSION` alone is not safe evidence that a requested port belongs to that cluster.

**Amendment (2026-12-16).** The publication copies use neutral lab paths and account labels. The recorded feasibility results are preserved.
