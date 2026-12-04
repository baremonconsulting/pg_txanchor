# TXA-1 PostgreSQL 19 lab

The lab uses a pinned PostgreSQL `REL_19_0` development build, one primary and one physical streaming standby on loopback-only ports. It creates synthetic receipt data, builds and installs the PGXS probe, and proves that a committed receipt becomes visible after completed physical replay.

## Prerequisites

On Debian/Ubuntu, install the PostgreSQL build dependencies:

```bash
sudo apt-get install bison flex libicu-dev libipc-run-perl libreadline-dev libssl-dev zlib1g-dev
```

`libipc-run-perl` is required because the pinned build enables PostgreSQL TAP tests.

## Build PostgreSQL 19

```bash
./lab/build_pg19.sh
```

Recorded defaults:

- tag: `REL_19_0`;
- debug assertions and TAP support enabled;
- OpenSSL enabled;
- local prefix: `~/.local/pg_txanchor/pg/REL_19_0`.

The script records the resolved Git commit and `pg_config --configure` output in `~/.local/pg_txanchor/pg19-build-identity.txt`.

## Start and verify

```bash
./lab/start_lab.sh
./lab/verify_replay.sh
./lab/stop_lab.sh
```

Override `PG_CONFIG`, `LAB_ROOT`, `PRIMARY_PORT` and `STANDBY_PORT` when another isolated installation or port range is required. Evidence is written below `$LAB_ROOT/evidence`.

The first successful start stores the immutable lab identity in `$LAB_ROOT/lab.conf`. Later starts refuse changed PostgreSQL binaries or ports. An older cluster directory without this identity file is also refused; use a fresh `LAB_ROOT` rather than risking a connection to an unrelated server.

This lab proves only the TXA-1 baseline: PGXS loading and ordinary physical replay. It does not claim exact commit capture, authoritative timeline validation, protected reads, pooling support or release readiness.
