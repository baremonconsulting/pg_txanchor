# pg_txanchor

[![CI](https://github.com/baremonconsulting/pg_txanchor/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/baremonconsulting/pg_txanchor/actions/workflows/ci.yml)

**Laboratory prototype.** `pg_txanchor` (TXAnchor) is a PostgreSQL extension and validation suite. It explores how a client can prove that a physical replica has replayed a specific commit before it returns a read result, including after a supported promotion.

Version 0.6.0 on `main` is an unreleased development candidate. It is qualified only for PostgreSQL 19.0 on Linux x86-64 and is not intended for production use. No release has been published.

## The problem

After a failover, a physical replica can reach a higher log position (LSN) than a commit and still be missing that commit. A branch of history that forked before the commit can advance past its LSN without ever containing it. A successful `WAIT FOR LSN` alone therefore cannot prove that the replica followed the right history. In the lineage evidence, a comparison by LSN alone accepted 1,395 observations of lost writes. [Lineage evidence](evidence/TXA-3/result.md)

## How it works

1. **Anchor the write.** On a direct connection to the writer, the application arms a top-level transaction with `txanchor.arm()`, commits, and takes a one-use token with `txanchor.take_commit_token()`. The token (`TXA1:v2:exact:…`) names the system, the database, the timeline, the transaction ID and the exact COMMIT record, and carries a digest of the writer's timeline history.
2. **Check the replica.** On a direct connection to the standby, `txanchor.validate()` compares the token with the local timeline history and the completed replay position. The reference client also checks the operator's declaration of the authoritative writer and the eligible endpoints.
3. **Wait if the replica is behind.** For a compatible standby the client can issue a bounded `WAIT FOR LSN` outside a transaction block. It then repeats the checks.
4. **Read from a fresh snapshot** on the same physical connection, and hold the result.
5. **Check again before release.** The client verifies that replay through the latest started WAL record still belongs to the authoritative history. Only then does it return the result as `SATISFIED`. Otherwise it returns a typed refusal such as `BEHIND`, `DIVERGED`, `TOPOLOGY_CHANGED` or `HISTORY_UNKNOWN`.

`COVERED` and `SATISFIED` are different statements. `txanchor.validate()` returns the local outcome `COVERED` when the complete COMMIT record of the token lies within the standby's completed replay. `SATISFIED` is the outcome of the whole protocol in the reference client: covering replay before the snapshot, the same physical connection throughout, and the final check of authority and started replay. A local `COVERED` alone does not justify returning a read.

The full contract and all outcomes are in the [consistency contract](docs/consistency-contract.md). The token format is in the [lab guide](lab/README.md#exact-token-v2).

## Example

Capture on the writer. Send each command as a separate statement.

```sql
BEGIN;
SELECT txanchor.arm('request-1');
INSERT INTO app_widget (id, label) VALUES (10, 'new');
UPDATE app_widget SET label = 'ready' WHERE id = 10;
COMMIT;
SELECT txanchor.take_commit_token('request-1');
```

`arm` returns `ARMED` when capture can start. The rules for the connection and the statements that capture accepts are in the [capture protocol](lab/README.md#exact-capture-protocol). The role grants, the Python reference client and a protected-read example are in the [direct read section](lab/README.md#direct-read-candidate) of the lab guide.

**Experimental token report.** From version 0.6.0 a client can arm with `txanchor.arm('request-1', 'report')` and receive the result without `take_commit_token`. The server sends it as the reported parameter `pg_txanchor.commit_token`, with the ReadyForQuery that follows the `COMMIT`. The client checks first that the server offers this and that its role may use it, and accepts the value only if the sequence number and request ID equal those of its own `arm`, compared as strings. Otherwise the transaction has no token. The value format and the new signature may still change, and its effect on capture overhead has been measured only together with the other changes of version 0.6.0. [Token report](lab/README.md#token-report-experimental)

## What is verified

Each result applies to the source revision named in its evidence. To reproduce one, check out that revision, verify the tree against the source manifest in the evidence directory and run the recorded commands.

| Area | Result | Recorded for | In CI |
| --- | --- | --- | --- |
| Exact commit capture | 10,016 application commits and 10,016 receipt commits, from 32 concurrent sessions each, matched independently decoded WAL and writer history. Excluded cases returned no exact anchor. [Evidence](evidence/TXA-2/result.md) | Token v2 candidate, [#7](https://github.com/baremonconsulting/pg_txanchor/pull/7) | Yes |
| Lineage and authority, Python model | 20 seeds and 2,530 exact anchors with zero false `SATISFIED` and zero false `DIVERGED`. Exclusion of clones and snapshot-restored nodes relies on the operator's endpoint designation. [Evidence](evidence/TXA-3/result.md) | Archive v1 at `599194c`, archive v2 at `dbd37ab` | Yes |
| Direct protocol | 46 named cases and 1,032 protected-read attempts with zero false `SATISFIED` and zero false `DIVERGED`. [Evidence](evidence/TXA-4/result.md) | [Frozen source and manifest](evidence/TXA-4/result.md#reproduce) | No |
| 0.5.0 candidate: C validator, reference client and bounded TLA+ model | 20 seeds and 33,037 outcomes with zero false `SATISFIED`, zero false `DIVERGED` and zero eligible anchors refused. TLC explored 412 reachable states with all five invariants holding. [Evidence](evidence/TXA-7/result.md) | Commit `b1071e5` | No |
| 0.6.0 full direct-profile qualification | All 15 phases passed, including 46 direct cases and the 20-seed candidate matrix with 33,037 outcomes. Zero false `SATISFIED`, zero false `DIVERGED` and zero eligible anchors refused. [Evidence](evidence/TXA-15/result.md) | Commit `97aa2dbd` | Scheduled |

The CI workflow runs the repository tests, the exact capture matrix, the PGXS regression suites, the physical replay check and the lineage matrix on every push to `main` and on every pull request. It also runs the bulk sample of the capture matrix and the reference client with the experimental token report. The [full direct-profile qualification](.github/workflows/direct-profile.yml) runs the production, stock, replay-barrier, candidate and model suites on a schedule and on manual dispatch. [Testing](TESTING.md)

## Scope and limitations

- **PostgreSQL build.** The extension builds only against PostgreSQL 19.0 and is tested on the `REL_19_0` source. On another PostgreSQL 19 minor release the library loads without hooks and refuses capture and protected reads. A server of another major release rejects the library.
- **Topology.** Physical replication, one database, one authoritative writer lineage designated by the operator, and direct connections only. Connection poolers, logical replication, multi-primary operation, two-phase commit and cross-database transactions are out of scope. VM or storage snapshot restore and independent clones are unsupported; their exclusion relies on the operator's endpoint designation.
- **Capture.** Explicitly armed top-level transactions with `INSERT ... VALUES` or `DEFAULT VALUES`, single-table `UPDATE` and single-table `DELETE` on ordinary permanent heap tables. Rewrite rules, user triggers, partitioning, sequence access and writes to temporary, unlogged or foreign tables invalidate the request. Foreign keys qualify only as immediate, non-deferrable `NO ACTION` or `RESTRICT`.
- **Laboratory receipt.** The evidence for protected reads uses the extension's synthetic receipt table, `txanchor.capture_receipts`. Protected reads of application tables are not part of the evidence.
- **Token origin.** The candidate assumes that tokens come from trusted service clients. Tokens are not authenticated. Possession of a token does not grant SQL access.
- **One owner per session.** A token belongs to one request and one physical backend. The protocol assumes a single owner of the connection from `arm` to `take_commit_token`, or with the token report until the client has read the value after the ReadyForQuery of its `COMMIT`, and from validation to the release of the result.
- **Three version identifiers.** The extension version (`0.6.0`), the capture build (`txanchor.probe_version()`) and the validator profile (`txanchor.capabilities()`) are separate. Only the experimental token report is negotiated, through `txanchor.capabilities()` and the privilege on `txanchor.arm(text, text)`.
- **Token report.** The token report is experimental. It needs a driver that exposes ParameterStatus; the lab uses libpq and psycopg2. The value stays in the backend and in the driver's copy until the next value or clear, so run `DISCARD ALL` before the connection passes to another application user. Other drivers and connection poolers are not verified, and a pooler that drops ParameterStatus leaves the transaction without a token. With the library in `shared_preload_libraries`, every connection receives the parameter with an empty value at startup, and an upgrade to 0.6.0 needs a server restart before `ALTER EXTENSION`.
- **Capture overhead.** No percentage target is set for the TPS loss of capture. The earlier target of less than 10% for a micro-transaction with a single SQL statement was not met in laboratory measurements, and further optimisation of capture is not planned. Most of the overhead is fixed per transaction, so its relative share is highest for such micro-transactions. Other transaction shapes have not been measured. [Benchmark and acceptance](docs/validation.md#benchmark-and-candidate-acceptance)
- **Reference client.** The Python client in `lab/` is laboratory code. It is not a packaged library and its interface is not stable.
- **Capture internals.** [#13](https://github.com/baremonconsulting/pg_txanchor/pull/13) lists further known limitations of the capture path.

The complete scope is in [docs/scope.md](docs/scope.md).

## Build and test

The lab builds PostgreSQL 19.0 from source and runs disposable clusters on loopback ports. On Debian or Ubuntu:

```bash
sudo apt-get install bison flex libicu-dev libipc-run-perl libreadline-dev libssl-dev zlib1g-dev python3-psycopg2 shellcheck
export TXA_BUILD_ROOT="$(mktemp -d /var/tmp/pg_txanchor-build.XXXXXX)"
LAB_ROOT="$TXA_BUILD_ROOT" ./lab/build_pg19.sh
export PG_CONFIG="$TXA_BUILD_ROOT/pg/REL_19_0/bin/pg_config"
export LAB_ROOT="$(mktemp -d /var/tmp/pg_txanchor-lab.XXXXXX)"
export PRIMARY_PORT=15491 STANDBY_PORT=15492
./lab/start_lab.sh
./lab/verify_exact_capture.sh
PGHOST=127.0.0.1 PGPORT="$PRIMARY_PORT" make installcheck PG_CONFIG="$PG_CONFIG"
./lab/verify_replay.sh
./lab/stop_lab.sh
```

[TESTING.md](TESTING.md) describes every test layer. The [lab guide](lab/README.md) has the details.

## Documentation

- [Scope](docs/scope.md)
- [Consistency contract](docs/consistency-contract.md)
- [Architecture](docs/architecture.md)
- [Validation plan](docs/validation.md)
- [Decisions](docs/decisions.md)
- [Lab guide](lab/README.md) and [lineage lab](lab/TXA-3.md)
- [Bounded TLA+ model](model/README.md)
- [Testing](TESTING.md) · [Changelog](CHANGELOG.md) · [Contributing](CONTRIBUTING.md) · [Security policy](SECURITY.md)

## Names used in this repository

| Name | Meaning |
| --- | --- |
| TXAnchor, `pg_txanchor`, `txanchor` | The project, the extension and its SQL schema. |
| TXA v2 | The current token format, `TXA1:v2:exact:…`. |
| `TXA-1`, `TXA-2`, … | Work item identifiers used in evidence, tests and pull requests. The tracker is not public. |
| `T01`–`T36`, `G1-C1`–`G1-C6` | Test scenarios and feasibility criteria in the [validation plan](docs/validation.md). The token report checks have their own numbers there. |
| `R1` | The value format of the experimental token report, `R1:<seq>:<request-id>:<outcome>`. |
| `D1`–`D7` | Decisions in [docs/decisions.md](docs/decisions.md). |
| CHOBOT | The end-to-end protocol for carrying a commit dependency to a protected read. Direct physical replication is its first reference profile. Further topology adapters require their own proofs. |

## Project status

Jan Suchánek is the sole merge and release authority. No release is created automatically from CI. The project makes no support or response-time commitment. For questions, use the [Baremon contact page](https://www.baremon.eu/contact/). Report suspected vulnerabilities as described in the [security policy](SECURITY.md).

## Licence

PostgreSQL License (SPDX identifier `PostgreSQL`). Copyright (c) 2026, Baremon s.r.o. [Licence text](LICENSE)
