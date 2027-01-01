# pg_txanchor

[![CI](https://github.com/baremonconsulting/pg_txanchor/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/baremonconsulting/pg_txanchor/actions/workflows/ci.yml)

**Laboratory prototype.** `pg_txanchor` (TXAnchor) is a PostgreSQL extension and validation suite. It explores how a client can prove that a physical replica has replayed a specific commit before it returns a read result, including after a supported promotion.

The first experimental preview has GitHub tag `v0.6.0-preview.1` and SQL extension version 0.6.0. Version 0.7.0 on `main` adds an experimental contract negotiation and is not part of a published preview. Publication status and source snapshots are listed on [GitHub Releases](https://github.com/baremonconsulting/pg_txanchor/releases). The preview qualifies direct connections to a PostgreSQL 19.0 writer and physical standby on Linux x86-64, with protected reads of synthetic receipts in one database. Development evidence also covers a bounded application-table profile under the same physical topology. Both profiles are for laboratory use.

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

This example shows capture on the writer. It assumes an eligible `app_widget` table and a role with the required privileges. On a new direct connection, first send `SELECT txanchor.negotiate()` as a standalone simple query, outside a transaction block. The statement loads the library on the backend and reports its state; continue only if the state of `txa-physical/1` is `ready`. Send each command separately. Continue with the writes only if `arm` returns `ARMED`. Take the token in the first statement after `COMMIT`.

```sql
BEGIN;
SELECT txanchor.arm('request-1');
INSERT INTO app_widget (id, label) VALUES (10, 'new');
UPDATE app_widget SET label = 'ready' WHERE id = 10;
COMMIT;
SELECT txanchor.take_commit_token('request-1');
```

The rules for the connection and the statements that capture accepts are in the [capture protocol](lab/README.md#exact-capture-protocol). The role grants, the Python reference client and a protected-read example are in the [direct read section](lab/README.md#direct-read-candidate) of the lab guide.

**Experimental token report.** From version 0.6.0 a client can arm with `txanchor.arm('request-1', 'report')` and receive the result without `take_commit_token`. The server sends it as the reported parameter `pg_txanchor.commit_token`, with the ReadyForQuery that follows the `COMMIT`. The client checks first that the server offers this and that its role may use it, and accepts the value only if the sequence number and request ID equal those of its own `arm`, compared as strings. Otherwise the transaction has no token. The value format and the new signature may still change, and its effect on capture overhead has been measured only together with the other changes of version 0.6.0. [Token report](lab/README.md#token-report-experimental)

**Experimental contract negotiation.** From version 0.7.0, `txanchor.negotiate()` returns one JSON document with the contract identifier that the server offers, `txa-physical/1`, its state, the capability words, the accepted arming modes and an incarnation of the backend. The state is `ready` or one reason of a closed list: `SERVER_VERSION_UNQUALIFIED`, `BACKEND_INCARNATION_UNAVAILABLE` or `PROTOCOL_UNPROVED`. The laboratory client sends the statement first in every session. It refuses with `UNSUPPORTED` and a reason when the function, the privilege or a usable state is missing, before it sends any statement of the protocol. The function and the format of its answer may still change. [Contract negotiation](lab/README.md#contract-negotiation-experimental)

## What is verified

At [`b66a931e`](https://github.com/baremonconsulting/pg_txanchor/commit/b66a931e525f0de106ab25a497ef9fa32b8a6a8f), the [pinned CI job](https://github.com/baremonconsulting/pg_txanchor/actions/runs/51125497262) and all 15 phases of the [direct-profile qualification](https://github.com/baremonconsulting/pg_txanchor/actions/runs/51125497448) passed. The direct suite covered 46 cases, 1,032 protected-read attempts and 1,000 transport cycles. The separate 20-seed matrix recorded 33,037 reads with zero false `SATISFIED`, zero false `DIVERGED` and zero eligible anchors refused. All 13 model runs produced the expected outcomes. The `REL_19_STABLE` early-warning job failed the pipeline regression. Only the pinned build is qualified.

The earlier results below apply to the revisions shown. To reproduce a run, use its recorded source, manifest and commands. The [evidence audit](evidence/TXA-14/result.md) describes the checks and the limits of re-auditing older runs.

| Area | Result | Recorded for |
| --- | --- | --- |
| Exact commit capture | 10,016 application commits and 10,016 receipt commits, from 32 concurrent sessions each, matched independently decoded WAL and writer history. Excluded cases returned no exact anchor. [Evidence](evidence/TXA-2/result.md) | Token v2 candidate, [#7](https://github.com/baremonconsulting/pg_txanchor/pull/7) |
| Lineage and authority, Python model | 20 seeds and 2,530 exact anchors with zero false `SATISFIED` and zero false `DIVERGED`. Exclusion of clones and snapshot-restored nodes relies on the operator's endpoint designation. [Evidence](evidence/TXA-3/result.md) | Archive v1 at `599194c`, archive v2 at `dbd37ab` |
| Direct protocol | 46 named cases and 1,032 protected-read attempts with zero false `SATISFIED` and zero false `DIVERGED`. [Evidence](evidence/TXA-4/result.md) | [Frozen source and manifest](evidence/TXA-4/result.md#reproduce) |
| 0.5.0 validator, reference client and bounded TLA+ model | 20 seeds and 33,037 outcomes with zero false `SATISFIED`, zero false `DIVERGED` and zero eligible anchors refused. TLC explored 412 reachable states with all five invariants holding. [Evidence](evidence/TXA-7/result.md) | Commit `b1071e5` |
| 0.6.0 full direct-profile qualification | All 15 phases passed, including 46 direct cases and the 20-seed candidate matrix with 33,037 outcomes. Zero false `SATISFIED`, zero false `DIVERGED` and zero eligible anchors refused. [Evidence](evidence/TXA-15/result.md) | Commit `97aa2dbd` |
| Bounded application-table proof | 26 genuine writes, 20 protected reads, zero false `SATISFIED` or `DIVERGED`. Six invariants held over 2,184 distinct model states. The original 46-case receipt protocol also passed. [Evidence](evidence/TXA-23/result.md) | Commit `4aba53ea` |

[CI](.github/workflows/ci.yml) runs on pushes to `main`, pull requests, Mondays and manual dispatch. It covers the repository tests, capture, token report, PGXS regression, replay, reference client, lineage, contract negotiation and the shared protected cycle. The [direct-profile workflow](.github/workflows/direct-profile.yml) determines the qualification scope on every pull request and push to `main`. Technical changes require the full qualification, and ordinary documentation and data evidence changes can qualify with the pinned repository CI. Scheduled and manual runs always perform the full qualification. [Testing](TESTING.md)

## Scope and limitations

- **PostgreSQL build.** The tested source is [PostgreSQL 19.0, `REL_19_0`](https://github.com/postgres/postgres/commit/5c839a2a08b9b87a349be97371fac6c5a2873b10). The extension builds only against 19.0. If the library loads on a server reporting a different PostgreSQL 19 minor version, it installs no hooks and refuses capture and protected reads. A server of another major release rejects the library.
- **Topology.** Physical replication, one database, one authoritative writer lineage designated by the operator, and direct connections only. Connection pools, poolers, proxies, logical replication, multi-primary operation, two-phase commit and cross-database transactions are out of scope. The operator must exclude independent clones and nodes restored from VM or storage snapshots.
- **Branches of equal history.** Two writers promoted from the same base at the same record, and a writer restored on its own timeline from a stopped copy, agree in everything that a token carries about its origin, and reuse each other's WAL positions and transaction IDs. The operator's authority file therefore supplies a lineage incarnation for each timeline, and a read whose dependency was issued under another incarnation returns `AUTHORITY_UNKNOWN`. This depends on the operator: every writer branch, including a restored writer, needs its own randomly generated value, which must not be derived from the system identifier, timeline, fork point or history. A read can still be released without its commit when two branches carry one incarnation, when a restore is not declared as a new branch, or when a designated reader replays the excluded branch. Both workloads of the reference client use the incarnation, and a token without one cannot be read. [Issuing lineage](lab/README.md#validate-txa-59)
- **Capture.** Explicitly armed top-level transactions with `INSERT ... VALUES` or `DEFAULT VALUES`, single-table `UPDATE` and single-table `DELETE` on ordinary permanent heap tables. Rewrite rules, user triggers, partitioning, sequence access and writes to temporary, unlogged or foreign tables invalidate the request. Foreign keys qualify only as immediate, non-deferrable `NO ACTION` or `RESTRICT`.
- **Laboratory workloads.** The published preview uses the synthetic receipt table, `txanchor.capture_receipts`. The TXA-23 development proof covers one fixed, parameterized application-table lookup with bounded input and output, trusted capture ownership and an exclusive direct session. See the [application-table qualification](lab/README.md#validate-txa-23). Both workloads run through one shared protected cycle.
- **Token origin.** The candidate assumes that tokens come from trusted service clients. Tokens are not authenticated. Possession of a token does not grant SQL access.
- **One owner per session.** A token belongs to one request and one physical backend. The protocol assumes a single owner of the connection from `arm` to `take_commit_token`, or with the token report until the client has read the value after the ReadyForQuery of its `COMMIT`, and from validation to the release of the result. The reference client refuses a second request on a session until the first one is decided.
- **Three version identifiers.** The extension version in `pg_extension.extversion` is `0.7.0`. The capture probe still reports `pg_txanchor/0.4.0 pg19-exact-capture-probe` from `txanchor.probe_version()`. The validator still reports `pg_txanchor/0.6.0 txa-v2-exact direct-physical token-report` from `txanchor.capabilities()`. Version 0.7.0 changes neither string. `txanchor.negotiate()` returns the extension version and the library version only as diagnostics, and a client must not branch on them. The reference client reads neither string and negotiates with `txanchor.negotiate()`, also for the experimental token report.
- **Token report.** The token report is experimental. It needs a driver that exposes ParameterStatus; the lab uses libpq and psycopg2. The value stays in the backend and in the driver's copy until the next value or clear, so run `DISCARD ALL` before the connection passes to another application user. Other drivers and connection poolers are not verified, and a pooler that drops ParameterStatus leaves the transaction without a token. With the library in `shared_preload_libraries`, every connection receives the parameter with an empty value at startup, and an upgrade to 0.6.0 or to 0.7.0 needs a server restart before `ALTER EXTENSION`.
- **Contract negotiation.** `txanchor.negotiate()` is experimental. Its state covers the release of the server, the incarnation of the backend and the query protocol. It does not cover the role of the node or the durability settings `fsync`, `wal_level` and `synchronous_commit`. The server judges durability at `COMMIT`, because a transaction can change `synchronous_commit` itself: after a commit without proven durability the server answers `UNAVAILABLE:DURABILITY_UNPROVED` and the reference client returns `COMMITTED_NO_TOKEN` without a token. A call inside an armed transaction, or between `COMMIT` and `take_commit_token`, counts as another statement and leaves the transaction without a token. The answer has no node identifier. The laboratory client keeps a `ready` result for the life of one session and compares the incarnation in every answer that a read decides from with it. [Contract negotiation](lab/README.md#contract-negotiation-experimental)
- **Synchronous replication.** Capture leaves the application's `synchronous_commit` setting in place. If a required synchronous standby stops acknowledging WAL, `COMMIT` can wait beyond `statement_timeout`. In the laboratory, cancelling that wait returned a warning, a successful local commit and an exact token. The standby could still be behind. Backend termination or connection loss before the reply left the client with `COMMIT_UNKNOWN`. Losing the connection after a successful reply but before token retrieval gave `COMMITTED_NO_TOKEN`. Setting `synchronous_commit` to `local` avoids the wait and changes the application's durability guarantee. Resolve an uncertain outcome before retrying a non-idempotent write.
- **Waiting reads.** Each waiting read holds its own connection through the final check. The reference client accepts a timeout of 1 to 60,000 ms for a single `WAIT`. Every request of the reference client has a deadline, which is experimental like the client itself. It covers the client's queue, `COMMIT`, token retrieval and the read. At the deadline the client cancels the running statement and gives its session up if that has not ended one second later; a capture still reports the real state of its write. The deadline decides whether a row may be released. It does not promise when the result reaches the caller. Finite limits bound the reader sessions, the queue and the connections of one client object, and a read that still has time and finds the queue full is `REJECTED` at once. A read that has no more time left than its reserve for the final checks, 1 second by default, gets no session. The limits do not count other clients or processes. [Deadline and bounded reads](lab/README.md#end-to-end-deadline-and-bounded-reads)
- **Capture overhead.** In a laboratory comparison with a single-row `INSERT`, capture missed the former target of less than 10% TPS loss. Most of the measured cost was fixed per transaction. There is no current percentage target. Further optimisation is deferred. [Benchmark and acceptance](docs/validation.md#benchmark-and-candidate-acceptance)
- **Reference client.** The Python client in `lab/` is laboratory code. It is not a packaged library and its interface is not stable. One module decides every write and every read; the backend lease, the direct transport adapter and the operator's declaration are separate from it, but no second adapter exists. The evidence that a write ran on one backend is the authenticated direct connection. The answers of the servers alone would not show every exchange of the backend below a connection. [Shared protected cycle](lab/README.md#validate-txa-61)
- **Capture internals.** [#13](https://github.com/baremonconsulting/pg_txanchor/pull/13) lists further known limitations of the capture path.

The complete scope is in [docs/scope.md](docs/scope.md).

## Build and test

The lab builds PostgreSQL 19.0 from source and runs disposable clusters on loopback ports. The [lab guide](lab/README.md#build-and-validate) uses Python 3.11 or later for the matrix. The following commands assume Debian or Ubuntu with Git, Make and a C compiler.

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

## Install, upgrade and remove in a disposable lab

`lab/start_lab.sh` builds and installs the extension and enables it in `txanchor_lab`. For a separate disposable PostgreSQL 19.0 installation, set `PG_CONFIG` to the absolute path of that build's `pg_config`. From a clean source tree, check the version and install the files into each PostgreSQL installation used by the writer or a standby.

```bash
"$PG_CONFIG" --version
make PG_CONFIG="$PG_CONFIG"
make install PG_CONFIG="$PG_CONFIG"
```

**Install.** As a database superuser on the writer, run `CREATE EXTENSION pg_txanchor` in the test database. PostgreSQL uses the 0.4.0 installation script and three updates to reach 0.7.0. The extension creates its own `txanchor` schema and cannot be relocated. Let physical replication carry the database changes to the standby.

**Upgrade.** Stop client activity and install the new files as above. Reconnect sessions that loaded the old library. If the library is in `shared_preload_libraries`, restart the affected servers before updating the database. As the extension owner, run `ALTER EXTENSION pg_txanchor UPDATE TO '0.7.0'` on the writer. The update adds `txanchor.negotiate()` and grants it to nobody: grant EXECUTE on `txanchor.negotiate()` to the roles of the writer and the reader sessions. The tested update from 0.6.0 retained the existing grants on `txanchor.arm(text)` and `txanchor.validate(text)`, and the tested updates from 0.4.0 and 0.5.0 to 0.6.0 retained the grant on `txanchor.arm(text)`. The `txanchor.arm(text, text)` overload of version 0.6.0 needs its own `EXECUTE` grant for report delivery. A database that has not been updated, a session that still holds the old library and a standby with an older or a missing library fail the negotiation; the [lab guide](lab/README.md#contract-negotiation-experimental) lists the SQLSTATE of each state.

**Check.** In the same database, `SELECT extversion FROM pg_extension WHERE extname = 'pg_txanchor'` should return `0.7.0`. Check the [role grants](lab/README.md#direct-read-candidate) after either installation or upgrade. Grant only the required client functions and receipt columns. Keep history diagnostics separate.

**Remove.** Stop clients and save any receipts you need. As the extension owner, run `DROP EXTENSION pg_txanchor` in each affected database on the writer. This drops the extension's schema, functions and receipt table, including its rows. If other objects depend on the extension, review those dependencies before proceeding. Check that the version query returns no rows and let the standbys replay the change.

Before removing files, make sure no other database or cluster uses the installation. Remove any `pg_txanchor` preload setting and restart affected servers. Close sessions that loaded the library. From the same source tree, run `make uninstall PG_CONFIG="$PG_CONFIG"` for each installation that received the files.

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
