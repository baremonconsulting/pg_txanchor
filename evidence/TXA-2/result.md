# TXA-2 exact commit capture · Human Review

**G1-C1 passed for the receipt-only cohort on PostgreSQL 19.0.** The Azure run matched all 10,016 armed transactions to individual decoded COMMIT records across 32 concurrent physical sessions. Every session completed 313 eligible transactions, and 4,992 transactions used a released savepoint. Across the bulk run and focused fixtures, 10,030 exact tokens matched the independent records, including the boundary alignment controls. The 33 excluded attempts returned zero exact tokens. [Machine audit](final/token-audit.json) · [Case results](final/capture/cases.jsonl)

## Scope of this result

- This result proves capture via `XactLastCommitEnd` and its checks for one controlled INSERT into `txanchor.capture_receipts` per armed transaction.
- Application DML is outside this proof. `txanchor.arm` refuses a transaction with prior effects. After arming, the probe accepts its API calls, transaction and savepoint commands, `synchronous_commit` settings, and the XID read documented in the lab guide. Other statements invalidate capture with `UNSUPPORTED_EFFECT`. [Exact capture protocol](../../lab/README.md#exact-capture-protocol)
- The v1 scope of supported WAL-logged DML requires a proven application DML allowlist and recognition of the operation boundary.
- The receipt-only cohort is the smallest proved scope. Its receipt INSERT generates additional WAL, leaving the "no extra WAL in core mode" target unproved.
- Owner decision D5 pending.

The supported write is one controlled INSERT into the protected, permanent heap receipt table. The client explicitly arms the top-level transaction on a direct connection and consumes the matching result once in the first standalone statement after COMMIT. Savepoints may be created and released. A rollback to a savepoint disqualifies the request even when the controlled row survives. The active PostgreSQL configuration requires `fsync=on`, `wal_level` at least `replica`, and synchronous local commit. The operator owns the extension objects and keeps their definitions and durability settings stable while clients use capture. [Protocol](../../lab/README.md)

## Acceptance results

| Requirement | Expected and observed result |
|---|---|
| T01 and T02 | The ordinary INSERT returned an exact token. A second backend committed before the first retrieval. The first token ended at `0/033F7E60` while the independent flush sample included the later COMMIT at `0/033F7FA0`. The two top-level COMMITs and their tokens were distinct. |
| T03 and T03c | Read-only, empty, rolled-back and no-WAL requests yielded no exact token. The insert pointer stayed at `0/033F7FA0` across the no-WAL control and the no-XID interval had zero COMMITs. |
| T03b | Forced a 0-row UPDATE. The top-level XID was unassigned before and after the statement. The independent WAL scan found 69 `Heap2/PRUNE_ON_ACCESS` records for the fixture relation and zero COMMITs in the interval. Capture returned `UNAVAILABLE:UNSUPPORTED_EFFECT`. |
| T04 | The nested released-savepoint transaction matched the decoded top-level COMMIT with child XIDs. Both rollback-to-savepoint controls refused capture, including the case where the first INSERT survived. |
| T05, T05b and T05c | Implicit DML, prepared transactions, `ON COMMIT DROP`, temp-only, unlogged-only, mixed temp/unlogged/foreign writes, a changed receipt table, extra SQL effects, and COMMIT AND CHAIN all yielded zero exact tokens in 12 probes. The pure and mixed effects had separately decoded WAL where their top-level XIDs existed. Mixed cases were flushed before retrieval. The prepared XID was verified from the COMMIT PREPARED payload. |
| T06 and T29 | A session-level or transaction-local `synchronous_commit=off` was refused. Transaction-local `on` over a session-level `off` returned a matching exact token. An independently verified synchronous receipt survived immediate shutdown and restart. The refused asynchronous receipt was visible before shutdown and absent afterward. |
| T06b | A dedicated `fsync=off` cluster generated the tested COMMIT ending at `0/01BDB9B0`. Capture refused it with `UNAVAILABLE:DURABILITY_UNPROVED`. |
| T12a | COMMIT `0/0301DFD8`–`0/0301E000` ended exactly on an 8 KiB WAL page boundary. The token, decoded WAL and paused inclusive recovery at XID 667 all ended at `0/0301E000`. |
| T12b | COMMIT `0/03FFFFF8`–`0/04000048` crossed a 16 MiB WAL segment boundary. The token, decoded WAL and paused inclusive recovery at XID 669 all ended at `0/04000048`. |
| T28 and T33 | The next consumption, mismatched request, other backend, `DISCARD ALL`, repeated `LOAD`, new transaction, reused ID, and drop/recreate controls yielded no stale exact token. Initial late load was refused. Positive controls succeeded after that transaction ended, after extension reinstall, and with `auto_explain` loaded on either side of TXAnchor. |

The expected full XID comes from a non-assigning PostgreSQL query after the controlled INSERT. The driver joins its low 32 bits to the decoded COMMIT header and checks the full XID and unique operation ID against the receipt. An independent backend samples the writer's flush LSN before every retrieval. System ID, database OID and timeline come from the writer control queries and `IDENTIFY_SYSTEM`. T12a and T12b also have archived `pg_waldump` readings and recovery logs. [Raw attempts](final/capture/attempts.jsonl.gz) · [WAL and identities](final/capture/oracle.jsonl.gz) · [Writer observations](final/capture/writer.jsonl) · [Boundary replay](final/capture/boundary-replay.jsonl)

## Build and reproduction

- PostgreSQL source tag `REL_19_0`, commit `5c839a2a08b9b87a349be97371fac6c5a2873b10`. Azure Linux x86-64, GCC 13.3.0, debug symbols and assertions enabled. [Build identity and binary hashes](final/build-identity.txt) · [Installed extension hashes](final/extension.sha256)
- Source manifest SHA-256 `a9abc5f92ee8905b433924ddba0d6971c34b86ea7b82612a424d664ef68b0c74` covers the tested worktree apart from generated TXA-2 evidence. The checked inputs were identical before and after the run. [Source manifest](source.sha256) · [Archive identity](final/input-archive.sha256)
- Run `./lab/start_lab.sh`, `./lab/verify_exact_capture.sh`, `make installcheck`, `./lab/verify_replay.sh`, then `./lab/stop_lab.sh` with the environment in the lab guide. The Azure run followed that order, collected evidence before shutdown, and exited 0. [Exact runner](final/run-azure.sh.txt) · [Shell trace](final/command.trace.gz) · [Lab guide](../../lab/README.md)
- Both PGXS tests passed after independent WAL validation, including a real extended-protocol Bind, the extension upgrade path, and independent COMMIT checks in the regression. Four repository contract tests, `bash -n`, ShellCheck 0.9.0, physical replay and `git diff --check` passed. [PGXS](final/installcheck.log) · [Contracts](final/contracts.log) · [ShellCheck](final/shellcheck.log) · [Physical replay](final/replay.log)
- The final data directories, WAL archive, earlier failed fixtures and the initial source snapshot are retained outside the repository. [Archived WAL checksums](final/capture/archived-wal.sha256) · [Main lab stop](final/stop.log)

## Retained failures

| Attempt | Finding and resolution |
|---|---|
| Initial partial matrix | 10,016 attempted and 10,015 matched. One request had neither a receipt nor a token. The revised matrix requires `ARMED` and `CAPTURED` on every eligible request and records both calls. [Log](failures/01-initial-bulk.log) |
| First PG19 build | The planned-statement field had changed. The probe now checks the pinned `ModifyTable` target. [Log](failures/02-pg19-plan-compile.log) |
| First prepared transaction oracle | The COMMIT PREPARED header XID was 0. The independent oracle now decodes the originating XID from the record description. [Log](failures/03-prepare-oracle.log) |
| First padding alignment | Logical messages used different main-data headers at the length threshold. The padding calculator now handles both. [Log](failures/04-padding.log) |
| First regression after matrix | The golden file still reflected the previous SQL and output. The checked oracle matches preceded the golden update. [Diff](failures/05-regression-expectations.diff.gz) |
| First frozen start | The development lab still held the primary port. Its data was retained and its servers were stopped before the fresh run. [Log](failures/06-port-in-use.log) |
| Second frozen run | Both PGXS tests passed. Evidence collection then tried to copy a failure-only `regression.out` file from a passing run. The final runner retains the successful PGXS transcript and per-test outputs. [Log](failures/07-collect-success-regression.log) |
| Provisional evidence staging | Two raw logs contained original output whitespace. Compressed them and checked their decompressed bytes against the originals. [Finding](failures/08-provisional-evidence-whitespace.log) |
| First exported commit | Git ignored two raw PGXS results by directory name. Staged both files explicitly and verified the evidence checksums from the exported tree. [Finding](failures/09-commit-archive-inventory.log) |

**Amendments (2026-12-04).** Clarified the receipt-only scope and consolidated the evidence retention statement.

[Review record](reviews.md) · [Evidence checksums](SHA256SUMS)
