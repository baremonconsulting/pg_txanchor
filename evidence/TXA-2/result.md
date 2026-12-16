# TXA-2 exact commit capture · maintainer review

## B5 token v2 candidate

**The laboratory matrix verified 20,102 v2 tokens against PostgreSQL 19.0 WAL
and writer history.** This includes 10,016 application commits and 10,016
receipt commits across 32 concurrent direct sessions in each cohort. Every
exact anchor matched the independently decoded COMMIT start and end, the
microsecond commit time and the writer ancestry digest. The bulk application
test matched the same 30,048 DML operations to heap WAL and verified all
20,032 surviving rows on the streaming standby. [Verification summary](b5/verification.json) · [Capture attempts](b5/attempts.jsonl.gz) · [Independent WAL and history records](b5/oracle.jsonl.gz)

The 0.4.0 upgrade enables `TXA1:v2:exact` with a 232-byte limit. The
model rejects v1 inputs with `INVALID_TOKEN`. At arm, the probe prepares
the digest from at most 64 KiB of timeline history. PostgreSQL records
`ProcLastRecPtr`, `XactLastCommitEnd` and the commit timestamp before the
commit callback reads them. The callback copies these values and the saved
digest. [Wire format](../../lab/README.md#exact-token-v2) · [Pinned WAL insertion source](https://github.com/postgres/postgres/blob/5c839a2a08b9b87a349be97371fac6c5a2873b10/src/backend/access/transam/xlog.c#L1115-L1117) · [Pinned commit ordering](https://github.com/postgres/postgres/blob/5c839a2a08b9b87a349be97371fac6c5a2873b10/src/backend/access/transam/xact.c#L2420-L2464)

The focused Laboratory promotion proof matched 113 anchors on timeline 1,
three on timeline 2 and three on timeline 3. T17b-anchor presented a v2
token from a different branch with the same timeline number to a caught-up,
eligible standby. The token digest produced `HISTORY_UNKNOWN` and the
protected snapshot contained no matching receipt. Nine invalid writer
history inputs returned `UNSUPPORTED:HISTORY_UNKNOWN` at arm and
`UNAVAILABLE:NO_TOKEN` at take. A positive with the restored history
matched the independent WAL and digest again. [Promotion oracle](b5/promotion-oracle.jsonl.gz) · [T17b-anchor observation](b5/t17b-anchor.jsonl) · [Conflicting digest](b5/history-conflict.jsonl) · [History controls](b5/history-preflight.log)

All three PGXS regressions, 13 repository tests, ShellCheck, physical replay,
the paused boundary cases and the durability controls passed. The paired
armed and unarmed trials each produced five WAL records and 539 bytes.
The full TXA-3 debugger matrix runs in GitHub Actions for the PR.
[Case results](b5/cases.jsonl) · [Tested source manifest](b5/source.sha256)

To reproduce the focused promotion and malformed writer history controls,
install the extension against the pinned build from the lab guide. Set
`PG_CONFIG` to that installation and choose an unused block of 24 loopback
ports outside the ephemeral range.

```bash
proof=$(mktemp -d /var/tmp/pg_txanchor/txa-2-v2-promotion.XXXXXX)
PYTHONPATH="$PWD/lab" python3 -B evidence/TXA-2/b5/history-preflight.py "$proof" 21420
```

**Amendments (2026-12-05).** Added the v2 matrix and the focused promotion
and history results. The lab retains the raw WAL, logs and earlier
failed attempts under the recorded run directories.

## B4 application DML result

**G1-C1 passed for the D5 application DML cohort on PostgreSQL 19.0 with
pg_txanchor 0.3.0.** The laboratory run matched all 10,016 armed application
commits from 32 concurrent direct sessions to independent WAL records.
Each transaction ran INSERT, UPDATE and DELETE and released two savepoints.
The run also matched all 10,016 commits in the receipt-only workload.
[Verification summary](b4/verification.json) · [Case results](b4/cases.jsonl)

| Case | Observed result |
| --- | --- |
| Application writes | The independent oracle matched 30,048 heap changes to operation IDs and tuple positions. It checked the writer identity, timeline, top-level XID and COMMIT end for every anchor and verified one-shot retrieval. The streaming standby held all 20,032 expected surviving rows. |
| TOAST and foreign keys | Out-of-line INSERT, UPDATE and DELETE matched WAL for the target heap's own TOAST relation. Eight independent controls matched exact anchors for immediate, nondeferrable `NO ACTION` and `RESTRICT`. Deferred checks and `CASCADE`, `SET NULL` and `SET DEFAULT` returned zero exact anchors. |
| Excluded effects | The 35 scope refusals and four transaction controls returned zero exact anchors. Each had an adjacent supported positive. PostgreSQL rejected direct TOAST DML with SQLSTATE `42809` and the independent oracle observed the ABORT. |
| Paired WAL | The armed and unarmed runs of the same INSERT, UPDATE and DELETE produced five records and 539 bytes each. The independent decoder matched record types, record lengths, full-page images and relation roles. Capture added zero records and zero bytes in the pair. |
| T12a and T12b | The application COMMITs ended at `0/03004000` and `0/05000048`. The first ended on an 8 KiB page boundary and the second started at `0/04FFFFF8` and crossed a 16 MiB segment boundary. The anchor, WAL decoder and paused inclusive recovery agreed in each case. |
| Durability | With `fsync=off` the application COMMIT was present in WAL and capture refused it. After immediate shutdown and restart, the synchronous application row was present and the asynchronous row was absent. The asynchronous transaction had returned zero exact anchors. |
| Regression and upgrade | All three PGXS regressions and 11 repository tests passed. ShellCheck and the physical replay test passed. The regression verified the 0.2.0 to 0.3.0 upgrade, bound inputs, cached execution and refusal after a cached target acquired a rewrite rule. |

The supported route uses a simple-query `BEGIN`, an explicitly armed
direct writer connection and provable statements on ordinary permanent
heaps. Parameter declarations, including unused declared parameters, and
the named target must remain eligible through execution. Capture refuses
an arm when it observes prior or unproved WAL. The receipt API remains
available as a separate test operation. [Protocol](../../lab/README.md#exact-capture-protocol)

The application oracle independently binds each logged operation ID and
new or old tuple position to its relation and heap WAL. For DELETE, the
pre-existing logged row supplies the operation ID and the committed replay
proves its absence. The oracle compares the WAL COMMIT end to the captured
anchor and the flush sampled by another backend before token retrieval.
[Application effect records](b4/application-oracle.jsonl.gz) · [Attempts](b4/attempts.jsonl.gz) · [Independent WAL and identities](b4/oracle.jsonl.gz) · [Paired records](b4/paired-wal.jsonl) · [Boundary replay](b4/boundary-replay.jsonl) · [Restart data](b4/restart.jsonl)

The run used the pinned `REL_19_0` source revision
`5c839a2a08b9b87a349be97371fac6c5a2873b10` with assertions and debug
symbols. The source manifest and installed extension hashes matched after
the run. Reproduce with the commands in the lab guide. The raw WAL, run
logs and earlier failed fixtures remain in the lab directories.
[Build identity](b4/build-identity.txt) · [Source manifest](b4/source.sha256) · [Installed extension](b4/extension.sha256) · [Lab guide](../../lab/README.md) · [Retained failures](b4/retained-failures.json)

**Amendments (2026-12-04).** Added the B4 application scope, paired WAL
measurement and complete candidate evidence. The original receipt-only
verification follows.

### CI catalogue preparation follow-up

GitHub Actions passed the TXA-2 exact capture matrix and PGXS regressions
on `dfaaf44`. The TXA-3 step stopped at the first common write of seed
41031 with `UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS` after fixture setup.
Both lineage database setup paths now settle their catalogues after
extension installation and before measuring capture. [GitHub Actions run](https://github.com/baremonconsulting/pg_txanchor/actions/runs/47382723434)

The focused Laboratory run matched all 101 common and 12 lost anchors and
passed the independent system and database incarnation controls. The
complete G1-C1 rerun matched 10,016 application and 10,016 receipt
commits. All three PGXS regressions and physical replay passed.
[Verification summary](b4/ci-fixture/verification.json) · [Lineage fixture preflight](b4/ci-fixture/lineage-preflight.log) · [G1-C1 cases](b4/ci-fixture/cases.jsonl) · [Source manifest](b4/ci-fixture/source.sha256)

**Amendments (2026-12-04).** Recorded the lineage fixture correction and
the repeat verification.

### CI startup process selection follow-up

GitHub Actions passed the TXA-2 matrix and the PGXS and physical replay
checks on `ac7f74c`. The TXA-3 matrix passed 19 of 20 seeds, including
41031. Seed 41041 stopped in T35 when a child exited after enumeration and
reading its `/proc` status raised `ProcessLookupError` (`ESRCH`). The
fixture now skips that stale entry and requires exactly one child with the
expected parent, startup process title and PostgreSQL executable before
launching the debugger. [GitHub Actions run](https://github.com/baremonconsulting/pg_txanchor/actions/runs/47385428138)

A focused Laboratory test reproduced `ESRCH` on the prior source, then passed
all five controls with the fix. The complete G1-C1 rerun matched 10,016
application and 10,016 receipt commits. All three PGXS regressions and
physical replay passed. The full TXA-3 debugger matrix runs in GitHub
Actions. [Verification summary](b4/ci-proc/verification.json) · [Startup selection test](b4/ci-proc/startup-selection.py) · [Test log](b4/ci-proc/startup-selection.log) · [G1-C1 cases](b4/ci-proc/cases.jsonl) · [Source manifest](b4/ci-proc/source.sha256)

**Amendments (2026-12-04).** Recorded the startup process selection fix and
the repeat verification.

## Archived receipt-only result on 0.2.0

**G1-C1 passed for the receipt-only cohort on PostgreSQL 19.0.** The laboratory run matched all 10,016 armed transactions to individual decoded COMMIT records across 32 concurrent physical sessions. Every session completed 313 eligible transactions, and 4,992 transactions used a released savepoint. Across the bulk run and focused fixtures, 10,030 exact tokens matched the independent records, including the boundary alignment controls. The 33 excluded attempts returned zero exact tokens. [Machine audit](final/token-audit.json) · [Case results](final/capture/cases.jsonl)

## Scope of the original receipt-only run

- This result proves capture via `XactLastCommitEnd` and its checks for one controlled INSERT into `txanchor.capture_receipts` per armed transaction.
- Application DML is outside this proof. `txanchor.arm` refuses a transaction with prior effects. After arming, the probe accepts its API calls, transaction and savepoint commands, `synchronous_commit` settings, and the XID read documented in the lab guide. Other statements invalidate capture with `UNSUPPORTED_EFFECT`. [Exact capture protocol](../../lab/README.md#exact-capture-protocol)
- The v1 scope of supported WAL-logged DML requires a proven application DML allowlist and recognition of the operation boundary.
- The receipt-only cohort is the smallest proved scope. Its receipt INSERT generates additional WAL, leaving the "no extra WAL in core mode" target unproved.
- D5 was pending when the receipt-only result was recorded.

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

- PostgreSQL source tag `REL_19_0`, commit `5c839a2a08b9b87a349be97371fac6c5a2873b10`. Linux x86-64 in the laboratory, GCC 13.3.0, debug symbols and assertions enabled. [Build identity and binary hashes](final/build-identity.txt) · [Installed extension hashes](final/extension.sha256)
- Source manifest SHA-256 `a9abc5f92ee8905b433924ddba0d6971c34b86ea7b82612a424d664ef68b0c74` covers the tested worktree apart from generated TXA-2 evidence. The checked inputs were identical before and after the run. [Source manifest](source.sha256) · [Archive identity](final/input-archive.sha256)
- Run `./lab/start_lab.sh`, `./lab/verify_exact_capture.sh`, `make installcheck`, `./lab/verify_replay.sh`, then `./lab/stop_lab.sh` with the environment in the lab guide. The laboratory run followed that order, collected evidence before shutdown, and exited 0. [Exact runner](final/run-lab.sh.txt) · [Shell trace](final/command.trace.gz) · [Lab guide](../../lab/README.md)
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

**Amendment (2026-12-16).** The publication copies use neutral lab paths and account labels in traces, logs and command examples. The recorded outcomes and source manifest are preserved. The publication checksums reflect the normalized files.
