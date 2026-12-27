# PostgreSQL 19 validation plan

The plan describes tests to run. Record each as pass, fail or blocked against the actual PostgreSQL build. Start with the decisive positive and negative controls in the feasibility probes, then run the applicable matrix for the candidate. [Scope](scope.md) · [Consistency contract](consistency-contract.md) · [Architecture](architecture.md)

## Lab and independent evidence

Use a disposable Linux primary and two physical standbys, including a cascading topology where needed. Add another node only for unsupported clone or divergent-history negative controls. For positive writes, put a unique operation ID in the tested logged data or in a receipt in the same transaction after the tested write. Leave the receipts in place during correctness tests. Keep the IDs and evidence for no-write, no-XID and excluded-only cases in the test driver. Adding a logged receipt to one of those transactions would change the case. Record the PostgreSQL version and build, configuration, scenario, hardware where relevant and seed. Exercise direct PostgreSQL connections only for the supported v1 path.

Build repeatable barriers around replay, promotion, operator authority observations, snapshot acquisition and result release. Use replay pause and resume and targeted recovery of a base backup. Set `recovery_target_timeline` to the selected writer timeline and supply WAL from that branch. Keep unsupported clone or rollback controls isolated from supported positives. Use `recovery.signal`, `recovery_target_xid` and `recovery_target_inclusive=off` or `on` to stop just before or after a known COMMIT. Use `recovery_target_action='promote'` to create a supported promotion history. For exact completed replay samples, use `on`, `recovery_target_action='pause'` and `hot_standby=on`. Read `pg_stat_recovery.last_replayed_end_lsn` and `last_replayed_tli` from a privileged lab session after the target has paused and before any resume or promotion. Exercise paused receipt, archive-only replay and changed operator authority independently. Record the barriers, timeouts and actual results. [PostgreSQL targeted recovery](https://www.postgresql.org/docs/19/runtime-config-wal.html#GUC-RECOVERY-TARGET-ACTION) · [Recovery statistics](https://www.postgresql.org/docs/19/monitoring-stats.html#MONITORING-PG-STAT-RECOVERY-VIEW)

The expected result comes from the application receipt read in the same snapshot as the test query, independent WAL inspection, recorded fork boundaries and actual topology authority. For an eligible write, read `pg_current_xact_id_if_assigned()` after the tested DML and before any separate receipt write. Record its full `xid8` with the operation ID. Match its low 32 bits to the top-level XID of the exact COMMIT found by `pg_walinspect.pg_get_wal_records_info()` and keep the record's start and end LSN. For a no-XID case, use the non-assigning function where the test permits an observation. In an empty transaction, leave the statement sequence intact and check WAL and the capture result afterwards. [PostgreSQL transaction ID functions](https://www.postgresql.org/docs/19/functions-info.html#FUNCTIONS-PG-SNAPSHOT) · [PostgreSQL 19 pg_walinspect](https://www.postgresql.org/docs/19/pgwalinspect.html)

Record the original writer and timeline while it generates the COMMIT. Preserve its WAL evidence across promotion. Use the whole record interval and the recorded fork boundary to check the origin of inherited bytes. PostgreSQL can copy a parent's prefix into a segment named for the child timeline. The file name alone is therefore insufficient. Use `pg_waldump` on a retained copy to cross-check the record. Take the expected transaction and lineage from these lab observations and the operator's declared authoritative writer. For sampled commits, compare the capture end, independent WAL end and the completed replay end at the paused inclusive target. Record token, target, backend, role, replay pair, boundaries, wait status, snapshot timing and receipt. [PostgreSQL 19 timeline switch source](https://github.com/postgres/postgres/blob/REL_19_0/src/backend/access/transam/xlog.c#L5348-L5365)

A false SATISFIED result is a successful dependency read with a missing receipt or an ineligible target, including a stale target that has gone beyond the authoritative fork. A false rejection is refusal of a proved eligible positive. Report false DIVERGED separately, including a genuine exact anchor whose record is present in authoritative history. Set up each supported mode with proved positive controls and each excluded or uncertain case separately. An absent or UNKNOWN observation fails a proved positive. Missing oracle evidence leaves the case blocked. Match observations to the case IDs and retain failed runs.

## Feasibility criteria

| ID | Capability | Required evidence |
|---|---|---|
| G1-C1 | Exact commit capture | At least 10,000 proved eligible armed commits from at least 32 concurrent sessions with supported DML and savepoints. Each returns exactly one exact anchor matching the branch, timeline, top-level FullTransactionId and COMMIT end. Every excluded class returns zero exact anchors. Include T01–T06, T12a, T12b, T28, T29 and T33 and the relevant capture subcases below. |
| G1-C2 | Surviving and lost writes | At least 20 seeded runs per scenario and at least 100 tracked tokens per run. Each lossy run demonstrates a false acceptance by the numeric-only baseline. The candidate produces zero false SATISFIED and false DIVERGED outcomes. Each proved surviving anchor succeeds after replay on an eligible target. Include T10–T15, T27 and T35. |
| G1-C3 | Branch identity | Prove same-lineage and inherited positives across supported promotions. Refuse incomplete history, clones, rollback and rejoined divergent targets as unsupported or unknown. Include T16–T17 and their subcases, T23, T34 and T34b. |
| G1-C4 | Read protocol | Exercise races before and during WAIT, before snapshot acquisition, during the read and before release, including promotion, replay crossing the authoritative fork and replacement of the physical session. Obtain a positive receipt under each supported read configuration and zero false SATISFIED outcomes. Include T18–T22 and their subcases, T30–T32, T35 and T36. |
| G1-C5 | Transport | Use client-owned connections to operator-provisioned direct node endpoints. Return exactly one matching anchor for each eligible request in at least 1,000 proved eligible cycles. Interleave requests and verify that the client refuses known pool routes and undeclared endpoints before arming or validating. Require zero cross-request disclosures. Include T21, T21a and T28. |
| G1-C6 | Reproducible evidence | Record exact expected and actual outcomes and case counts. Rerun the decisive positive and negative cases of G1-C1 through G1-C4 from documented commands. Review with Jan before deciding the supported scope. |

Jan uses these results to proceed, narrow the proposed scope and retest it, or stop. Any false SATISFIED or false DIVERGED result blocks claiming the affected mode until the cause is addressed and the affected cases are rerun. If the numeric baseline cannot demonstrate the problem, revisit the premise with the observed evidence. Sample sizes are initial targets. A change requires a recorded technical rationale and keeps positive controls and safety outcomes.

## Technical test matrix

| ID | Scenario | Expected evidence |
|---|---|---|
| T01 | Single committed DML | Exact anchor matches the original writer's branch and timeline, the top-level `xid8` observed in that transaction, and the independently identified COMMIT record's end LSN. |
| T02 | Concurrent commits before retrieval | Own anchor unaffected by later global WAL |
| T03 | Read-only, no-WAL, empty, rollback | Keep these transactions free of receipt writes. No new anchor or previous token leakage. |
| T03b | Armed 0-row UPDATE with forced HOT prune (no XID, WAL written) | Show an unassigned top-level XID and prune WAL without a COMMIT for the tested transaction. Require no exact anchor. |
| T03c | Armed no-WAL transaction after an earlier armed commit | No new anchor; previous anchor not re-issued |
| T04 | Savepoint rollback, nested transactions | Only supported top-level committed effect; correct invalidation |
| T05 | Implicit transaction, unsupported 2PC/temp/unlogged | Document unsupported; never false success |
| T05b | ON COMMIT DROP temp table in an armed transaction | UNSUPPORTED; no exact anchor |
| T05c | Temp-only, unlogged-only and mixed logged/unlogged or otherwise unsupported writes with a valid top-level XID | Keep pure cases free of logged receipts. Verify each COMMIT and the writer's flush independently. Use a mixed case with the COMMIT already flushed at capture. Require no exact anchor for every excluded or mixed request. Compare with a supported logged-only positive. |
| T06 | synchronous_commit off, crash/restart | Unsupported or explicit durable flush proof; no false exact token |
| T06b | fsync=off | Durability precondition unmet; no exact anchor |
| T07 | Ordinary physical replay | Successful read after replay with receipt |
| T08 | Replay paused, receiver flushed | BEHIND; native flush success not visible |
| T09 | Timeout/cancel/disconnect | No guaranteed read, bounded cleanup |
| T10 | Lossless promotion | Exact ancestor token retained |
| T11 | Lossy promotion without the nominated COMMIT in the promotion candidate's recovery sources | Preserve the original writer record for comparison outside the candidate's recovery sources. The numeric-only baseline can reach the same LSN, while the exact validator rejects the divergent commit. |
| T12 | Commit ending at a fork within a WAL segment | Verify the whole record in the inherited prefix. The oracle identifies the original writer timeline even when reading the record from the child segment. |
| T12a | Commit record ending exactly at a WAL page boundary | Anchor, independent WAL end and `last_replayed_end_lsn` at the paused inclusive recovery target agree. |
| T12b | Commit record crossing a WAL segment boundary | The same three end pointers agree at the paused inclusive recovery target. |
| T13 | Multi-hop promotion | Correct ancestor interval across two forks |
| T14 | Cascading standby follows new history | Use completed replay for coverage and latest started replay for release eligibility. The receiver timeline can differ from both. |
| T15 | Archive-only replay/no receiver | Valid state without active streaming receiver |
| T16 | Missing/malformed history | HISTORY_UNKNOWN; no crash or arbitrary file read |
| T16a | Multi-hop target lacks a separate ancestor history file. Test both a complete descendant history with verified branch identity and a case with a required interval unproved. | Require SATISFIED for the proved inherited anchor after replay on an eligible target. The unproved interval yields HISTORY_UNKNOWN. |
| T16b | Malformed history line | HISTORY_UNKNOWN; the session survives (no FATAL) |
| T16c | Non-monotonic TLI sequence in history | HISTORY_UNKNOWN |
| T16d | Conflicting interval evidence for the operator-designated lineage, or an unresolved conflict between branches with the same TLI | HISTORY_UNKNOWN or AUTHORITY_UNKNOWN; never infer eligibility from matching numbers. |
| T17 | Independent clone or reused timeline ID | UNSUPPORTED, CLUSTER_MISMATCH, HISTORY_UNKNOWN or AUTHORITY_UNKNOWN; never SATISFIED |
| T17a | Independent cluster (different system_identifier) | CLUSTER_MISMATCH |
| T17b | Clone of the same cluster promoted in isolation (TLI reused, different switchpoint) | Never SATISFIED; numeric and strict-TLI baselines accept (sensitivity) |
| T17c | Independently promoted branches have identical timeline history bytes. Compare an exact anchor unique to one branch and a genuine shared ancestor. | The clone path is unsupported. Matching numbers alone never yield SATISFIED; complete retained evidence may identify a lost commit only as a negative control. |
| T18 | Operator changes the authoritative primary | Reject the old target after rechecking the operator declaration and timeline history |
| T19 | Reconnect between validation and read | Revalidate, no inherited success |
| T19b | Transparent reconnect or pooled backend replacement | Unsupported in v1; require a new direct connection and fresh validation. Diagnostics cannot replace connection affinity. |
| T20 | Stale repeatable-read snapshot | Reject unsupported protocol or prove new snapshot |
| T20b | REPEATABLE READ transaction whose first statement is validate() while replay crosses the anchor | Never a SATISFIED read missing the receipt |
| T21 | Present session and transaction pool endpoints and an undeclared endpoint to the reference client | Refuse before arming or validating. Require no token leakage or false success. |
| T21a | An undeclared session pool route preserves the same backend throughout a control probe | The reference client refuses the route before arming or validating. The control demonstrates why backend continuity alone cannot qualify an endpoint. |
| T22 | Concurrent promotion during WAIT/validation/read | No false success; recheck operator authority and target eligibility before result release |
| T22a | Promotion after the target LSN is reached during WAIT | WAIT success is not treated as "still a standby". The promoted target is rejected as `TOPOLOGY_CHANGED`, because writer fallback is outside v1. |
| T23 | PITR, rewind, snapshot restore or rejoin of a divergent node | UNSUPPORTED in v1; rebuild from the authoritative source |
| T24 | Malformed/oversize/foreign token | Typed rejection and bounded memory |
| T25 | Permissions/installation/uninstall | Non-superuser API limited; build/installcheck; safe removal |
| T25a | Application role without pg_read_all_stats | Validation works through the extension's C path; no pg_read_all_stats grant needed |
| T25b | Application role tries to change the operator authority input | Rejected; configuration is restricted to the operator |
| T25c | search_path hijack attempt against extension functions | No effect (schema-qualified references, pinned search_path) |
| T26 | Version mismatch / upgrade | Unknown token version rejected; compatibility matrix |
| T27 | Conservative watermark beyond fork but commit survives | NOT_COVERED, not DIVERGED |
| T28 | Request ID mismatch, consume twice, backend reuse | Reject; no cross-request disclosure |
| T29 | Transaction-local synchronous_commit change before commit; post-commit flush observations | Exact anchor durability correctly classified; no token on unproven durability |
| T30 | Standby is behind after a preliminary check whose transaction holds a relation lock or snapshot. Also exercise tiny and zero timeouts and NO_THROW. | Test that waiting in the held transaction is refused. Finish the client-owned transaction and issue a bounded standalone WAIT on the same verified backend. Resume replay from another session and recheck before the fresh read. Require the expected receipt, with no indefinite wait or unsafe read. |
| T31 | Recovery conflict/cancellation after WAIT or before read snapshot | Failure/retry; backend state reset; no false SATISFIED result |
| T32 | Candidate advances while ancestry is checked or operator authority changes | Fail closed and reobserve according to the contract; oracle tied to the read point |
| T33 | Capture extension late load/reload, backend reset and reused request ID | No stale/unbound token; explicitly supported lifecycle only |
| T34 | Token for wrong database incarnation after restore/clone or database replacement | UNSUPPORTED, INVALID_TOKEN, CLUSTER_MISMATCH or UNKNOWN; never SATISFIED |
| T34b | Primary restored from a storage or VM snapshot on the same TLI; new commits pass the LSN of a lost commit | Documented unsupported negative control; the lost commit's token is never SATISFIED |
| T35 | After lossy promotion of B, stale standby A can replay old WAL beyond B's switchpoint. Test completed replay beyond the fork and the interval in which the first out-of-prefix COMMIT is visible but replay completion is unpublished. | Reject A if it has already passed the fork. In the second run a completed-only release check accepts the read and the candidate discards it with TOPOLOGY_CHANGED. Compare the numeric, strict-timeline and local-ancestry-only baselines. Require SATISFIED for the same surviving anchor while A stays inside the prefix and on an eligible replica following B. |
| T36 | Pause replay across acquisition of the protected statement snapshot. Also replace the direct session at each barrier, including a lookalike PID/start tuple, and change the operator-declared authority before result release. | A single-statement numeric assertion is the negative baseline. No protected result is released on lost session, stale snapshot or changed authority. Positive control keeps the same direct session, fresh snapshot and authority through result release. |

**Known shortfall of the bounded application profile.** T17, T17c and T34b require that such a read is never `SATISFIED`. The bounded application profile meets this only when the operator's authority file gives every writer branch, including a restored writer, its own lineage incarnation; a read whose dependency carries another incarnation returns `AUTHORITY_UNKNOWN`. It can still release a read without its commit when two branches carry one incarnation, when a restore is not declared as a new branch, or when a designated reader replays the branch that is not designated. See [Scope and limitations](../README.md#scope-and-limitations) and the [lab guide](../lab/README.md#validate-txa-59).

### T35 replay race

Retain the old writer's WAL on A. Put a marker's DML in the inherited prefix and its COMMIT in the first record past the switchpoint. Stop the old writer before promoting B. Keep B authoritative throughout the read and validate a surviving anchor on A before replay passes the fork.

Pause A's startup process after that COMMIT's redo and before it acquires the lock to publish the completed position. Use a debugger on the disposable lab build or an equivalent lab barrier. While paused, read the marker and the anchor receipt in the protected snapshot. From a separate privileged connection record both pairs in `pg_stat_recovery`. Confirm that the completed position is at or before the switchpoint while the started record ends past it on the old timeline. Hold the result until the eligibility recheck. If the fixture misses this interval, record the race case as blocked. [Replay publication](https://github.com/postgres/postgres/blob/REL_19_0/src/backend/access/transam/xlogrecovery.c#L1951-L1996) · [Commit redo](https://github.com/postgres/postgres/blob/REL_19_0/src/backend/access/transam/xact.c#L6282-L6296)

## Token report checks

The experimental token report of version 0.6.0 has its own checks. Comments in the test files number them T2 to T38; these numbers are separate from T01–T36 above. The rules that the checks enforce are in the [lab guide](../lab/README.md#token-report-experimental).

| Area | Where it runs | Expected result |
| --- | --- | --- |
| Value and pairing | PGXS suite `pg_txanchor_report` | The value pairs the sequence number and request ID of the `arm` reply with the outcome that `take_commit_token` would have returned. Commits, rollbacks, savepoints and failed commits publish their outcome; a later `take_commit_token` finds nothing; a refused `arm` takes no sequence number. |
| Message boundaries | libpq cases of `pg_txanchor_report` and `pg_txanchor_pipeline` | Simple, extended and pipelined messages publish at the end of the message that ends the transaction. Two transactions before one Sync leave the client of the first without a token, never with the token of the second. An `arm` through the fastpath interface is refused, and a fastpath call in the armed transaction makes its outcome `UNAVAILABLE:UNSUPPORTED_EFFECT`. A fastpath call before `arm` in the same transaction is refused. At the implicit block boundary, the client checks `ReadyForQuery` and the backend's virtual-XID lock and verifies the corresponding rollback outcome and a fresh exact commit. |
| Parameter protection | same suite | No statement, including `ALTER SYSTEM` and `ALTER ROLE`, and no connection option sets the parameter. It has no row in `SHOW ALL` or `pg_settings`, and a backend that loads the library on demand does not report it before its first value. |
| Clearing and visibility | same suite | `DISCARD ALL`, `RESET ALL`, changes of role and session user, also inside functions and with quoted names, clear the value. Other roles see an empty string, also through a SECURITY DEFINER function. |
| Logical replication connection | same suite | `arm(text, text)` returns `UNSUPPORTED:TOKEN_DELIVERY`, never `ARMED:`. |
| Commit path | `test/test_txa44_commit_path.py` and every suite on a build with assertions | The commit, abort and prepare branch of the transaction callback and its callees call only listed functions. A critical section makes an allocation or an error there fail. |
| Client rules | `test/test_txa44_report_contract.py` | Only `ARMED:<seq>` arms. Values pair only with an exact string match, including two sequence numbers above 2^53 that the same floating-point number represents. |
| Bulk sample | `lab/verify_report_capture.sh` in CI | 32 sessions with 313 transactions each, every second with a savepoint. Every token matches independently decoded WAL and the observed transaction ID, a later `take_commit_token` finds nothing, and each backend counts its sequence numbers up from its own start. |
| Reference client | `lab/verify_report_client.py` in CI | 400 captures over four sessions return exact tokens that match decoded WAL. A role without EXECUTE on `arm(text, text)` or on `capabilities()` negotiates no token report and captures with `take_commit_token`. |
| Another minor release | `lab/verify_unqualified_server.sh` in CI | `arm(text, text)` returns `UNSUPPORTED:SERVER_VERSION_UNQUALIFIED` and the parameter does not exist. |
| Preloaded library and upgrade | one laboratory run, not automated | With 0.5.0 preloaded and the new library installed, `ALTER EXTENSION pg_txanchor UPDATE` and a new `CREATE EXTENSION` fail and change nothing; after a restart both succeed. Every connection starts with an empty value, a `-c` value under the prefix fails the connection, and three backends draw different sequence starts. The PGXS suite under preload differs where it tests loading on demand, and because every connection, including a logical replication connection, receives the empty value at startup. |

The effect of the token report alone on capture overhead has not been measured; the overhead of version 0.6.0 as a whole is described under [Benchmark and candidate acceptance](#benchmark-and-candidate-acceptance).

## Benchmark and candidate acceptance

Compare primary-only, numeric PostgreSQL WAIT, strict timeline equality, local ancestry, and exact anchoring with authoritative ancestry. For the numeric baseline, read `pg_current_wal_insert_lsn()` after COMMIT on the writer, then use `WAIT FOR LSN` on the standby. Measure `synchronous_commit = remote_apply` with the chosen quorum separately and label its guarantee. If tested, report watermark mode separately. Include an ordinary no-extension baseline, capture-only and validation-only. Keep workloads, topology schedules, hardware and data comparable. Record the tested configuration and how the guarantees differ.

Use paired, interleaved ABBA runs on the same host and data. Start with a 60-second warm-up, ten pairs of 180-second runs per concurrency level and levels 1, 8, 32 and 64. Keep autovacuum settings and hardware conditions comparable. Report per-pair differences, dispersion, 95% confidence intervals, TPS, p50/p95/p99 latency, CPU/memory, WAL bytes per transaction and recovery time on direct connections. Include false acceptances, false rejections, false DIVERGED and surviving anchors. Report capture overhead split into a fixed part per transaction, a variable part per write and an unpredictable part, in µs of client and server CPU per transaction with 95% confidence intervals; no percentage target is set for the TPS loss. Report whether capture generated extra WAL. Jan decides what performance can be claimed.

Capture overhead, December 2026: the laboratory measurements compared a minimal transaction with one single-row INSERT, with and without capture, in pairs on one host. Exact capture needs one additional statement in each armed transaction, `txanchor.arm()`; without the token report of version 0.6.0, `txanchor.take_commit_token()` is a second one. Most of the overhead is fixed per transaction, including this statement, and a smaller part grows with each write, so the relative overhead is highest for micro-transactions with a single SQL statement. The client part of the overhead depends on the client library. The earlier target of less than 10% TPS loss for such a micro-transaction was not met. There is no current percentage target. Further optimisation of capture is deferred to later stages.

The release candidate needs repeatable build and install tests, the applicable technical matrix, the bounded model and positive controls for every advertised mode. Require zero false SATISFIED and zero false DIVERGED in the executed evidence. Record any remaining limitations, unsupported cases and performance uncertainty before Jan decides release. [Decisions](decisions.md)
