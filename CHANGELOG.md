# Changelog

All notable changes to `pg_txanchor` are documented in this file.

The SQL version numbers below record development steps on `main`. The first experimental preview uses GitHub tag `v0.6.0-preview.1` and SQL extension version `0.6.0`. Published tags and release notes are listed on [GitHub Releases](https://github.com/baremonconsulting/pg_txanchor/releases).

## Unreleased — laboratory qualification (SQL version 0.6.0)

- Added the bounded TXA-23 application-table proof with genuine D5 writes, a fixed protected SELECT, an independent WAL and snapshot audit, and a separate finite TLA+ model. The laboratory receipt client retains its existing receipt/XID check.
- The direct-profile qualification now runs the application stock and replay-barrier suites, their audit and the application model. [Evidence](evidence/TXA-23/result.md)
- Added final-tree repository verification, scope-based direct-profile CI decisions and checked runtime failure diagnostics.
- The application DML laboratory uses a bounded primary WAL flush wait and retains decoded WAL evidence on capture-verification failures.
- The application DML laboratory uses record-end WAL bounds at page and segment boundaries and retains the original insert positions for the independent audit.
- The pipeline regression verifies the transaction boundary at a fastpath call using the server's `ReadyForQuery` status and an independent virtual-XID lock observation. It covers the implicit-block behavior of the pinned PostgreSQL release and the maintenance branch, same-transaction refusals, and capture of a fresh committed write.
- Added laboratory scenario O2: open-loop protected reads while replay is paused or slowed, behind a laboratory admission gate with a bounded number of waits and a bounded queue, compared with the same arrivals and budget without these limits, with two failing controls and an independent audit. [Lab guide](lab/README.md#waiting-protected-reads-under-overload-o2)
- Added laboratory scenario O3: an optional record of the cause of a protected-read timeout, sampled after the outcome on separate connections and classified by the first replication hop the target had not passed. Cases induce each class with and without `pg_monitor`, and an independent audit checks the records against its own observer and the server logs. [Lab guide](lab/README.md#timeout-cause-record-o3)
- Promotion fixtures request promotion without a long-lived SQL snapshot, then independently verify recovery completion. Waiting cases establish completed replay before disconnecting the standby and retain evidence of the promotion and native WAIT timing.
- `take_commit_token` returns the outcome after transactions that the server runs on its own between messages of the client, to read the notification queue for a listening session or to accept invalidation messages when the queue asks the backend to catch up. Before, such a transaction discarded the outcome, and `take_commit_token` returned `UNAVAILABLE:NO_TOKEN` after a correct capture. A transaction that a message of the client starts and that ends before `take_commit_token` still discards it, even an empty query or an Execute of a held cursor. Section 27 of `pg_txanchor_pipeline` covers both. A `BEGIN` that discards an outcome makes `arm` in its block return `UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS` as before, now also when such a transaction of the server ran first. The SQL interface does not change.
- The lab guide describes an Execute of a cursor held from an earlier transaction, before `BEGIN` or in the armed transaction, as allowed: it returns rows stored when that transaction committed and takes no transaction snapshot or transaction ID. [Lab guide](lab/README.md#exact-capture-protocol)
- The bounded application profile binds a dependency to its issuing lineage. The operator's authority file can supply a lineage incarnation for each timeline of the writer's history. The application capture returns the incarnation of the writer's timeline with the dependency and does not start a write without one. A read compares that value with the declared one before it uses a position of the token and returns `AUTHORITY_UNKNOWN` when they differ; a dependency without the value is `INVALID_TOKEN`. The extension, the token format and the statements sent to the server do not change, and the receipt client does not use the value. A seeded laboratory suite with an independent audit covers two promotions from one base at the same record, a planned switchover and a restore on the same timeline, and the application model gains a token of each promotion and a comparison mode without the binding. The direct-profile qualification runs the suite and its audit. A designated reader that replays the excluded branch, a restore that is not declared as a new branch and an incarnation shared by two branches remain limitations. [Lab guide](lab/README.md#validate-txa-59)
- The reference client accepts an experimental deadline per request that covers its queue, `COMMIT`, `take_commit_token()` and the protected read, and optional limits on waiting reads and their queue with an immediate `REJECTED`. Laboratory cases cover a stopped synchronous standby, a blocked write, a lost or held connection, `WAIT` timeouts and a blocked read, and scenario O2 repeats its overload with the limits in the client. Independent audits check every `SATISFIED` read against the receipt in its snapshot and the writer's `COMMIT` record, and in the deadline cases every capture outcome against the state of its write. [Lab guide](lab/README.md#end-to-end-deadline-and-bounded-reads)

## v0.6.0-preview.1 — experimental preview

The preview includes both the library changes and the 0.6.0 SQL interface recorded below. The historical headings use “unreleased” to describe the status of each development step at the time it was recorded. The preview is limited to the tested direct physical PostgreSQL 19.0 laboratory profile. [Scope and limitations](README.md#scope-and-limitations)

## Unreleased (library only, SQL version 0.6.0)

- Capture repeats less work in each transaction. The check of an API call remembers whether its function belongs to the extension, capture no longer parses again a statement text shorter than 1024 bytes, without a backslash before a quote, that is among the last eight texts it parsed again in the same connection, and `arm` reuses the digest of the timeline history while the history file keeps its identity. Tokens and refusals stay the same, except in the cases that the lab guide lists under remembered checks: a change of extension membership that another session commits can take effect later than before, an API call does not wait for another session's lock on `pg_depend`, and repeated parser notices are not sent again. The effect on throughput is measured separately.
- The new regression suite `pg_txanchor_members` and section 26 of `pg_txanchor_pipeline` record when a call counts as an API call and how texts of `arm`, DML and `COMMIT` are judged. CI runs `lab/verify_call_cache.py` and `lab/verify_history_cache.py`.
- The documentation no longer sets a percentage target for the TPS loss of capture. The earlier target of less than 10% for a micro-transaction with a single SQL statement was not met in laboratory measurements. Further optimisation of capture is deferred to later stages. Capture overhead is reported as a fixed part per transaction, a variable part per write and an unpredictable part, with the measurement conditions.
- The full direct-profile qualification now has one entry point for local laboratory runs and scheduled CI, with pinned source and binary identities, audited results and a checked evidence report.
- The SQL interface does not change; the extension version stays 0.6.0.

## 0.6.0 — unreleased

- Added an experimental token report. `txanchor.arm(request_id, 'report')` returns `ARMED:<seq>`, and the end of the message that ends the transaction sets the reported parameter `pg_txanchor.commit_token` to `R1:<seq>:<request-id>:<outcome>`, where `<outcome>` is what `txanchor.take_commit_token` would have returned. The server sends the value with ParameterStatus before ReadyForQuery. `txanchor.capabilities()` adds the word `token-report`. The value format and the new signature may change.
- The transaction callback still copies the result without allocating or raising an error; the value is published at the end of the message. `DISCARD ALL`, `RESET ALL` and changes of the role or the session user clear it. `SHOW` and `current_setting` need the privileges of `pg_read_all_settings` and show the value only to the role and session user that armed. One client must own the connection until it has read the value, and the value stays until the next value or clear.
- Upgrade: grant EXECUTE on `txanchor.arm(text, text)` to every role that has `txanchor.arm(text)`. A client without it stays with `take_commit_token`. Negotiation also needs EXECUTE on `txanchor.capabilities()`; a client whose negotiation fails for lack of it stays with `take_commit_token` as well. Without `shared_preload_libraries`, PostgreSQL keeps a loaded library for the life of a session, so sessions that loaded the old library must reconnect after the new library is installed; in such a session the update fails and changes nothing. If the library is in `shared_preload_libraries`, restart the server after installing the new library and before `ALTER EXTENSION pg_txanchor UPDATE`. Without the restart, the update and a new `CREATE EXTENSION` fail with `could not find function` and change nothing.
- The library reserves the `pg_txanchor` prefix for configuration parameters. In a session that has loaded it, `SET pg_txanchor.<name>` fails and placeholder values under the prefix, such as `-c` connection options, are removed with a warning. With the library preloaded, such an option makes the connection fail.
- With the library preloaded, every connection receives `pg_txanchor.commit_token` with an empty value among its initial ParameterStatus messages.
- In builds with assertions, a critical section around the commit, abort and prepare branch of the transaction callback makes an allocation or an error there fail loudly. A repository test checks that the branch and its callees call only listed functions.
- CI runs the bulk sample of the capture matrix and the reference client with report delivery.

## 0.5.0 — unreleased

- Added `txanchor.validate(token)`, which checks a v2 token against the local timeline history and completed replay with the caller's privileges. Added `txanchor.history()` and `txanchor.capabilities()`. ([#10](https://github.com/baremonconsulting/pg_txanchor/pull/10))
- Added the Python reference client for authenticated direct connections and the operator's authority file. ([#9](https://github.com/baremonconsulting/pg_txanchor/pull/9), [#10](https://github.com/baremonconsulting/pg_txanchor/pull/10))
- Pinned the `search_path` of `txanchor.capture_write` to `pg_catalog, pg_temp`. ([#10](https://github.com/baremonconsulting/pg_txanchor/pull/10))
- Recorded the validation of the candidate and added a bounded TLA+ model. ([#11](https://github.com/baremonconsulting/pg_txanchor/pull/11))
- Set the capture overhead target to less than 10% TPS loss for a micro-transaction with a single SQL statement. The target is not met yet. ([#12](https://github.com/baremonconsulting/pg_txanchor/pull/12))
- Allowed a client to pipeline `BEGIN` with `arm` and `COMMIT` with `take_commit_token`. Capture now refuses transactions with effects it has not observed. Fixed two uses of freed memory. ([#13](https://github.com/baremonconsulting/pg_txanchor/pull/13))
- CI now scans the server logs for failed assertions, `PANIC` messages and crashed server processes, and builds the head of `REL_19_STABLE` as an early warning. The lab ports moved out of the Linux ephemeral port range. ([#14](https://github.com/baremonconsulting/pg_txanchor/pull/14), [#15](https://github.com/baremonconsulting/pg_txanchor/pull/15), [#16](https://github.com/baremonconsulting/pg_txanchor/pull/16))
- On another PostgreSQL 19 minor release the library loads without hooks and refuses capture and protected reads, so a server that preloads it can start. ([#17](https://github.com/baremonconsulting/pg_txanchor/pull/17))
- Capture no longer installs hooks on parse analysis and planning. Binds are classified at the end of each protocol message, `arm` rather than `BEGIN` checks the named prepared statements, and an API call qualifies only when the text of its statement parses again as one `SELECT` of one call whose arguments are untyped string literals or parameters of type `text`. A cast to `text` or a backslash before a quote in the call text now makes the call count as another statement, and a Bind of `EXPLAIN`, `DECLARE`, `CREATE TABLE AS` or `CALL` between `BEGIN` and `arm` counts even without an Execute. The lab guide describes the rules and the code, installable only by a superuser, that capture cannot see.

## 0.4.0 — unreleased

- Added token format v2, `TXA1:v2:exact`. It adds the COMMIT start LSN, the commit time and a digest of the writer's timeline history. ([#7](https://github.com/baremonconsulting/pg_txanchor/pull/7))

## 0.3.0 — unreleased

- Added exact capture for application DML: `INSERT ... VALUES` or `DEFAULT VALUES`, single-table `UPDATE` and single-table `DELETE` on ordinary permanent heap tables. Capture refuses unproved effects. ([#6](https://github.com/baremonconsulting/pg_txanchor/pull/6))

## 0.2.0 — unreleased

- Added exact commit capture for one controlled receipt write: `txanchor.arm`, `txanchor.capture_write`, `txanchor.take_commit_token` and the table `txanchor.capture_receipts`. ([#1](https://github.com/baremonconsulting/pg_txanchor/pull/1))

## 0.1.0 — unreleased

- Added the PGXS extension with schema `txanchor` and `txanchor.probe_version()`, and the PostgreSQL 19 lab with a primary and a streaming standby.
