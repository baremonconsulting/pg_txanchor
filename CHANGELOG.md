# Changelog

All notable changes to `pg_txanchor` are documented in this file.

No version has been released. The version numbers below are development steps of the extension's SQL interface on `main`. A version becomes a release only when a tag and release notes are published.

## 0.5.0 — unreleased

- Added `txanchor.validate(token)`, which checks a v2 token against the local timeline history and completed replay with the caller's privileges. Added `txanchor.history()` and `txanchor.capabilities()`. ([#10](https://github.com/baremonconsulting/pg_txanchor/pull/10))
- Added the Python reference client for authenticated direct connections and the operator's authority file. ([#9](https://github.com/baremonconsulting/pg_txanchor/pull/9), [#10](https://github.com/baremonconsulting/pg_txanchor/pull/10))
- Pinned the `search_path` of `txanchor.capture_write` to `pg_catalog, pg_temp`. ([#10](https://github.com/baremonconsulting/pg_txanchor/pull/10))
- Recorded the validation of the candidate and added a bounded TLA+ model. ([#11](https://github.com/baremonconsulting/pg_txanchor/pull/11))
- Set the capture overhead target to less than 10% TPS loss for a micro-transaction with a single SQL statement. The target is not met yet. ([#12](https://github.com/baremonconsulting/pg_txanchor/pull/12))
- Allowed a client to pipeline `BEGIN` with `arm` and `COMMIT` with `take_commit_token`. Capture now refuses transactions with effects it has not observed. Fixed two uses of freed memory. ([#13](https://github.com/baremonconsulting/pg_txanchor/pull/13))
- CI now scans the server logs for failed assertions, `PANIC` messages and crashed server processes, and builds the head of `REL_19_STABLE` as an early warning. The lab ports moved out of the Linux ephemeral port range. ([#14](https://github.com/baremonconsulting/pg_txanchor/pull/14), [#15](https://github.com/baremonconsulting/pg_txanchor/pull/15), [#16](https://github.com/baremonconsulting/pg_txanchor/pull/16))
- On another PostgreSQL 19 minor release the library loads without hooks and refuses capture and protected reads, so a server that preloads it can start. ([#17](https://github.com/baremonconsulting/pg_txanchor/pull/17))

## 0.4.0 — unreleased

- Added token format v2, `TXA1:v2:exact`. It adds the COMMIT start LSN, the commit time and a digest of the writer's timeline history. ([#7](https://github.com/baremonconsulting/pg_txanchor/pull/7))

## 0.3.0 — unreleased

- Added exact capture for application DML: `INSERT ... VALUES` or `DEFAULT VALUES`, single-table `UPDATE` and single-table `DELETE` on ordinary permanent heap tables. Capture refuses unproved effects. ([#6](https://github.com/baremonconsulting/pg_txanchor/pull/6))

## 0.2.0 — unreleased

- Added exact commit capture for one controlled receipt write: `txanchor.arm`, `txanchor.capture_write`, `txanchor.take_commit_token` and the table `txanchor.capture_receipts`. ([#1](https://github.com/baremonconsulting/pg_txanchor/pull/1))

## 0.1.0 — unreleased

- Added the PGXS extension with schema `txanchor` and `txanchor.probe_version()`, and the PostgreSQL 19 lab with a primary and a streaming standby.
