# TXAnchor architecture

Use a small C extension built with PGXS and a Python reference client. Keep the lab, TAP or integration tests and the bounded model alongside the source. Record the PostgreSQL 19 release tag, source revision, build options and configuration in the test notes. Verify internal interfaces against that build. Capture and protected reads run only on a server that reports the `server_version_num` of that build. On another minor release of PostgreSQL 19 the library loads without hooks, `arm` returns `UNSUPPORTED:SERVER_VERSION_UNQUALIFIED`, `validate` returns `UNSUPPORTED` and `history` returns `HISTORY_UNKNOWN`. A server that preloads the library can therefore still start after a minor update, and it refuses capture and protected reads until a build for its release is installed. [PostgreSQL 19 PGXS](https://www.postgresql.org/docs/19/extend-pgxs.html)

## Commit capture

Arm a specific top-level transaction before supported writes. Use backend-local, preallocated request state. Invalidate it on abort, reset, mismatch, a new request or an unsupported outcome. Retrieve an anchor once, after COMMIT on the same physical connection.

The capture probe inspects the PostgreSQL transaction and WAL interfaces and tests callback order and linkage. The candidate observes commit metadata in `XACT_EVENT_COMMIT`, after commit-time actions. Test an advanced `XactLastCommitEnd` with a valid top-level XID, verified FullTransactionId, `fsync` enabled, `wal_level >= replica`, the actual WAL insertion timeline and `GetFlushRecPtr(&flush_tli)` covering the record on the same lineage. The callback must avoid network I/O, unpredictable allocation and errors. Confirm the actual COMMIT record independently and refuse an anchor if identity, eligibility or durability is unknown. Empty transactions and a no-XID WAL path can leave stale or misleading end pointers.

Account for every surviving effect of the requested operation, including triggers, rules, partitions, functions, savepoints and commit-time actions. Establish a proven allowlist and a way to recognise the operation boundary. Mixed WAL-logged and temp, unlogged, foreign or otherwise unproved effects make that request ineligible. If the probe cannot prove the boundary or identify the exact record, narrow or stop exact mode. Include transaction-local `synchronous_commit` changes, extension load/reset and backend reuse in the probe. [Validation plan](validation.md)

## Token report (experimental)

The token report delivers the result of an armed transaction without another statement. The transaction callback copies the result as before, without allocating or raising an error. At the end of the message that ended the transaction, the library sets the internal parameter `pg_txanchor.commit_token`, which PostgreSQL reports to the client with ParameterStatus before ReadyForQuery. The value `R1:<seq>:<request-id>:<outcome>` names the `arm` it belongs to, so a client can recognise a value of another transaction and treat its own as having no token. Each backend counts its sequence numbers up from a random start below 2^52 that it draws at its first report `arm`, never in the postmaster. The library clears the value on `DISCARD ALL`, `RESET ALL` and changes of role or session user. `SHOW` and `current_setting` need the privileges of `pg_read_all_settings` and show the value only to the role and session user that armed; the client reads it from ParameterStatus. The client negotiates the feature through `txanchor.capabilities()` and its privilege on `txanchor.arm(text, text)`. [Lab guide](../lab/README.md#token-report-experimental)

## Tokens, history and replay

- Use a compact, typed, versioned representation with a hard size limit checked before unbounded allocation. Carry deployment, system and database identity, branch and record identity, and exact or watermark kind. Verify provenance and bind it to the existing trust boundary. Begin with trusted service clients and require authenticated provenance before accepting tokens across an untrusted boundary. Token possession does not grant SQL access.
- Bound the timeline parser and cache. Read controlled names such as `pg_wal/%08X.history` and check ordered timeline IDs, non-decreasing switchpoints and ancestry to the root. Use a complete descendant history for the ancestor switchpoints it records. Timeline 1 has no history file. Return an unknown outcome when evidence for the required intervals or branch identity is missing, conflicting or malformed. Avoid the upstream `readTimeLineHistory()` path, which can treat a missing file as no parents or raise FATAL on malformed contents. Read files without a replication credential in the validator. In v1 the operator's designation of the authoritative writer and the PostgreSQL timeline history provide branch identity. There is no external epoch or fencing service. The client rechecks eligibility immediately before releasing a result, and concurrent topology changes that cannot be observed reliably are outside v1. [PostgreSQL 19 timeline history source](https://github.com/postgres/postgres/blob/REL_19_0/src/backend/access/transam/timeline.c#L72-L110)
- Use `GetXLogReplayRecPtr(&tli)` for completed coverage. For the post-read eligibility check, use `GetCurrentReplayRecPtr(&tli)` to bound replay through the end of the latest started record. Each call returns its LSN and timeline together. PostgreSQL publishes the started pair before redo and the completed pair after redo. Commit visibility can advance between them. The lab can observe both pairs in `pg_stat_recovery` with sufficient privileges. Keep the writer path separate. [PostgreSQL 19 replay source](https://github.com/postgres/postgres/blob/REL_19_0/src/backend/access/transam/xlogrecovery.c#L1951-L1996) · [PostgreSQL 19 recovery statistics](https://www.postgresql.org/docs/19/monitoring-stats.html#MONITORING-PG-STAT-RECOVERY-VIEW)

## Interface and reference client

| Interface | Purpose |
|---|---|
| `txanchor.arm(request_id)` | Set up backend-local state for one supported top-level transaction. |
| `txanchor.take_commit_token(request_id)` | Take a matching anchor once, or return an explicit unavailable result. |
| `txanchor.arm(request_id, 'report')` | Experimental. Arm as above and report the result with the parameter `pg_txanchor.commit_token` instead of waiting for `take_commit_token`. |
| `txanchor.validate(token)` | Return coverage evidence or a typed reason from the pure history and replay check. |
| `txanchor.history()` and `txanchor.capabilities()` | Provide bounded diagnostic and capability information. |

The reference client opens and authenticates its own connections to operator-provisioned direct node endpoints. Check the selected node identity against the provisioned endpoint. Refuse a known pool route or an endpoint without a valid direct declaration. Keep the physical connection bound on the write side through token retrieval and on the read side through result release. A stable backend is possible in both direct connections and session pooling. Use it as continuity evidence within the declared direct path. [PgBouncer pooling modes](https://www.pgbouncer.org/features.html) · [Consistency contract](consistency-contract.md)

For a read that needs to wait, use autocommit for the preliminary checks and the top-level `WAIT`, or end the client-owned preliminary transaction and issue the wait outside a transaction block on the same backend. A driver that starts transactions implicitly must account for this boundary. Choose a positive timeout that remains non-zero after rounding and inspect the returned status. Handle cancellation and errors as failures of that attempt. Recheck role, completed replay, history and operator-declared authority before taking the protected snapshot. Keep the result private until the post-read check confirms that replay through the latest started record still belongs to the authoritative prefix. [PostgreSQL 19 WAIT](https://www.postgresql.org/docs/19/sql-wait.html) · [Consistency contract](consistency-contract.md)

## Database privileges

Start with the non-trusted, non-relocatable `pg_txanchor` extension in schema `txanchor`. Revoke PUBLIC execution on restricted functions. Grant the supported client interface to a designated NOLOGIN role and full diagnostics to a separate administrator role. PostgreSQL reserves the `pg_` prefix for schema and role names, so provision the designated roles under another prefix. Keep authority settings privileged, use qualified references and keep the application role independent of `pg_read_all_stats`. If a function needs SECURITY DEFINER, record why, set `search_path` to trusted schemas and keep privileges narrow. Keep sensitive payloads out of tokens and diagnostics. [Technical acceptance cases](validation.md#technical-test-matrix)

The 0.5.0 candidate uses caller privileges for the validator and the diagnostics.
The validator gets paired replay positions from the PG19 recovery APIs and reads
only the current timeline's bounded, normalized history. Grant the
`txanchor_client` role EXECUTE on the validator to obtain this evidence.
The separate `txanchor_diagnostics` role grants access to `txanchor.history()`.

`txanchor.capture_write` uses SECURITY DEFINER so the reference writer can insert
one verified synthetic receipt into the extension-owned table. It qualifies the
target relation and pins `search_path` to `pg_catalog, pg_temp`. The client role
gets SELECT on the three receipt columns needed for the protected read.
Grant application DML privileges separately. [Role setup](../lab/README.md#direct-read-candidate)
