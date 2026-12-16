# TXA-2 sequential review record

The first ten passes examined frozen source manifest `056e383a492d2de8a231b0f16302315537bbf95cb51ad2d4c156fe22bce5c690`. Its independent matrix and both PGXS regression tests passed on the laboratory. The collection failure after PGXS is retained with that run's case summary. [Initial frozen case results](failures/07-pre-review-cases.jsonl) · [Collection failure](failures/07-collect-success-regression.log)

| Pass | Inspected | Finding or disposition |
|---|---|---|
| 1 | Original branch, HEAD, main, dirty path list, backup checksums and candidate manifest | The branch started at the requested base and every initial path was retained or developed from the snapshot. |
| 2 | Pinned `xact.c` and `xlog.c` against the callback | `RecordTransactionCommit` writes the top-level COMMIT and sets `XactLastCommitEnd` before `XACT_EVENT_COMMIT`. No-XID WAL can affect that variable, so the valid full XID, supported write, advancement and flush checks are necessary. |
| 3 | Utility, planner, executor and transaction lifecycle | Inspected explicit BEGIN, PREPARE, subtransaction abort, callback registration, and restoration across error paths. Both hook orders passed using `auto_explain`. |
| 4 | Bounded request input, format, backend/role/extension affinity and expiration | Checked against the second-consume, mismatch, new transaction and reload observations. Requested a genuine wire Bind in PGXS to exercise the documented text-parameter path. |
| 5 | Durability checks and fixture results | Compared PostgreSQL's commit flush with the callback's same-timeline flush check. Verified local `synchronous_commit` changes, durable and asynchronous restart outcomes, and the `fsync=off` refusal. |
| 6 | Receipt table allowlist and mixed effects | Confirmed the restricted heap and index shape and that the temp, unlogged, foreign, trigger, extra SQL and prepared controls were exercised. |
| 7 | Per-request WAL joins, flush ordering and concurrent cohort | Verified the 32-session and 10,016-record counts and the independent XID matching. Missing WAL evidence needed an explicit `BLOCKED` outcome. |
| 8 | Page and segment alignment, archive provenance and inclusive targets | Both paused replay ends matched the decoded COMMITs. Marked missing aligned records, archive segments and unobserved pause targets explicitly as `BLOCKED`. |
| 9 | PGXS, pin, install/upgrade parity, shell checks and the CI-equivalent sequence | Both regression tests passed. Corrected the Makefile comment after checking that the upstream positional driver runs tests one at a time. Removed the evidence collector's reliance on a failure-only file. |
| 10 | Contract coverage, retained failures and provenance | Linked the crash-only observation to its request and recorded the original operation and retained relation for the reinstall fixture. |

The affected tests were rerun with the revised oracle and PGXS Bind on newly started clusters. The final source manifest is `a9abc5f92ee8905b433924ddba0d6971c34b86ea7b82612a424d664ef68b0c74`. The complete Laboratory sequence exited 0. [Final trace](final/command.trace.gz) · [Source checks](final/source-verification-after.txt)

## Final consecutive clean passes

The first final review sequence found raw compiler and initdb whitespace at provisional staging. The original bytes were kept in gzip files and the sequence was repeated on the finalized package. The post-commit archive audit also found two ignored PGXS outputs. Both are included in the amended local commit. The five checks were repeated from the proposed tree before amending. Source hashes and executable evidence were unchanged.

| Pass | Verification | Result |
|---|---|---|
| 11 | Source manifest, matching build/install binaries, four repository contract tests, Bash syntax, ShellCheck, both PGXS tests, real Bind and source checks before/after | Clean |
| 12 | Callback and authorization re-read, frozen C checksum and recorded hook ordering, request and durability observations | Clean |
| 13 | Independently re-audited token, operation, full XID, record, flush and uniqueness for every raw attempt. Verified all 33 negative outcomes and matched the crash observation to its request. | Clean |
| 14 | Verified original archived WAL segment checksums, re-ran both `pg_waldump` excerpts, compared paused replay and confirmed the seven final clusters were stopped and retained. | Clean |
| 15 | Verified the proposed tree's exported source and evidence inventory, checksums, initial dirty snapshot and whitespace before finalizing the local commit. | Clean |
