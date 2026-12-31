# Testing

`pg_txanchor` has four test layers. The first needs little setup. The others need the PostgreSQL 19.0 lab from the [lab guide](lab/README.md).

## 1. Repository tests

```bash
python3 -m unittest discover -v -s test -p 'test_*.py'
shellcheck lab/*.sh
```

The Python tests check the repository layout, the CI workflow, the lab scripts and the server log scan, among others. They need Python 3.11 or newer, Bash and Git. Tests that need `psycopg2` are skipped without it.

### Verify the final publication candidate

Before pushing the candidate, run the common repository verification in a
fresh isolated checkout of its committed tree with Python 3.11 or newer,
psycopg2 available in the system environment or a virtual environment,
and ShellCheck. The runner isolates Python imports and refuses ignored
files and untracked files, including old Python caches. Use the reviewed
base of the change as the comparison revision.

```bash
revision=$(git rev-parse HEAD)
base=$(git rev-parse origin/main)
verification_parent=$(mktemp -d)
python3 -B lab/verify_repository.py \
    --revision "$revision" --base "$base" \
    --root "$verification_parent/repository"
(cd "$verification_parent/repository" && sha256sum --strict --check SHA256SUMS)
```

The command verifies source blob hashes, the comparison diff, repository
tests, ShellCheck and public documentation and evidence. It requires a
successful test run without skipped tests. The checksummed report records
the exact commit, tree, base, source manifest and tool versions. CI runs
the same command. Repeat it after every change to the committed candidate,
including documentation and evidence changes. Review all affected callers
and the complete final diff before publication.

### Shared TXA v2 token vectors

[`test/data/token_vectors_v2.json`](test/data/token_vectors_v2.json) is the
versioned fixture for the existing [exact token format](lab/README.md#exact-token-v2).
The Python tests compare every parsed field with the fixture, check foreign
identity refusal in the reference model, check the client's preflight
refusals and exercise report capability negotiation. Bounded legacy v1 tokens
receive `UNSUPPORTED` from the client preflight and the C validator. The
exact-v2 parser itself classifies them as `INVALID_TOKEN`.

The fixture also holds the negotiation cases of the experimental
[contract negotiation](lab/README.md#contract-negotiation-experimental). A
case is one answer of the negotiation statement, or one error of it, with the
outcome for a session that writes and for a session that reads.
`test/test_txa60_negotiation.py` runs the client rules on every case, and
`test/test_txa60_session.py` checks that each case decides a session before
any other statement is sent.

After starting the disposable lab, run the C checks with the same fixture.

```bash
python3 -B lab/verify_token_vectors.py --root "$LAB_ROOT"
```

The checks compile the formatter used by `take` and report delivery against
the lab's PostgreSQL headers. They compare canonical results byte for byte,
including an exact-sized output buffer and a short buffer. A read-only session
on the lab writer checks `txanchor.validate`, the current capability
negotiation, including the execute privilege, and the answer of
`txanchor.negotiate()` against the negotiation case of a current server. Every syntactically valid
fixture has a synthetic identity different from the writer and must receive
`CLUSTER_MISMATCH`. The Python
and C checks run in CI, which retains the fixture hash and the C test results.

Expected values follow the wire contract independently of the implementations.
The timestamp boundaries use `MIN_TIMESTAMP` and exclusive `END_TIMESTAMP`
in PostgreSQL's [REL_19_0 timestamp header](https://github.com/postgres/postgres/blob/5c839a2a08b9b87a349be97371fac6c5a2873b10/src/include/datatype/timestamp.h).
LSN endpoints and integer bounds use unsigned 32-bit and 64-bit arithmetic.
The ancestry fixtures were checked independently with `sha256sum` on the
empty string and on the synthetic entry `1:0000000000000010`. The fixture
includes the 232-byte input boundary, a 233-byte rejection, and the longest
canonical fields. Successful parsing establishes syntax only. Token origin
requires the protocol's separate evidence and trust assumptions.

## 2. PGXS regression

```bash
PGHOST=127.0.0.1 PGPORT="$PRIMARY_PORT" make installcheck PG_CONFIG="$PG_CONFIG"
```

The schedule in `test/serial_schedule` runs eight suites one at a time: `pg_txanchor`, `pg_txanchor_capture`, `pg_txanchor_dml`, `pg_txanchor_relcache`, `pg_txanchor_pipeline`, `pg_txanchor_report`, `pg_txanchor_members` and `pg_txanchor_negotiate`. `pg_txanchor_report` checks the experimental token report. `pg_txanchor_members` checks that a call counts as an API call only while its function belongs to the extension, also when another connection or the same one adds or drops the function, moves it or the schema, or recreates the extension. It creates two databases of its own and drops them at the end. `pg_txanchor_negotiate` checks the experimental contract negotiation: the update from 0.6.0 and its catalogue, the answer of `txanchor.negotiate()`, the backend incarnation, the library loads and the calls around an armed transaction. It is the last suite of the schedule and also creates and drops two databases of its own. Section 26 of `pg_txanchor_pipeline` records the results for texts of `arm`, of application DML and of `COMMIT` in many forms, in a database of its own. Several suites run libpq cases from `test/libpq_protocol_client.py`. They need the running lab primary, so run `./lab/start_lab.sh` first.

## 3. Lab checks that also run in CI

Run them in this order, with the environment from the lab guide.

| Check | Command |
| --- | --- |
| The server log scan reports deliberate crashes | `./lab/verify_log_scan.sh` |
| Start the primary and the streaming standby | `./lab/start_lab.sh` |
| Shared TXA v2 formatter and validator vectors | `python3 -B lab/verify_token_vectors.py --root "$LAB_ROOT"` |
| Exact capture matrix | `./lab/verify_exact_capture.sh` |
| Bulk sample of the capture matrix with the token report | `./lab/verify_report_capture.sh` |
| PGXS regression | `make installcheck` as above |
| Physical replay | `./lab/verify_replay.sh` |
| Stop the lab | `./lab/stop_lab.sh` |
| Reference client with the token report, on its own disposable writer | `python3 lab/verify_report_client.py --root "$LAB_ROOT/report-client" --port 16200` |
| Another PostgreSQL 19 minor release refuses capture and protected reads, and the laboratory client is refused by its negotiation | `./lab/verify_unqualified_server.sh` |
| Lineage matrix | `./lab/verify_lineage.sh` |
| Paths of the API call check through its remembered results, and a lock on `pg_depend`, on its own writer | `python3 lab/verify_call_cache.py --root "$LAB_ROOT/call-cache" --port 16340` |
| History digest of timeline 2 across a promotion and changes of the history file, and when `arm` reads the file, on its own writer and standby | `python3 lab/verify_history_cache.py --root "$LAB_ROOT/history-cache" --port 16300` |
| Contract negotiation on mixed upgrade states, library loads, backend incarnations and the durability case, on its own clusters. `--old-pg-config` names the `pg_config` of an installation with the previous version of the extension; without it the two cases with the previous library are reported as not run | `python3 -B lab/verify_negotiation.py --root "$LAB_ROOT/negotiation" --port 16400 --old-pg-config "$PREVIOUS_PG_CONFIG"` |
| Both workloads of the reference client against replaced sessions and backends, requests that stop before they are decided, a queue of readers, library loads and promotions of a cascading standby's upstream, on their own clusters, and the audit of the run. `$MANIFEST` is the output of `git ls-files -z \| xargs -0 sha256sum` | `python3 -B lab/verify_shared_core.py --root "$LAB_ROOT/shared-core" --port 16500 --source-manifest "$MANIFEST"`, then `python3 -B lab/audit_shared_core.py --root "$LAB_ROOT/shared-core" --source-manifest "$MANIFEST"` |
| Server log scan, after each matrix | `python3 lab/scan_server_logs.py --known-issues lab/known_server_log_issues.json --pg-ref REL_19_0 "$LAB_ROOT"` |

CI runs both capture checks with `CLIENTS=32 TRANSACTIONS_PER_CLIENT=313`. The lineage matrix attaches GDB to the lab's own server processes, and the minor-release check can do so. For the negotiation check, CI installs the previous version of the extension into a copy of the PostgreSQL installation. The case of that check with a failed random draw needs a server and a library built with injection points and does not run in CI. The lab guide and the [lineage lab](lab/TXA-3.md) describe the environment variables.

The application DML fixture settles the catalogues used during admission,
including `pg_index`, before its isolated writes. Its independent WAL
oracle waits up to 45 seconds for primary flush through the fixed interval
boundary and resamples the flush LSN. At a WAL page or segment boundary,
the observed insert position immediately after the next page header and
the record end before that header describe the same record boundary.
The fixture uses the record-end representation for both interval bounds
and retains the original insert observations. This avoids forcing a checkpoint
between capture cases. The original pre-take flush observation remains
the basis of the durability check. A failed capture verification retains
the typed outcome and flush boundary alongside the existing attempt
evidence. When the complete interval is independently flushed, it also
retains the decoded WAL records and relation mapping.

## 4. Full direct-profile qualification

The [direct-profile workflow](.github/workflows/direct-profile.yml) starts
on every pull request, push to `main`, Monday schedule and manual dispatch.
Scheduled and manual runs always perform the complete qualification. On a
pull request or push, the scope plan checks the exact tree against its base.
Technical changes, unknown paths and unavailable comparison bases require
the full suite. Ordinary documentation and retained data evidence changes
can skip the full suite, and still run the pinned repository CI. The
`direct-profile-decision (REL_19_0)` job succeeds only for a successful plan
with a passing required qualification or a planned documentation-only skip.
The [same entry point](lab/verify_direct_profile.py)
runs the qualification locally, including an assertion-free production build,
the separate replay-barrier build, the direct-protocol and candidate suites,
the bounded application-table proof, the audited 20-seed matrix, the runtime
suite, the issuing-lineage and the shared-cycle suite with their audits, and
both TLC models. It records the exact
source and binary identities and produces a checksummed evidence report.
Run the complete qualification on technical publication candidates.
See the [qualification command](lab/README.md#qualify-the-direct-profile).

The individual suites used by the entry point remain available:

| Suite | Entry point | Extra requirements |
| --- | --- | --- |
| Candidate installation, privileges and history | `lab/verify_candidate.py` | — |
| Direct protocol, stock | `lab/verify_direct_protocol.py --mode stock` | PgBouncer |
| Direct protocol, replay barrier | `lab/verify_direct_protocol.py --mode replay-barrier` | A PostgreSQL build with `--enable-injection-points` and `lab/txa4-replay-barrier.patch` |
| Audit of the direct protocol | `lab/audit_direct_protocol.py` | — |
| Application-table proof (TXA-23), stock and replay barrier | `lab/verify_application_profile.py` | The same pinned stock and replay-barrier builds |
| Independent audit of the application-table proof | `lab/audit_application_profile.py` | — |
| Bounded application-table TLA+ model | `lab/verify_application_model.py` | TLA+ tools v1.7.4 and Java 17 |
| Issuing lineage of a dependency of either workload (TXA-59), then its independent audit | `lab/verify_issuing_lineage.py`, then `lab/audit_issuing_lineage.py` | The pinned stock build |
| Shared protected cycle of both workloads (TXA-61), then its independent audit | `lab/verify_shared_core.py`, then `lab/audit_shared_core.py` | The pinned stock build |
| Seeded candidate matrix | `lab/verify_candidate_matrix.py`, then `lab/audit_candidate_matrix.py` | GDB |
| Runtime under load | `lab/verify_candidate_runtime.py` | A build without assertions, with `pg_walinspect` and `pgbench` |
| Bounded TLA+ model | `lab/verify_model.py` | TLA+ tools v1.7.4 and Java 17 |
| Optional target WAL verification | `lab/verify_record_verification.py` | — |

The lab guide gives the commands, including the scope and limitations of the
[application-table proof](lab/README.md#validate-txa-23), of the
[issuing-lineage suite](lab/README.md#validate-txa-59) and of the
[shared-cycle suite](lab/README.md#validate-txa-61). The exact commands of
the earlier recorded runs are in the evidence [TXA-4](evidence/TXA-4/result.md)
and [TXA-7](evidence/TXA-7/result.md).

Promotion during a native replay wait uses a standby that has first replayed
a new commit from the intended writer. After disconnecting it, the fixture
checks that the startup process is waiting for unavailable WAL and that no
WAL receiver remains. The reader must reach `WaitForWalReplay` before the
promotion request. The fixture sends `pg_promote(false)` and independently
observes the end of recovery within the bounded polling budget. This avoids
holding a promotion-command snapshot across replay of VACUUM records.
The waiting promotion case still requires `not in recovery` and
`TOPOLOGY_CHANGED` with no receipt. A safe native timeout after an accepted
promotion request with valid observations but insufficient proof of timely
completion is `BLOCKED`. Failed promotion control or observation connections
remain qualification failures.

## CI jobs

The workflow in `.github/workflows/ci.yml` runs on pushes to `main`, on pull requests, every Monday and on manual start. It has two jobs.

- `build-test-pg19 (REL_19_0)` builds the pinned PostgreSQL 19.0 source. Of these two jobs, only this job counts as evidence for a release.
- `build-test-pg19 (REL_19_STABLE)` builds the head of the PostgreSQL 19 maintenance branch as an early warning. Its failure does not fail a push or a pull request, but it fails the weekly and manual runs. When that branch reports 19.1, the job will fail at the extension build until the extension is qualified for that release.

The separate `qualify-direct-profile (REL_19_0)` job runs the full direct-profile
qualification above. Its manifest identifies the pinned PostgreSQL source and
both builds, the exact extension revision, the driver and the validation
inputs. Its public artifact contains the audited summaries, manifest, source
checksums and report. A hosted runner discards its private fixture output when
the job ends. A release-grade laboratory run retains the original audit inputs
and raw results in private evidence storage, with a verified second copy.
`audit_sha256` records hashes of the original evidence files and
`SHA256SUMS` covers the exact public files.

The lineage and candidate auditors distinguish missing evidence (`BLOCKED`)
from inconsistent evidence (`FAIL`). A successful summary derives its verdict
counts from the observations and independent oracle, including evidence for
the archived WAL, debugger and startup checks. Both non-success outcomes have
nonzero exit status. The current lineage CI artifact contains checked metadata
and summaries; original observations, logs and retained WAL segments belong in
private evidence storage. Replaying a historical archive requires its recorded
auditor revision.

The [Protect main ruleset](https://github.com/baremonconsulting/pg_txanchor/rules/28092662)
requires the pinned `build-test-pg19 (REL_19_0)` and
`direct-profile-decision (REL_19_0)` checks from GitHub Actions against the
current base branch. The maintenance-branch and scheduled
qualification results have their own evidence boundaries. A successful
check alone cannot authorize a release.

## Evidence

Results are recorded under `evidence/` with their commands, source manifests and checksums. The rules for new evidence, including neutral paths and what must stay out of published files, are in the [lab guide](lab/README.md#evidence).

Run the publication check on the staged evidence. Add repository-relative paths to the command to review other staged public files.

```bash
python3 test/check_public_evidence.py
```

Before a release, check the exact public diff, release notes and every archive planned for publication. Set the variables to those local files and repeat `--file` for additional archives.

```bash
python3 test/check_public_evidence.py \
  --file "$RELEASE_DIFF" --file "$RELEASE_NOTES" --file "$RELEASE_ARCHIVE"
```

Resolve each finding before publication and verify the checksums of the files that will be shipped. The check reads ZIP, tar and gzip content and reports formats it cannot inspect.
