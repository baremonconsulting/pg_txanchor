# TXA-4 direct protocol · Human Review

The direct PostgreSQL 19.0 proof passed on Azure. The same frozen source was used for the stock, promotion and replay-barrier runs. The independent audit checked **46 named cases and 1,032 protected-read attempts** with zero false `SATISFIED`, zero false `DIVERGED` and zero cross-request token disclosures. [Audit](audit.json) · [Frozen source manifest](source.sha256)

## Evidence

| Group | Named cases | Protected reads | Evidence |
| --- | ---: | ---: | --- |
| Stock | 34 | 1,021 | Direct TLS, one-time token capture, pool and undeclared-route refusals, controlled WAIT, fresh snapshots and backend replacement. |
| Promotion | 5 | 4 | Promotion during WAIT, after successful WAIT, before history observation and during the snapshot. T22a also records the successful-WAIT control. |
| Replay barrier | 7 | 7 | Authority change, T35 started/completed split, inherited and child positives, and the original-branch lost COMMIT. |

The transport test matched 1,000 exact tokens against independently decoded writer WAL across four writer sessions. The standby read 500 receipts at READ COMMITTED and 500 at REPEATABLE READ. The ordinary and replay-barrier runs recorded 1,012 `SATISFIED`, 15 `TOPOLOGY_CHANGED`, two `CANCELLED`, one `TIMEOUT`, one `INVALID_TOKEN` and one independently proved `DIVERGED`. [Stock result](stock-result.json) · [Replay-barrier result](replay-barrier-result.json)

In T35 the protected snapshot contained the inherited receipt and the visible marker while completed replay was at the fork, `0/00B007A8` on timeline 1. The latest started record ended at `0/00B007D0` on timeline 1. The completed-only, numeric, strict-timeline and local-ancestry comparisons accepted the case. The candidate withheld the receipt and returned `TOPOLOGY_CHANGED`. On the eligible timeline-2 standby, independent receipt and WAL observations proved the inherited and child positives and the absence of the lost marker. [T35 audit](audit.json)

The 15 repository tests and the optional B6 target-WAL regression passed. The audit also rejected separate copies of the observations containing a false `SATISFIED` and a false `DIVERGED`. [Repository tests](repository-tests.log) · [B6 regression](b6-regression.json) · [Audit controls](audit-controls.log)

## Implementation and limits

The lab client opens authenticated node-specific TLS connections and owns the backend from validation through result release. Per-node certificate names and trust material are configured by the operator. The authority declaration is a bounded JSON file in an operator-owned directory. Atomic replacement changes its observed revision, including same-content replacement. The protected-read code requires covering replay before the new snapshot and confirms both the bound backend and the authoritative prefix through latest started replay before releasing a receipt. [Direct client](../../lab/direct_client.py) · [Authority loader](../../lab/direct_authority.py) · [Consistency contract](../../docs/consistency-contract.md)

The proof is the direct physical CHOBOT reference profile with TXA v2 tokens. The retry path establishes a fresh physical connection and revalidates the token. Pool routes serve as refusal controls. The replay observations use a privileged laboratory session with `pg_read_all_stats`. The least-privilege C validator remains a TXA-6 acceptance item. This evidence qualifies the synthetic receipt workload on PostgreSQL 19.0 and the stated authority model. [Scope](../../docs/scope.md) · [Carried-over items](../../docs/decisions.md#carried-over-acceptance-items)

## Reproduce

The prototype is based on `6b87ed7ab48d66f26259f0f294f9e875792adb1f`. The SHA-256 of the 200-file source manifest is `43e12807ca804ef952f841db1cc4286c64d05ed04013fac63f212e2b42a28a25`. Run from its source directory and verify the manifest before and after the matrix. Both PostgreSQL builds use `REL_19_0` at `5c839a2a08b9b87a349be97371fac6c5a2873b10`. The barrier build adds `--enable-injection-points` and the checked-in replay-barrier patch. The C and SQL build inputs were verified byte-for-byte identical to the inputs used for both installed extension builds. The audit records the actual server and extension hashes. [Replay-barrier patch](../../lab/txa4-replay-barrier.patch) · [Build hashes](audit.json)

Set `TXA4_PROOF_ROOT` to an existing writeable run parent and `TXA4_SOURCE_MANIFEST` to the verified manifest. Build and install the extension into each isolated PostgreSQL prefix using its own `pg_config`. Set `TXA4_STOCK_PG_CONFIG`, `TXA4_BARRIER_PG_CONFIG` and `TXA4_PGBOUNCER` accordingly. The run used Python 3.12 with psycopg2 and PgBouncer 1.22.0. Select free blocks of loopback ports outside the ephemeral range.

```bash
sha256sum --quiet -c "$TXA4_SOURCE_MANIFEST"
python3 -B -m unittest discover -v -s test -p 'test_*.py'

PG_CONFIG="$TXA4_STOCK_PG_CONFIG" python3 -B lab/verify_direct_protocol.py \
  --root "$TXA4_PROOF_ROOT/stock-matrix" --port 22696 --mode stock \
  --pgbouncer "$TXA4_PGBOUNCER" --cycles 1000 --source-manifest "$TXA4_SOURCE_MANIFEST"

PG_CONFIG="$TXA4_BARRIER_PG_CONFIG" python3 -B lab/verify_direct_protocol.py \
  --root "$TXA4_PROOF_ROOT/barrier-matrix" --port 22744 --mode replay-barrier \
  --source-manifest "$TXA4_SOURCE_MANIFEST"

python3 -B lab/audit_direct_protocol.py --stock "$TXA4_PROOF_ROOT/stock-matrix" \
  --barrier "$TXA4_PROOF_ROOT/barrier-matrix" --source-manifest "$TXA4_SOURCE_MANIFEST"

PG_CONFIG="$TXA4_STOCK_PG_CONFIG" python3 -B lab/verify_record_verification.py \
  --root "$TXA4_PROOF_ROOT/b6-regression" --port 22768
sha256sum --quiet -c "$TXA4_SOURCE_MANIFEST"
```

The Azure evidence root is `/var/tmp/pg_txanchor/txa-2-preflight.TDQd0e/txa4-proof.0l7FCa/candidate.cXqYH4`. Its source manifest, binary checksums, raw JSONL observations, verified backups, logs and earlier failed runs are retained in the lab. The earlier recovery evidence is under the sibling `validation.Ok9rbl`, `recovery-trial.VvUct9` and `candidate.fgreqV` directories.

## Review

Implementation and tests are complete for the stated TXA-4 lab scope. Confluence documentation has been published and verified. Jan Suchánek accepted the TXA-4 direct PostgreSQL 19.0 laboratory proof at Human Review on 5 December 2026. TXA-4 remains an uncommitted candidate on `txa-4/direct-transport-protected-read`.

**Amendment (2026-12-05).** Published and verified the seven approved Confluence bodies. The publication follow-up aligns the local roadmap mirror and status prose in `README.md` and `docs/decisions.md`. The source manifest identifies the exact pre-publication snapshot used by the Azure matrix. [pg_txanchor v4](https://baremon.atlassian.net/wiki/spaces/BAREMON/pages/12910593) · [01 Scope and Decisions v4](https://baremon.atlassian.net/wiki/spaces/BAREMON/pages/12943361) · [03 Architecture v4](https://baremon.atlassian.net/wiki/spaces/BAREMON/pages/13008897) · [04 Validation Plan v3](https://baremon.atlassian.net/wiki/spaces/BAREMON/pages/13041665) · [06 Jira Backlog v3](https://baremon.atlassian.net/wiki/spaces/BAREMON/pages/13107201) · [07 Release Notes and Lessons Learned v3](https://baremon.atlassian.net/wiki/spaces/BAREMON/pages/13139969) · [08 Long-term CHOBOT Roadmap v3](https://baremon.atlassian.net/wiki/spaces/BAREMON/pages/15532033)

**Amendment (2026-12-05).** The project conversation records Human Review acceptance for the frozen TXA-4 evidence identified by the source manifest above.
