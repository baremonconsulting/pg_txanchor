# TXA-4 direct physical protocol proof

The direct PostgreSQL 19.0 laboratory proof passed on one frozen source snapshot. It covered the stock, promotion and replay-barrier groups. The independent audit checked **46 named cases and 1,032 protected-read attempts** with zero false `SATISFIED`, zero false `DIVERGED` and zero cross-request token disclosures. [Audit](audit.json) · [Frozen source manifest](source.sha256)

## Evidence

| Group | Named cases | Protected reads | Evidence |
| --- | ---: | ---: | --- |
| Stock | 34 | 1,021 | Direct TLS, one-time token capture, pool and undeclared-route refusals, controlled WAIT, fresh snapshots and backend replacement. |
| Promotion | 5 | 4 | Promotion during WAIT, after successful WAIT, before history observation and during the snapshot. T22a also records the successful-WAIT control. |
| Replay barrier | 7 | 7 | Authority change, T35 started/completed split, inherited and child positives, and the original-branch lost COMMIT. |

The 1,032 attempts comprise 1,000 token transport cycles and one protected read in each of 32 other cases. Thirteen named cases end before a protected read. The transport test matched 1,000 exact tokens against independently decoded writer WAL across four writer sessions. The standby read 500 receipts at READ COMMITTED and 500 at REPEATABLE READ. The ordinary and replay-barrier runs recorded 1,012 `SATISFIED`, 15 `TOPOLOGY_CHANGED`, two `CANCELLED`, one `TIMEOUT`, one `INVALID_TOKEN` and one independently proved `DIVERGED`. [Stock result](stock-result.json) · [Replay-barrier result](replay-barrier-result.json)

In T35 the protected snapshot contained the inherited receipt and the visible marker while completed replay was at the fork, `0/00B007A8` on timeline 1. The latest started record ended at `0/00B007D0` on timeline 1. The completed-only, numeric, strict-timeline and local-ancestry comparisons accepted the case. The candidate withheld the receipt and returned `TOPOLOGY_CHANGED`. On the eligible timeline-2 standby, independent receipt and WAL observations proved the inherited and child positives and the absence of the lost marker. [T35 audit](audit.json)

The 15 repository tests and the optional B6 target-WAL regression passed. The audit also rejected separate copies of the observations containing a false `SATISFIED` and a false `DIVERGED`. [Repository tests](repository-tests.log) · [B6 regression](b6-regression.json) · [Audit controls](audit-controls.log)

## Implementation and limits

The lab client opens authenticated node-specific TLS connections and owns the backend from validation through result release. Per-node certificate names and trust material are configured by the operator. The authority declaration is a bounded JSON file in an operator-owned directory. Atomic replacement changes its observed revision, including same-content replacement. The protected-read code requires covering replay before the new snapshot and confirms both the bound backend and the authoritative prefix through latest started replay before releasing a receipt. [Direct client](../../lab/direct_client.py) · [Authority loader](../../lab/direct_authority.py) · [Consistency contract](../../docs/consistency-contract.md)

The proof is the direct physical CHOBOT reference profile with TXA v2 tokens. The retry path establishes a fresh physical connection and revalidates the token. Pool routes serve as refusal controls. The replay observations use a privileged laboratory session with `pg_read_all_stats`. The least-privilege C validator remains a TXA-6 acceptance item. This evidence qualifies the synthetic receipt workload on PostgreSQL 19.0 and the stated authority model. [Scope](../../docs/scope.md) · [Carried-over items](../../docs/decisions.md#carried-over-acceptance-items)

## Reproduce

The recorded matrix used a frozen source snapshot based on `6b87ed7ab48d66f26259f0f294f9e875792adb1f`. Its 200-file source manifest has SHA-256 `43e12807ca804ef952f841db1cc4286c64d05ed04013fac63f212e2b42a28a25`. Use the source snapshot that matches all manifest entries. The later candidate commit includes publication edits to README and the decisions document. Both PostgreSQL builds used `REL_19_0` at `5c839a2a08b9b87a349be97371fac6c5a2873b10`. The barrier build adds `--enable-injection-points` and the checked-in patch. The audit records the server and extension binary hashes. [Replay-barrier patch](../../lab/txa4-replay-barrier.patch) · [Build hashes](audit.json)

### Reconstruct the frozen source

Create a detached worktree at the reviewed candidate and restore the two documents to their pre-publication bytes. Verify all 200 entries before using this source for reproduction.

```bash
repo=$(git rev-parse --show-toplevel)
proof=$(mktemp -d)
candidate=ae56125f1244f90bd4e787760c40361c720dffda
base=6b87ed7ab48d66f26259f0f294f9e875792adb1f
git -C "$repo" fetch origin "$candidate" "$base"
git -C "$repo" worktree add --detach "$proof/source" "$candidate"
python3 - "$proof/source/README.md" <<'PY_TXA4'
import re
import sys
from pathlib import Path

readme = Path(sys.argv[1])
pattern = rb"(?m)^TXA-4 passed the direct PostgreSQL 19\.0 proof[^\r\n]*\n\n"
frozen, count = re.subn(pattern, b"", readme.read_bytes())
if count != 1:
    raise SystemExit("The expected publication paragraph was unavailable")
readme.write_bytes(frozen)
PY_TXA4
git -C "$repo" show "$base:docs/decisions.md" > "$proof/source/docs/decisions.md"
export TXA4_SOURCE_MANIFEST="$repo/evidence/TXA-4/source.sha256"
(cd "$proof/source" && sha256sum --quiet -c "$TXA4_SOURCE_MANIFEST")
```

### Run the matrix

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

The published evidence contains the audit, run summaries, the source manifest and checksums. The raw observations and frozen snapshot are retained separately. Verify the published bundle with `(cd evidence/TXA-4 && sha256sum --quiet -c SHA256SUMS)` from the repository root.

## Review

Jan Suchánek accepted the direct physical laboratory proof on 5 December 2026. PR #9 merged the reviewed source tree into `main` at `dbd37abea0db310786c1846a94dfa23037ac2832`. The hosted CI passed its repository tests, PGXS and physical replay checks and the capture and lineage matrices. The 46-case direct protocol matrix ran separately on the frozen laboratory source. [Merged pull request](https://github.com/baremonconsulting/pg_txanchor/pull/9) · [CI on main](https://github.com/baremonconsulting/pg_txanchor/actions/runs/47563913698)

**Amendment (2026-12-15).** Reconciled the publication and CI status, clarified the 1,032-attempt count, and replaced private evidence references. The recorded outcomes and frozen-source manifest are unchanged.
