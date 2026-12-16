# TXA-03 WAL lineage and authority proof

B6 is an optional standby WAL diagnostic. Its focused tests and base regression ran on PostgreSQL 19.0 using a separate frozen source manifest. The direct protocol and candidate validation do not require this privileged diagnostic. [B6 evidence](b6/result.md)

**G1-C2 and G1-C3 passed at model level on PostgreSQL 19.0.** The Python lineage model uses privileged `pg_stat_recovery` observations. The harness supplies the operator's authority declaration and the anchor's originating branch history and COMMIT start LSN. The WAL oracle independently joins each captured anchor to its original COMMIT record and receipt.

GitHub Actions ran seeds 41031–41050 against 20 independent writer systems. Each core case tracked at least 100 anchors or linked watermarks in every seed. The audit matched 2,530 exact anchors and counted zero false `SATISFIED` and zero false `DIVERGED` results. A separate replay of the audit reproduced both the JSON result and the case table from the downloaded artefact. [Audit](audit.json) · [Case counts](case-counts.tsv)

## Surviving and lost writes

T10 verified surviving COMMITs after lossless promotion. T11–T15 exercised loss, a fork inside a WAL segment, two promotions, cascading replay, and archive-only replay. The recorded fork excluded 279 original anchors. Numeric comparison accepted those missing receipts in all five lossy scenarios, for 1,395 false acceptances.

T27 returned `NOT_COVERED` for 2,031 conservative watermarks beyond the inherited prefix whose linked exact receipts survived. T35 showed 2,031 instances in which a completed-only comparison would have released a read after the latest started record left the approved prefix. In seed 41031, the completed pair was `(0/A27540, 1)` and the started pair was `(0/A27568, 1)`. The protected snapshot saw the out-of-prefix marker and an independent backend corroborated both replay pairs.

## Refusal cases

| Case | Outcome | Basis |
|---|---|---|
| T16 | `HISTORY_UNKNOWN` | Model evidence from a missing history fixture. |
| T16a-unproved | `HISTORY_UNKNOWN` | The descendant history leaves a required interval unproved. |
| T16b | `HISTORY_UNKNOWN` | The bounded Python parser rejects malformed history. |
| T16c | `HISTORY_UNKNOWN` | The bounded Python parser rejects unordered timelines. |
| T16d | `HISTORY_UNKNOWN` | The observed history conflicts with the designated switchpoint. |
| T17a | `CLUSTER_MISMATCH` | The observed system identifier differs. |
| T17b | `HISTORY_UNKNOWN` | The target's reused timeline has a different switchpoint. |
| T17b-anchor | `HISTORY_UNKNOWN` | The harness supplies the anchor's conflicting origin history. |
| T17c | `AUTHORITY_UNKNOWN` | The operator excludes the identical-history clone. |
| T23 | `UNSUPPORTED` | The operator declares the divergent rejoin unsupported. |
| T23-undesignated | `AUTHORITY_UNKNOWN` | The operator's endpoint set excludes the rejoin target. |
| T23-designated | `TOPOLOGY_CHANGED` | The target's recorded replay extends beyond the authoritative fork. |
| T27 | `NOT_COVERED` | The recorded watermark falls beyond the inherited interval. |
| T34 | `CLUSTER_MISMATCH` | The replacement database has a different OID. |
| T34b | `UNSUPPORTED` | The operator declares the snapshot-restored node unsupported. |
| T35-race | `TOPOLOGY_CHANGED` | The latest started replay position lies beyond the fork. |
| T35-stale | `TOPOLOGY_CHANGED` | Completed replay has also moved beyond the fork. |

T16–T16d exercise the Python parser on a fixture directory. PostgreSQL uses its own history files. The T16a-descendant-only positive verified both inherited receipts with the complete descendant history. All 20 attempted rejoins reached the read path. The archive retains the PostgreSQL startup witness for each seed.

For T17b-anchor, the eligible target had replayed past the end LSN on the matching timeline number, yet its snapshot lacked the foreign receipt. The numeric, strict-TLI, and v1 token-only comparisons accepted the foreign anchor in all 20 seeds. The v1 comparison assumes the authority's ancestry and uses the encoded end LSN. The model refused the anchor with `HISTORY_UNKNOWN` when given its actual originating history.

The 80 separate limitation witnesses cover T17c and T34b. With those endpoints designated and the unsupported declaration cleared, the model returned `SATISFIED` for 40 observations with missing receipts and 40 observations with genuine shared receipts. The audit records these counterfactual results separately from the candidate outcomes. Exclusion of identical-history clones and snapshot restores relies on the operator's endpoint designation.

## Reproduction and review

- The lineage step in GitHub Actions took 83 seconds using pinned PostgreSQL `REL_19_0` at `5c839a2a08b9b87a349be97371fac6c5a2873b10`. Both debugger gates reached their approved breakpoint in all 20 seeds. The runner verified 380 final archive file hashes before releasing the stopped fixtures. [Build identity](build-identity.txt) · [GitHub Actions](https://github.com/baremonconsulting/pg_txanchor/actions/runs/47357155627)
- The GitHub checkout `4c0879d262926f230fe80908c04bcffa548cb581` had the same tree as the tested PR head `599194cff9c882b2d5a7b1aec9c4d5b996b68c12`. All 124 entries in the source manifest matched that tree. Repository unit tests, ShellCheck, the TXA-2 matrix, PGXS regression, and physical replay also passed in the same workflow. [Source manifest](source.sha256) · [Run metadata](github-actions.json)
- The [v1 archive](github-actions-proof.zip) contains the original case records, source manifest, debugger logs and audit. Reproduce it with the auditor at `599194cff9c882b2d5a7b1aec9c4d5b996b68c12` and compare the regenerated JSON and case table.
- The v2 archive is the `pg-txanchor-lineage-evidence` artefact `15951044166` from [run 47563913698](https://github.com/baremonconsulting/pg_txanchor/actions/runs/47563913698). Its source revision is `dbd37abea0db310786c1846a94dfa23037ac2832`. Verify its own source manifest and use the auditor at that revision. [Run instructions](#reproduce-the-archived-audits)
- The first hosted attempt stopped at a PostgreSQL startup failure. The second recorded three listener collisions. The final workflow audits each completed seed before releasing its scratch files and checks the availability of the listener block outside the Linux ephemeral range before the matrix. [First failed run](failed-run-47351021514.tar.gz) · [Second failed run](failed-run-47353851391.tar.gz)

### Reproduce the archived audits

From the repository, use the public v1 archive and its exact source revision. This replays the audit of recorded observations.

```bash
repo=$(git rev-parse --show-toplevel)
proof=$(mktemp -d)
revision=599194cff9c882b2d5a7b1aec9c4d5b996b68c12
git -C "$repo" fetch origin "$revision"
git -C "$repo" worktree add --detach "$proof/source" "$revision"
unzip -q "$repo/evidence/TXA-3/github-actions-proof.zip" -d "$proof/archive"
(
  cd "$proof/source"
  sha256sum --quiet -c "$proof/archive/txa3-lineage-input/source.sha256"
  python3 -B lab/audit_lineage.py "$proof/archive/txa3-lineage/matrix" \
    --case-counts "$proof/case-counts.tsv" > "$proof/audit.json"
)
cmp "$proof/audit.json" "$proof/archive/txa3-lineage/audit.json"
cmp "$proof/case-counts.tsv" "$proof/archive/txa3-lineage/case-counts.tsv"
```

For v2, use `revision=dbd37abea0db310786c1846a94dfa23037ac2832` in a fresh `proof` directory and replace the `unzip` command with the following download.

```bash
gh run download 47563913698 --repo baremonconsulting/pg_txanchor \
  --name pg-txanchor-lineage-evidence --dir "$proof/archive"
```

Verify the downloaded v2 manifest and compare both outputs in the same way.

Both auditors reproduced the archived audit JSON and case tables byte for byte. [Live lineage lab](../../lab/TXA-3.md)

## Carried-over acceptance

TXA-4 covers the initial coverage decision, authority declarations and changes, endpoint identity, and token transport. TXA-6 covers token v2, the backend history parser, the two replay positions under application privileges, and privilege boundaries. TXA-7 reruns the matrix against the C validator with varied fork placement and write load. TXA-8 measures extra WAL in the selected capture mode. [Carried-over acceptance items](../../docs/decisions.md#carried-over-acceptance-items)

**Amendments (2026-12-04).** Replaced the evidence from commit `72f7dc4` with the hosted B3 run, scoped the claims to the Python model, and recorded both unsuccessful hosted attempts. [Previous evidence](https://github.com/baremonconsulting/pg_txanchor/blob/72f7dc424115e60bd01ae661eff68319dfb48a96/evidence/TXA-3/result.md)

**Amendment (2026-12-05).** Linked the B6 focused test results and matching source manifest. [B6 evidence](b6/result.md)

**Amendment (2026-12-15).** Pinned the two archive reproductions to their verified source revisions and clarified the optional B6 diagnostic. The archive evidence remains separate from the direct protected-read qualification.

**Amendment (2026-12-16).** The published setup diagnostics and focused-test report use neutral lab paths and review labels. The recorded lineage outcomes and source manifests are preserved.
