# TXA-03 B6 target WAL verification

**Maintainer review · 2026-12-05.** The focused B6 lab and base regression suite passed on PostgreSQL 19.0 at `5c839a2a08b9b87a349be97371fac6c5a2873b10`. Both ran the same frozen source from `txa-3/record-verification-spike` at base `231fbe5f00316c42f42d16a5fb62a3c4ef88add2`. [Source manifest](source.sha256) · [Verification details](verification.json)

## Standby results

The optional `record_verified` check runs `pg_get_wal_record_info` on the target standby. It requires a `Transaction/COMMIT` with the exact start and end LSN, low 32 bits of the XID, and microsecond commit time in the v2 token. The check runs after the model's read on a separate lab connection. The optional gate preserves baseline refusals and requires a matching record for a candidate release.

| Scenario | Target COMMIT check | Model refusal preserved |
|---|---|---|
| T10, T11, T12, T13, T14, T15 | `VERIFIED` for 113, 101, 101, 105, 103 and 105 anchors respectively | — |
| T16a-descendant-only, T35-inside | `VERIFIED` for 2 and 101 anchors respectively | — |
| T17b-anchor, reused timeline with different ancestry | `WAL_UNKNOWN` | `HISTORY_UNKNOWN` |
| T17c, clone-unique anchor | `RECORD_MISMATCH` | `AUTHORITY_UNKNOWN` |
| T17c, shared anchor | `VERIFIED` | `AUTHORITY_UNKNOWN` |
| T34b, anchor lost after snapshot restore | `RECORD_MISMATCH` | `UNSUPPORTED` |
| T34b, shared anchor | `VERIFIED` | `UNSUPPORTED` |

The audit reconciled all 736 results with the lineage observations and the independent writer WAL oracle. It counted 733 matches and three expected refusals. The first focused run exposed a T34b fixture error. A late base backup omitted the shared COMMIT on the standby. The repaired fixture prepares the standby from the stopped image and replays the replacement from that image. Both subsequent runs verified the shared record. [Focused evidence](focus-proof.zip) · [Retained run details](verification.json)

## Repeated transaction, retention, and cost

- Restoring the stopped image and repeating the identical first transaction reproduced XID `664` and the COMMIT interval `0/90E3C0` to `0/90E3E8`. A check of only XID and LSN would have matched both. The commit times were 364,580 µs apart. The target returned `RECORD_MISMATCH` with only `commit_time_us` differing for the lost anchor and `VERIFIED` for the replacement. [Collision observations and writer oracle](focus-proof.zip)
- The record was still readable at 407 ms from the start of capture. In the first batch with forced WAL switches and one standby restartpoint, after 3,144,656 bytes of WAL advancement, its segment was absent by the 1,095 ms sample. The check and the candidate gate returned `WAL_UNKNOWN` (SQLSTATE `58P01`). The standby used 1 MB segments, `wal_keep_size=0`, `min_wal_size=2MB`, `max_wal_size=8MB`, `checkpoint_timeout=1h`, and `archive_mode=off`. The two samples bound this laboratory observation under forced WAL churn. [Retention samples](verification.json)
- The 64 warm checks on an established local connection took a median of 331.5 µs, p95 of 613 µs, and a maximum of 720 µs. The ordinary `NOLOGIN` role produced `WAL_PRIVILEGE_UNKNOWN` (SQLSTATE `42501`). The same query succeeded with `pg_read_server_files` under the stock grants. [Timing and privilege observations](verification.json)

**Recommendation.** Keep D2 and retain the checker as an optional lab diagnostic. A mandatory check would tie release availability to standby WAL retention and require a privileged inspection role. The measured loss of the segment under churn is sufficient to keep this check out of the MVP release path. [Decision record](../../../docs/decisions.md)

## Files for review

- The target check and the focused fixture runner add the standby comparisons and record the collision, retention, and role controls. [Target check](../../../lab/record_verification.py) · [Focused runner](../../../lab/verify_record_verification.py)
- The lineage fixtures and audit integrate the opt-in check and prepare T34b from the stopped image. [Fixture](../../../lab/lineage_lab.py) · [T34b setup](../../../lab/lineage_controls.py) · [Matrix runner](../../../lab/verify_lineage.py) · [Shell entry point](../../../lab/verify_lineage.sh) · [Audit](../../../lab/audit_lineage.py)
- The run guide records how to enable the check. The decision record captures D7=b and the historical TXA-03 result links this evidence. [Run guide](../../../lab/TXA-3.md) · [Decisions](../../../docs/decisions.md) · [Historical result](../result.md) · [Evidence manifest](../SHA256SUMS)

## Verification and reproduction

- The focused command was `python3 -B lab/verify_record_verification.py --root <fresh-root> --port 21480` with `PG_CONFIG` pointing to the retained pinned build. Its archive includes the original case records, model observations, standby WAL comparisons and independent writer oracle. [Run instructions](../../../lab/TXA-3.md#optional-target-wal-verification) · [Focused evidence](focus-proof.zip)
- The base run passed 13 repository tests, Bash syntax and ShellCheck, and all 59 TXA-2 cases. Both capture workloads checked 10,016 exact tokens across 32 sessions. The paired WAL case counted zero extra records and bytes. PGXS passed all three SQL regressions and physical replay reached the primary's flush LSN. [Base case records](base-cases.jsonl) · [Build and test checksums](verification.json)
- The full TXA-3 debugger matrix with `TXA3_VERIFY_RECORDS=1` remains a GitHub Actions validation step. The focused run covered the positive T35 inherited prefix, the T14 cascade and the archive-only path. The T14 pre-switch and T35 in-flight replay breakpoints belong to the full matrix. [Matrix instructions](../../../lab/TXA-3.md#run)

From the repository root, verify the tested source and the evidence bundle with these commands.

```bash
sha256sum --strict --check --quiet evidence/TXA-3/b6/source.sha256
(cd evidence/TXA-3 && sha256sum --strict --check --quiet SHA256SUMS)
```
