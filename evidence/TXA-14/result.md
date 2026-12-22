# TXA-14 laboratory evidence audit

The revised independent auditors were verified against the source revision
`1ba3434f57634f0d398cbf560faa877ee5a91708` on 22 December 2026. The PostgreSQL
stock build was pinned to `REL_19_0` at
`5c839a2a08b9b87a349be97371fac6c5a2873b10`. The extension binary comes from the verified stock build of the base
revision. The tested revision has the same production C and SQL sources. The [manifest](final/manifest.json)
identifies the exact tested source and binary digests.

| Qualification | Observed result |
| --- | --- |
| Candidate matrix | 20 distinct seeds and 20 independent writer systems, 33,037 observed protected reads. Zero false `SATISFIED`, false `DIVERGED`, eligible refusals or outcome mismatches. [Audit](final/matrix-audit.json) |
| Independent lineage audit | 20 runs, separate T11 and T12 observations, 20 archived WAL proofs and 20 required debugger or startup log witnesses per relevant scenario. Zero incorrect decisions. [Audit](final/lineage-audit.json), [case counts](final/case-counts.tsv) |
| Direct stock and promotion groups | 39 asserted cases, 1,025 read observations, 1,000 transport cycles and four writer sessions. Zero cross-request disclosures. [Audit](final/direct-stock-audit.json) |
| Recorded evidence integrity checks | Two valid inputs passed. Five missing-evidence cases returned `BLOCKED` and eleven inconsistent-evidence cases returned `FAIL`. [Summary](final/offline-audit-summary.json) |
| Bounded model | 13 expected model outcomes, candidate 412 distinct states, 12 expected reachability and baseline witnesses. [Summary](final/model-summary.json) |
| Repository unit tests | 187 passed, three skipped, 190 total. |

The independently derived candidate outcomes match the runner totals. The
operator-declaration refusals before lineage validation are counted from the
recorded route observations. The audit requires the privately retained synthetic
WAL and log witnesses. The historical TXA-15 direct evidence passes the current
independent direct auditor. Its historical candidate archive lacks the newly
required segment witnesses and therefore returns `BLOCKED` under the new audit.
The original qualification remains associated with its recorded auditor.

The original observations, WAL segment witnesses, logs and recorded-evidence
integrity controls are retained privately. The public bundle contains the checked
aggregate results and source manifest. Verify the bundle with
`sha256sum --strict -c SHA256SUMS` from this directory.

## Re-audit

Run `python3 -B lab/audit_candidate_matrix.py <private-matrix>` and
`python3 -B lab/audit_lineage.py <private-matrix> --case-counts <case-counts-file>`
against the retained complete matrix on the recorded source revision. The audit
inputs and the public output have their own manifests. The result qualifies the
audit of the existing direct physical laboratory profile.

## Amendment — 22 December 2026

The first hosted direct-profile qualification of PR #25 passed production
capture, candidate installation, both direct groups and their independent
protocol audit, then failed in the focused record-verification fixture. That
fixture still used the previous signature of `fork_proof`. Revision
`00b1a1a4557e6950f6776b53c5ddae150157f667` passes the two already-recorded
archive cutoffs to the proof collector, and the focused B6 record-verification
suite passed on that exact source and pinned stock binary. The change is
limited to the focused fixture call. All 190 repository tests ran again,
with 187 passing and three skipped. See the [focused recheck](final/record-verification-recheck.json) and its [source manifest](final/record-verification-source.sha256).
