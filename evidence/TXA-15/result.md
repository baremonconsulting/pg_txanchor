# TXA-15 direct-profile qualification

The shared qualification entry point completed on 22 December 2026 against
the clean `main` revision `97aa2dbd769743cb8838f76b3f179ecf587183e3`.
The runner is recorded at `5813731a6df496071642824c6cd625479c67c76f`.
Both PostgreSQL builds used `REL_19_0` at
`5c839a2a08b9b87a349be97371fac6c5a2873b10`. The stock build had debug
symbols and no assertions or injection points. The separate replay-barrier
build used assertions, injection points and the checked-in replay patch.
All 15 phases in the [generated report](final/report.json) passed.

| Qualification | Observed result |
| --- | --- |
| Production capture | 10,016 receipt commits and 10,016 application commits verified, 32 client sessions and 59 passing case records. PGXS and physical replay passed. [Capture audit](final/capture-audit.json) |
| Candidate installation | 11 passing cases for installation, upgrade, privileges and history. [Candidate summary](final/candidate.json) |
| Stock, promotion and replay-barrier direct protocol | 46 asserted cases, 1,032 protected reads and 1,000 transport cycles. Zero false `SATISFIED`, zero false `DIVERGED` and zero cross-request disclosures. [Direct audit](final/direct-audit.json) |
| Seeded candidate matrix | 20 seeds, 33,037 outcomes, zero false `SATISFIED`, zero false `DIVERGED` and zero eligible anchors refused. [Matrix audit](final/matrix-audit.json) |
| Production runtime | 64 exact anchors under load and 20 fault trials passed. [Runtime summary](final/runtime.json) |
| Bounded model | All 13 TLC runs passed their expected outcome. The candidate reached 412 distinct states with the required invariants holding. [Model audit](final/model-audit.json) |

The record verification suite and final source and binary checks also passed.
At the runner revision, all 174 repository tests and shell checks passed.

The [manifest](final/manifest.json) records the source revision, build
options, binary digests, driver, operating system and test inputs. The
[source manifest](final/source.sha256) identifies the tested extension
tree. The additional [verification](verification.json) records checks
of the compiler, applied patch, the verified second copy of 1,268 evidence
files and the byte-for-byte reproduction of both independent audit outputs.
The original raw observations remain in private evidence storage. Verify
the public bundle using `sha256sum --strict -c SHA256SUMS` from this
directory.

The first attempt completed the stock and production checks, then stopped at
barrier startup because the PostgreSQL `injection_points` test module was
missing. The entry point now explicitly builds and installs that module.
The complete qualification above ran again in fresh directories.

## Reproduce

Use the [shared qualification command](../../lab/README.md#qualify-the-direct-profile)
with `--source` pointing to a clean checkout of the recorded extension
revision and `--revision 97aa2dbd769743cb8838f76b3f179ecf587183e3`.
Use the runner revision and pinned PostgreSQL source named above. These results
qualify the direct physical laboratory profile, which uses synthetic receipts
as its read witness. The general application-table proof and release decision
have their own gates.
