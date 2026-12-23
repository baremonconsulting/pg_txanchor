# TXA-23 bounded application-table qualification

The focused qualification completed on 23 December 2026 at source revision
`4aba53ea66b738278bc2c0199ffe236fc8245819`. Both builds used PostgreSQL 19.0, `REL_19_0` at
`5c839a2a08b9b87a349be97371fac6c5a2873b10`. The manifest identifies the
exact source, build and tool inputs. The stock and replay-barrier extension
binaries were built from identical native source inputs to this revision.

| Qualification | Observed result |
| --- | --- |
| Fixed application profile | 26 genuine committed application writes and 20 protected-read attempts. 16 `SATISFIED`, 2 genuine `DIVERGED`, 2 refusals without released rows. Zero false `SATISFIED` and zero false `DIVERGED`. [Audit](final/application-audit.json) |
| Application scenarios | INSERT, UPDATE, DELETE and later changes of the same key in both isolation levels, a bounded wait, two concurrent active writer transactions, lossless and lossy promotion, held-transaction refusal and in-flight replay refusal. |
| Independent oracle | Genuine origin COMMIT and heap tuple evidence, authoritative history, target replay and same-statement conservative snapshot horizon. 24 target WAL diagnostics verified, 4 optional diagnostics unavailable on inherited commits. All applicable origin, lineage and snapshot checks passed. |
| Original receipt protocol | 46 asserted cases, 1,032 protected reads and 1,000 transport cycles. Zero false `SATISFIED`, false `DIVERGED`, eligible refusals, outcome mismatches or cross-request disclosures. [Regression](final/receipt-regression.json) |
| Application model | All 16 TLC runs produced their expected outcomes. The candidate reached 2,184 distinct states, with six invariants holding, including publication safety. [Model audit](final/application-model.json) |
| Original receipt model | All 13 TLC runs produced their expected outcomes. The candidate reached 412 distinct states. [Model audit](final/receipt-model.json) |
| Repository tests and server diagnostics | All 196 Python tests passed. Scans of 44 log files found zero known or unknown crash diagnostics. |

An independent audit reproduced the application and receipt reports byte for
byte from a verified retained copy. The original observations and formal trace
logs are retained privately. The public bundle contains aggregate evidence,
[source checksums](final/source.sha256), [the manifest](final/manifest.json)
and [verification](verification.json). Verify it using `sha256sum --strict -c
SHA256SUMS` from this directory.

The laboratory proof covers a single bounded parameterized read over a fixed
application table with trusted capture ownership, eligible direct physical
connections and verified PostgreSQL 19.0 observations. The finite interval
crossing and comparison cases belong to the mathematical model. The same
source includes the full qualification entry point, which runs the new
application phases together with the other direct-profile suites. Its full
scheduled qualification is a separate run. See the [reproduction guide](../../lab/README.md#validate-txa-23)
and [model bounds](../../model/README.md#bounded-application-table-proof-txa-23).

## CI contract-test correction

The first [PR CI run](https://github.com/baremonconsulting/pg_txanchor/actions/runs/51245216971)
stopped at the TXA-52 changelog test. The additional development section
exposed its ambiguous selection of the first `Unreleased` heading. Revision
`027bcaa728324834b6da461ad16234be8733c902` selects the exact historical TXA-52
section and preserves its content assertions. All 196 repository tests passed
on that revision, with all tracked source files verified against manifest
SHA-256 `2e14417fe50ec97f72d5e06a1e751a70e22be5a8271c9064686849822684ee25`.
The shell checks also passed. The application and receipt evidence above
identifies the earlier, fully qualified functional source revision.
