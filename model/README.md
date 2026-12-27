# Bounded TXA v2 validation

[TLC](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4) explores every reachable state of [TXAnchor.tla](TXAnchor.tla) under its finite scenarios. Select a mode through the TLC configuration. The [runner](../lab/verify_model.py) checks the candidate invariants, positive reachability and counterexamples from the four comparison modes. Each witness run checks the named invariant violation and stores the trace. The candidate safety run requires an empty state queue and no invariant violation.

| Bound | What the model explores |
| --- | --- |
| Histories | Two timelines and three physical histories. The second timeline can contain the parent prefix through either of two complete records. An independent peer can reuse timeline 2 with another history. |
| Records | Six identities with fixed COMMIT intervals. The parent has two durable records and can lose a third, acknowledged before flushing, to a crash. Promotion inherits one or two records and adds one durable child COMMIT. |
| Capture | One pending slot. Parent arm, commit, flush and take are separate steps. Wrong-request retrieval consumes the slot. The lifecycle scenario permits rollback and a second take. Child commit, flush and take are grouped. |
| Replay | One reader. Replay start, commit visibility and completion publication advance in that order. At most one replay record is in progress. |
| Read and lease | One request per scenario, with a second attempt after a backend replacement. A request can wait for covering replay and use either READ COMMITTED or REPEATABLE READ. One policy change or physical role or backend change can interleave with validation, the snapshot and release. |
| Exclusions | Operator provisioning marks clones and same-timeline rollback as unsupported. Reused history is unknown to the candidate. A lost asynchronous write lacks a genuine exact token. |

The model represents records with exact identities, ranges and branch membership. The protocol reads modeled history and paired replay positions. The independent oracles check actual record sequences in the validated prefix, snapshot and authoritative durable history. They also check continuous authority and backend identity and require a durable original COMMIT excluded by a known fork for `DIVERGED`.

The numeric-only mode can accept a lost write. Strict timeline equality can miss an inherited write and can accept a reused timeline. Local ancestry can accept a stale old branch. A completed-only release check can accept a snapshot in which an incompatible COMMIT has become visible while completion remains unpublished, as in T35. The candidate reaches the corresponding refusal and releases eligible inherited, post-WAIT and freshly revalidated reads.

The model assumes trustworthy operator designation, valid physical replay and the PostgreSQL ordering between replay and visibility. The live matrix checks byte-level COMMIT boundaries, timelines and replay statistics. TLS authentication, connection object identity, SQL transaction handling and C history parsing are exercised by the live suites. Model bounds apply to its proof of the read and capture sequence. [Validation commands](../lab/README.md#validate-txa-7)

## Bounded application-table proof (TXA-23)

[TXAnchorApplication.tla](TXAnchorApplication.tla) keeps the actual application
write sequence, snapshot membership and authoritative record history in the
modeled environment. The protocol reads the delivered exact token, authority
and lease observations, and paired replay positions. Independent safety
invariants check snapshot membership, authoritative-prefix membership, genuine
excluded commits and absence of released rows on refusal. The model assumes
a trusted token origin and the physical replay and visibility ordering.

The finite scenarios use eight commit identities, two timelines, one reader,
one read attempt and at most one replay record in progress. Both supported
isolation levels, later updates and deletes, covering WAIT, promotion and
authority or backend changes are explored. Reachability checks require
positive reads, genuine divergence and an in-flight replay refusal. The
interval-crossing case is abstract. The comparison modes are confined to
this finite model. The live laboratory proof has its own independent audit
of genuine commits and application results. [Validation commands](../lab/README.md#validate-txa-23)

### Issuing lineage (TXA-59)

Two scenarios issue their token on the second timeline. Two writers were
promoted from the same record, so the first commit of each has the same
timeline, fork point, ancestry and interval. One promotion is designated:
it is the authority and the reader replays it. Its token is released after
a covering WAIT. The token of the other promotion is the negative input.
Its commit is not in the history that the reader replays, and no position
in it differs from the token of the designated promotion.

A token carries the lineage incarnation that the declaration supplied for
its timeline when it was issued. The protocol compares that value with the
one the authority supplies for the timeline before it uses a position of
the token, and answers `AUTHORITY_UNKNOWN` when they differ. With the
comparison the six invariants hold for both tokens, and the sibling's token
is refused after replay has passed its end position. The `unbound`
comparison mode leaves the comparison out. There the sibling's token is
released from a snapshot without its commit, which violates `SnapshotSafety`.

The incarnations are constants of the model, one for each branch. That an
operator gives every branch its own value is an assumption. A reader that
replays the excluded promotion and a writer restored on its own timeline
are not inputs of this model. [Validation commands](../lab/README.md#validate-txa-59)
