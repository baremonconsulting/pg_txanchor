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
