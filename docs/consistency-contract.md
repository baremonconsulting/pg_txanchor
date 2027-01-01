# Consistency contract

The following contract describes the intended PostgreSQL behaviour. The acceptance evidence comes from the target build and topology. [Scope](scope.md) · [Validation plan](validation.md)

## Guarantee and assumptions

A read returned as `SATISFIED` uses a fresh snapshot that includes the committed effects represented by its exact anchor on the verified authoritative physical history. A watermark describes a required prefix. Later writes can change a value observed by the read. The guarantee applies to the nominated write dependency.

Assume valid physical replication, durable local commits, one operator-designated authoritative writer lineage, trusted PostgreSQL timeline history and a direct physical backend that the client keeps bound through the read. Both the write and the read use the protocol. VM/storage snapshot restore, independent clones and rejoining divergent nodes are unsupported in v1; rebuild such nodes from the authoritative source. If any prerequisite is unproved, return a refusal.

The operator provisions direct writer and standby endpoints and confirms that each route reaches the named PostgreSQL node directly. The reference client opens its own authenticated connections to these endpoints. Refuse pool routes and undeclared endpoints before arming a write or validating a token. A stable backend can also be observed through a session pooler. A transparent route misdeclared as direct is outside the supported deployment.

## Anchor, history and target

- An exact anchor identifies a deployment, physical system and database incarnation, the operator-designated writer lineage, the originating timeline and the exact top-level COMMIT record. Bind the top-level FullTransactionId and record end. The validator must establish the whole record interval with proven capture data or a verified reference to that record. Tokens carry their version and kind. A watermark has prefix semantics.
- The operator supplies the current authoritative writer identity and complete PostgreSQL timeline history for supported promotions. The validator proves ancestry and inherited record intervals from that history. Snapshot rollback, independent clones and ambiguous or reused histories are outside v1 and return an unknown or unsupported outcome; they never become eligible through a synthetic epoch service.
- On the verified node and direct session, use the last completed replay timeline and end LSN to prove coverage. To check eligibility after reading, also observe the timeline and end LSN of the latest WAL record whose replay has started. That position includes a record still being applied and bounds the WAL effects the snapshot could have observed. Map each observation to the operator's declared authoritative history. Writer fallback is outside v1 unless separately proved.

## Acceptance sequence

1. Check the token version, size, kind, provenance, deployment and database before using its LSN. Resolve the target's identity and its current authority evidence.
2. Match the target's completed position and branch chain to the authoritative prefix. Each boundary up to that position must agree. Compare LSNs within the proven lineage. For an exact anchor the whole COMMIT record and origin segment must be inherited at the completed position. A record ending exactly at a fork can count when its entire interval belongs to the inherited prefix. A stale target beyond the authoritative switchpoint is ineligible even if the write is present.
3. If compatible replay is behind, optionally use a bounded, top-level PostgreSQL 19 `WAIT` outside a transaction block. Finish any client-owned transaction used for the preliminary checks first and keep the same verified physical backend. A caller-owned transaction that cannot be left is ineligible for this wait path. After the wait, observe the actual role, completed replay, lineage and operator-declared authority again. Proceed only when the new observation covers the anchor or watermark. [PostgreSQL 19 WAIT](https://www.postgresql.org/docs/19/sql-wait.html)
4. Acquire the protected read's fresh snapshot after the covering observation. Pin the authenticated direct connection and node/backend through validation and the read. For READ COMMITTED, validate in a separate earlier top-level statement. For REPEATABLE READ, validate in an earlier transaction and start a fresh read transaction on the same verified session. Hot standbys do not support SERIALIZABLE. A reconnect or backend replacement requires fresh validation; pooled connections are unsupported in v1.
5. Hold the result until the same node, role, timeline and operator-declared authority have been rechecked. After the protected read, verify that replay through the latest started record still belongs to the authoritative prefix. A stale standby can start applying WAL beyond the fork on the same timeline, and a COMMIT can become visible before its replay is published as complete. Discard the result with `TOPOLOGY_CHANGED` if replay has left the prefix. Refuse the result if eligibility cannot be re-established. Concurrent topology changes that cannot be observed reliably are outside v1.

## Outcomes

| Outcome | Meaning |
|---|---|
| `SATISFIED` | The read completed the full supported protocol. |
| `BEHIND` | Compatible lineage, with insufficient completed replay. |
| `DIVERGED` | Verified authoritative fork and lineage positively exclude the complete record of a genuine exact anchor. |
| `NOT_COVERED` | A watermark lies outside the proven prefix, so it carries no conclusion about any particular COMMIT. |
| `HISTORY_UNKNOWN` or `AUTHORITY_UNKNOWN` | The history, identity or authority evidence is missing, ambiguous or malformed. |
| `TOPOLOGY_CHANGED` | Target eligibility was lost during the protocol. |
| `INVALID_TOKEN` or `CLUSTER_MISMATCH` | Token validation or deployment/database membership failed. |
| `UNSUPPORTED` | The operation or connection mode is outside the supported contract. |
| `TIMEOUT` or `CANCELLED` | An expected wait outcome prevented a guaranteed read, or the time of the request ended before its result was determined, or too little of it was left to start. |
| `REJECTED` | The client did not start the request: its queue or its bound on connections was full, or the client object was closed. |

An uncertain COMMIT acknowledgement is a separate unknown write outcome. The reference capture client checks the PostgreSQL command completion tag before treating COMMIT as acknowledged. An acknowledged rollback represents a failed write. A confirmed commit without an eligible token yields `COMMITTED_NO_TOKEN`; an interrupted COMMIT without an acknowledgement yields `COMMIT_UNKNOWN`. An acknowledgement that does not belong to the armed transaction is no better than none: a COMMIT that PostgreSQL acknowledges with a warning because no transaction was open, and a COMMIT after which the backend knows no result of the request, yield `COMMIT_UNKNOWN` as well. So does an error in answer to COMMIT, for example of a deferred constraint. Retry a non-idempotent write only after establishing its actual outcome. On other errors, recover the connection and revalidate before relying on it.

## Invariants and model

An accepted read has completed coverage, a fresh snapshot and continuous authority. The post-read observation must bound the snapshot's possible WAL effects within the authoritative prefix. A `DIVERGED` result also requires the original binding and authority revision to remain valid. One logical request owns each reference-client session until its result is determined. That is the last look at its deadline, after every check that can refuse the result. A result that was determined in time stays valid when its caller gets it later. A concurrent request on that session receives `UNSUPPORTED`. A rollback cannot produce a usable anchor. A consumed token cannot be exposed to a later logical request. A surviving inherited exact record remains eligible after its replay on an authoritative target. An asynchronous crash loss and a verified divergent fork have distinct outcomes. Future token combination must preserve the full set of dependencies across histories.

Model finite writers, PostgreSQL timelines, committed record intervals, durable and replay prefixes, snapshots, anchors and the operator-selected authoritative writer in TLA+. Include commit, flush, promotion, crash, reconnect, operator authority change and the read steps. Distinguish replay start, commit visibility and publication of completed replay. Exercise a completed-only eligibility recheck alongside the numeric-only, strict timeline equality and local-ancestry-only baselines. Treat clone and same-timeline rollback as unsupported negative inputs that must never produce `SATISFIED`. Record the bounds and map the model's assumptions to the implementation and tests. [Architecture](architecture.md) · [Validation plan](validation.md)
