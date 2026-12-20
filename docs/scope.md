# TXAnchor scope

Jan Suchánek is the sole project and development lead. He sets the scope and priorities and decides what to merge and release.

## First release

TXAnchor lets an application check whether a read on a PostgreSQL physical replica observes a particular committed write, including after a supported promotion. It combines a commit anchor, verified WAL ancestry, completed replay and a fresh read snapshot. Before returning the result, it checks that the replica's replay still belongs to the authoritative history. A later committed write can still change the value the application reads.

Start with PostgreSQL 19 on Linux x86-64, one deployment and one database. Cover explicitly armed top-level transactions that use supported WAL-logged DML, with local durability and one operator-designated authoritative writer lineage. The Python reference client opens its own connections to direct PostgreSQL node endpoints provisioned by the operator. Add session pooling or another connection mode only after its complete capture and read path passes a separate end-to-end proof.

The extension provides exact capture where feasible, versioned deployment- and database-bound tokens, bounded waits, explicit outcomes and restricted diagnostics. Build, install, upgrade and remove it reproducibly on the PostgreSQL release under test. Keep the lab reproducible with synthetic data, isolated database instances and recorded configuration.

Logical replication, multi-primary operation, unmanaged split brain, cross-database transactions, arbitrary transparent SQL, two-phase commit, session or transaction pooling, and non-replayable temp, unlogged, foreign or external effects are outside the initial scope. VM/storage snapshot restore and independent clones are unsupported in v1; divergent nodes are rebuilt from the operator-designated authoritative source. The reference guarantee concerns the nominated write and its read snapshot.

## Evidence for a release

- Prove exact capture for the supported set, including positive controls under concurrency and rejection of unproved or mixed effects.
- Prove that supported surviving anchors remain usable and that the read protocol gives zero false `SATISFIED` and zero false `DIVERGED` results in the executed matrix and bounded model.
- Verify bounded token handling, diagnostics without sensitive payloads, least-privilege SQL access and reproducible builds and tests. Record the tested PostgreSQL minor release and review internal API use for each minor release offered.
- Measure capture overhead and report it split into a fixed part per transaction, a variable part per write and an unpredictable part, together with the comparison conditions. Capture must add no extra WAL in core mode; report a miss of this condition or an inconclusive result.

If exact commits cannot be proved on the target build, Jan can narrow the supported set, approve a separately labelled watermark experiment, or stop the exact approach. A PostgreSQL core change would be a separate design decision. [Consistency contract](consistency-contract.md) · [Validation plan](validation.md) · [Decisions](decisions.md)
