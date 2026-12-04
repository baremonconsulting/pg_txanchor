# TXA‑03 WAL lineage and authority proof

**G1-C2 and G1-C3 passed for the direct loopback lab topology on PostgreSQL 19.0.** The matrix ran seeds 41031–41050 against 20 independent writer systems. Each core scenario ran 20 times and tracked at least 100 anchors or linked watermarks in each run. The audit matched 2,415 original exact tokens and found zero false `SATISFIED` and zero false `DIVERGED` results. [Audit](audit.json) · [Case counts](case-counts.tsv)

## Surviving and lost writes

| Case | Expected and observed result |
|---|---|
| T10 | The lossless promotion inherited all old COMMITs. The eligible following standby returned their matching receipts. |
| T11 | The promoted server received only the old WAL prefix through the last common COMMIT. The archive containing the lost records was outside its recovery sources. The eligible standby verified inherited records and classified all 279 lost anchors across the 20 runs as `DIVERGED`. The numeric baseline accepted each of those 279 missing receipts. |
| T12 | The fork COMMIT ended inside a segment. Both copies produced the same `pg_waldump` record and the copied bytes matched the original TLI 1 interval. In seed 41031, the record spanned `0/A27518` to `0/A27540` and was also present in the segment named for TLI 2. |
| T13 | The downstream standby followed a second promotion to TLI 3. It proved both inherited intervals against real receipts and kept rejecting the lost TLI 1 suffix. |
| T14 | The downstream used the intermediate standby as its WAL sender. At the gate before replay published the first child record, its receiver was on TLI 2 while both recorded replay pairs remained on TLI 1. It then applied the child history and verified the inherited receipts. |
| T15 | The archive-only standby reached TLI 3 and verified the same surviving and lost outcomes with an inactive WAL receiver. |
| T27 | All 2,031 distinct conservative watermarks outside the inherited prefix returned `NOT_COVERED`. Their linked exact receipts survived. |
| T35 | The old standby qualified while it remained inside the inherited prefix. After the marker COMMIT became visible and before completion was published, all 2,031 completed-only comparisons would have released the reads. The started-replay check returned `TOPOLOGY_CHANGED` for all of them. The old standby also remained ineligible after completed replay advanced past the fork. The same surviving receipts succeeded on the promoted writer's eligible standby. |

In T35 seed 41031, completed replay was `(0/A27540, 1)` and started replay was `(0/A27568, 1)`. The first pair equalled the authoritative fork. The second ended at the out-of-prefix marker COMMIT. The marker was present in the protected snapshot and a separate backend observed the same replay pairs. The probe stopped only the disposable startup process on pinned PostgreSQL code. Both debugger gates were verified in all 20 runs. [Retained WAL and debugger audit](retained-wal-check.json)

## Branch identity controls

- **T16 and T16a–d** checked missing history, a complete descendant file with an absent separate ancestor file, an unproved interval, malformed syntax, unordered timelines and conflicting switchpoints. The complete descendant history verified the inherited TLI 1 and TLI 2 receipts. Every incomplete or conflicting input returned `HISTORY_UNKNOWN` and the observation session remained live.
- **T17a–c** used an independent system, timelines reused with different switchpoints, and independently promoted clusters with byte-identical history. The independent system returned `CLUSTER_MISMATCH`. The different switchpoints returned `HISTORY_UNKNOWN` even though both numeric and strict-TLI baselines accepted the missing commits. The identical-history clone returned `AUTHORITY_UNKNOWN` for the unique anchor and for the shared ancestor receipt. The operator designation supplies the endpoint membership that PostgreSQL's timeline values cannot establish on their own.
- **T23, T34 and T34b** exercised an attempted divergent rejoin, a replacement database with the same name and a storage snapshot restored on the same timeline. The rejoined node was excluded after its replay passed the authoritative fork. The replacement database had a different OID and returned `CLUSTER_MISMATCH`. The restored same-timeline copy was excluded even after advancing past the lost commit's LSN.

The operator explicitly nominates the authoritative writer and direct endpoints. Snapshot-restored copies, independent clones and divergent rejoin paths are outside the supported topology. Rebuild such nodes from the authoritative source. This package establishes the evidence for the lineage probe. TXA-04 covers the client protocol, including general WAIT, session replacement and snapshot races.

## Reproduction and review

- The stock PostgreSQL build used `REL_19_0` at `5c839a2a08b9b87a349be97371fac6c5a2873b10` with assertions and debug symbols. The TXA-2 extension source and SQL remain identical to `main` at `67fd26c89955a8068880bf936584fac02d96caa6`. [Build identity](build-identity.txt) · [Validated source manifest](source.sha256)
- All nine repository unit tests, Bash syntax and ShellCheck passed. Both PGXS tests passed on a fresh isolated primary using the same installed extension. [PGXS log](pgxs-installcheck.log) · [PGXS invocation](pgxs-azure.sh)
- Extract `azure-proof.tar.gz` into an isolated directory and run `python3 -B lab/audit_lineage.py <extracted-directory>/matrix` from the repository. The archive also contains the exact Azure invocation, original run log, raw case records, branch history fixtures, debugger logs, WAL hashes and failed development logs. Both the extracted inventory and a fresh audit were checked after transfer. [Proof archive](azure-proof.tar.gz) · [Run instructions](../../lab/TXA-3.md)
- The 20 final lab directories and the failed fixtures remain under `/home/azureuser/txa3-lineage.j1ykgI`. All final servers and the isolated PGXS server were stopped. A separate Azure check matched 346 WAL and history hashes and reproduced 20 earlier tail slices from the extended archive copies. [Hash verification command](verify-retained-wal.py) · [Hash verification result](retained-wal-check.json)

## Lessons learned

The debugger can optimize out local record variables. The final gate uses published shared replay fields and confirms the result in SQL. Signal delivery is passed through GDB, so a configuration reload cannot substitute for a breakpoint hit.

Once a promotion candidate catches up by streaming, its earlier partial archive must stop serving the streamed tail. One development run restored an older bounded segment and PostgreSQL stopped the promotion with an invalid WAL page header. The final lab reloads the relay and cascade to streaming only before the next promotion and keeps a separate archive-only fixture. The archive includes the stopped run and the successful correction.
