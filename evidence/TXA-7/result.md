# TXA-7 validation evidence

Date 2026-12-06. Candidate 0.5.0 at commit `b1071e53de75e24e3dd6a75079d5160d8dbf4f2a`, tree
`caf291aa251022e18d7777697f42abb9312e7649`. PostgreSQL 19.0 was built from `REL_19_0` at
`5c839a2a08b9b87a349be97371fac6c5a2873b10`. The [build identities](final/builds.json) record the
server, WAL decoder and extension binaries used by the stock, replay-barrier
and production runs. The validation targets Stage 1 of CHOBOT with a direct
physical backend and exact TXA v2 tokens.

| Gate | Verified result |
| --- | --- |
| G1-C1 | 10,016 controlled receipt commits and 10,016 application DML commits. Each cohort used 32 physical writer sessions. The full audit matched 20,102 exact anchors to WAL across 20,176 attempts and counted 74 expected refusals. The four T12a/T12b recovery witnesses and the T06/T06b durability controls passed. |
| G1-C2 | 20 seeds from 43002 through 43021, with at least 100 tracked tokens per core case per seed. The C validator and TLS reference client had 33,037 outcomes, 16,758 exact receipts and 1,430 verified divergent records. The independent audit found zero false `SATISFIED`, zero false `DIVERGED` and zero eligible anchors refused. |
| G1-C3 | Each seed exercised lossless and lossy promotion, multihop replay, cascading, archive-only recovery, incomplete and conflicting history, reused timelines, replaced databases and unsupported authority inputs. Forks landed at an interior WAL page end in 7 seeds, before a segment boundary in 7 and after a segment boundary in 6. Two concurrent writer sessions committed in each capture interval. |
| G1-C4 | 46 asserted stock and replay-barrier cases and 11 targeted installation, permissions and C history cases passed. The direct suite checked 1,032 reads. All three PGXS regressions and physical replay passed. |
| G1-C5 | 1,000 one-use capture-to-protected-read cycles passed, with four physical writer sessions and both supported isolation levels. |
| G1-C6 | Independent writer WAL, retained target WAL, receipts, history and both replay pairs were reconciled with client outcomes. The run summaries, content hashes and commands below identify the evidence. |

The numeric-only baseline accepted 1,430
lost-record observations with missing receipts, with at least one per lossy
case in every seed. At the T35 gate, the held snapshot could see the post-fork
marker despite completed replay still reporting the inherited prefix. Rechecking
completion alone would have accepted 2,029
of those attempts. The C replay pair agreed with the independent oracle and
the client withheld every affected receipt.

The assertion-free production run recorded 1,968
ledger transactions from 4 pgbench sessions and 8
autovacuum runs on the hot account table. 263 SQL
transactions committed during capture. All 64 captured reads
matched WAL and the exact application receipt. Twenty seeded trials selected
barriers around WAIT, snapshot and release for policy changes, backend
termination, promotion, replay resume and bounded timeout.

TLC explored 412 reachable candidate states with all five invariants
holding. The witness runs reached inherited, post-WAIT and reconnected reads,
genuine divergence, asynchronous loss refusal, the one-use lifecycle and the
in-flight refusal. The four comparison modes produced five counterexamples
including both directions of strict timeline equality. The
[model bounds](../../model/README.md) identify the modeled behavior and its
assumptions. Performance measurement belongs to TXA-8. The direct-profile
release decision belongs to TXA-9.

The T27 prefix oracle produced `NOT_COVERED`. The candidate wire parser
refused the unissued watermark kind with `INVALID_TOKEN`. Unsupported clones
and same-timeline rollback use the unprovisioned-route controls. Support relies
on the operator's designation of the writer and eligible direct endpoints.

## Reproduce

Use the [lab prerequisites and TXA-7 commands](../../lab/README.md#validate-txa-7).
Set `PG_CONFIG` to the clean production installation for exact capture, PGXS,
direct transport and the seeded runtime. Point the replay-barrier run at the
instrumented installation built from the same PostgreSQL source plus
[the replay-barrier patch](../../lab/txa4-replay-barrier.patch). Use fresh
directories in `TXA7_ROOT` and free port blocks. Set `TXA7_CANDIDATE_MANIFEST`
to a manifest of the source tree used for the C and direct suites,
`TXA7_PRODUCTION_CONFIG` and `TXA7_BARRIER_CONFIG` to the two `pg_config` paths,
and `TXA7_PGBOUNCER` to the PgBouncer executable.

```bash
export PG_CONFIG="$TXA7_PRODUCTION_CONFIG"
export LAB_ROOT="$TXA7_ROOT/capture"
export PRIMARY_PORT=24500 STANDBY_PORT=24501
./lab/start_lab.sh
./lab/verify_exact_capture.sh
PGHOST=127.0.0.1 PGPORT="$PRIMARY_PORT" make installcheck PG_CONFIG="$PG_CONFIG"
./lab/verify_replay.sh
./lab/stop_lab.sh

python3 -B lab/verify_candidate.py --root "$TXA7_ROOT/candidate" --port 24545 \
    --source-manifest "$TXA7_CANDIDATE_MANIFEST"
python3 -B lab/verify_direct_protocol.py --root "$TXA7_ROOT/direct" --port 24570 \
    --mode stock --pgbouncer "$TXA7_PGBOUNCER" --cycles 1000 \
    --source-manifest "$TXA7_CANDIDATE_MANIFEST"
PG_CONFIG="$TXA7_BARRIER_CONFIG" python3 -B lab/verify_direct_protocol.py \
    --root "$TXA7_ROOT/barrier" --port 24620 --mode replay-barrier \
    --source-manifest "$TXA7_CANDIDATE_MANIFEST"
python3 -B lab/audit_direct_protocol.py --stock "$TXA7_ROOT/direct" --barrier "$TXA7_ROOT/barrier" \
    --source-manifest "$TXA7_CANDIDATE_MANIFEST"
```

[Capture audit](final/capture-audit.json) · [Direct protocol audit](final/direct-audit.json) ·
[Seeded matrix audit](final/matrix-audit.json) · [Per-seed results](final/matrix-results.json) ·
[Replay witnesses](final/replay-witnesses.json) · [Production workload and fault results](final/runtime-audit.json) ·
[TLC audit](final/model-audit.json) · [TLC traces](final/model-witnesses.txt.gz) ·
[Failed fixture attempts](failures/summary.json) · [Evidence hashes](SHA256SUMS)

## Amendments

On 6 December 2026, [the first PR CI run](https://github.com/baremonconsulting/pg_txanchor/actions/runs/47698149808)
stopped in T15 because the base lineage fixture lacked the replay-pause method
used for archive inspection. The base fixture now provides the same pause and
confirmation used by the direct client fixture. The archive-only case uses
that operation after verifying replay through the expected record.
