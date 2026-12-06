# TXAnchor decisions

| ID | Decision |
|---|---|
| D1 | Public repository led by Jan Suchánek, under the PostgreSQL License. |
| D2 | Narrow MVP. VM or storage snapshot restore and clones are unsupported. The operator designates the authoritative branch together with PostgreSQL timeline history. Divergent nodes are rebuilt from the authoritative source. No external epoch or fencing service in the MVP. |
| D3 | v1 supports direct PostgreSQL connections only. Session and transaction pooling can be added only after a separate end-to-end proof. |
| D4 | A release requires Jan's explicit manual GO after TXA-9 and a review of the evidence. Green CI never releases. |
| D5 | `A` allows INSERT, UPDATE and DELETE on ordinary permanent heap tables free of user triggers, rules and partitioning. With `D5-FK=prove`, foreign-key cases qualify after a separate successful proof. |
| D6 | Use `D6-ancestry=digest`, `D6-start=yes`, `D6-time=yes` and `D6-when=before-TXA-4`. Token v2 carries the ancestry digest, COMMIT start LSN and commit time. |
| D7 | `b` runs a time-bounded laboratory spike for optional target WAL verification using v2 tokens. The MVP scope for clones and snapshot restore follows D2. |
| P1 | The copyright notice is `Copyright (c) 2026, Baremon s.r.o.`. |

## Carried-over acceptance items

**TXA-4**

1. The release decision requires an explicit covering verdict from the observation before the snapshot. `release()` verifies that verdict and checks both replay positions at release. [TXA-4 evidence](../evidence/TXA-4/result.md)
2. Specify and prove where the operator's authority declaration (authoritative history and eligible endpoints) is stored, who may change it and how a change during a read is detected (T18, T25b, T32, T36).
3. Define the production endpoint identity check. The direct reference client authenticates a provisioned node-specific TLS identity and keeps the physical connection bound through result release.
4. Token transport uses the format decided in D6.

**TXA-6**

5. The validator and client use the bounded v2 exact token. Both return `UNSUPPORTED` for bounded v1 tokens.
6. The C validator samples completed and latest-started LSN and timeline pairs and rechecks them after reading history. T25a exercises restricted roles and T35 exercises replay before completion is published.
7. The validator uses the local bounded backend history parser. The T16 cases exercise missing, malformed, conflicting and descendant-only history under live PostgreSQL recovery.
8. The synthetic receipt writer uses a qualified target and a pinned `search_path = pg_catalog, pg_temp`. The client and diagnostics interfaces use separate designated NOLOGIN roles. [Database privileges](architecture.md#database-privileges)

**TXA-7**

9. Re-run G1-C2 and G1-C3 against the C validator.
10. Vary the fork placement (page and segment boundaries), add concurrent write load and run the branch-identity controls in more than one seed.

**TXA-8**

11. Measure "no extra WAL in core mode" on the capture mode chosen in D5.
