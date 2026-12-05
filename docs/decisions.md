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

5. Use the token v2 format proved in B5. Reject the unsupported v1 format with a typed outcome.
6. Validation without `pg_read_all_stats` through the extension's C path (T25a). Decide how both replay pairs are sampled and prove it with T35; see B10.
7. A bounded history parser inside the backend. Malformed input must not raise FATAL. Re-run T16–T16d against the C implementation.
8. `SECURITY DEFINER`: record the rationale in `docs/` (today it is one sentence in `lab/README.md`) and set `search_path = pg_catalog, pg_temp`. Grant the client API to a NOLOGIN role and diagnostics to a separate administrator role. Role names must not start with `pg_`.

**TXA-7**

9. Re-run G1-C2 and G1-C3 against the C validator.
10. Vary the fork placement (page and segment boundaries), add concurrent write load and run the branch-identity controls in more than one seed.

**TXA-8**

11. Measure "no extra WAL in core mode" on the capture mode chosen in D5.
