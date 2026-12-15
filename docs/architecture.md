# Architecture and design decisions

## Scope and success criteria

Recover the current state of transactions from versioned CDC, reconcile against a separate legacy control extract, and release financial reporting marts only after successful controls. Financial amounts are integer cents. This sample models three currencies without FX conversion; never combine their monetary totals.

## Data flow

1. The deterministic generator writes account and customer snapshots, JSONL CDC partitions, fixture manifest, and independently calculated final-state legacy control totals.
2. Bronze stores each raw line, SHA-256, batch identity and immutable manifest. A manifest with the same name and changed hash is an error, not a replacement.
3. Contract validation normalizes timestamps to UTC and rejects invalid accounts, currency mismatches, missing identifiers, bad versions, unsupported operations or non-integer amounts. Registry keyed by event_id compares canonical payload hashes.
4. Silver keeps one current row including tombstones per transaction ID. The highest accepted source version wins. Same-version conflicting business state and event-ID collisions are quarantined; late records cannot overwrite newer state. A DELETE may precede its INSERT without reviving it later.
5. Legacy controls at (day,currency) grain are compared against independent SQL aggregation of all current POSTED transactions. Full key union ensures missing and unexpected groups cannot be ignored. Quality checks validate batch accounting, dimension match cardinality, and active amounts.
6. Gold publication is an atomic transaction: rebuild transaction fact, verify row conservation, refresh currency-day and channel-segment marts. When controls fail, the published tables remain untouched.
7. Report exports include reconciliation, batch audit, quarantine reason counts and dashboards. If publication is blocked, report labels state clearly that Gold is prior published state.

## Why these choices?

| Decision | Reason | Tradeoff |
|---|---|---|
| Source version, not event arrival timestamp | Late messages cannot clobber newer state | Requires reliable per-key source version |
| Event registry plus manifest | Separates transport deduplication and batch idempotency | Registry grows; retention requires policy |
| Retained tombstone | Prevents stale replays from resurrecting a delete | Retention tied to replay horizon |
| Integer cents per currency | No floating rounding drift | Requires explicit base unit and FX policy |
| SCD2 customer history | Historical reports preserve segment at transaction date | New dimensions require rebuilt versioned snapshot in reference |
| Exact legacy reconciliation | Detects silent migration loss or drift | Controls must be independently trusted |
| Transactional Gold rebuild | Readers never see half-published marts | Full refresh not ideal at very large scale |
| Synthetic fixture | Safe reproducibility | Cannot infer production throughput |

## State and failure matrix

| Failure | Detection | Behavior |
|---|---|---|
| Identical repeat event ID | Registry hash match | Count duplicate; no state effect |
| Same ID, changed payload | Registry mismatch | Quarantine |
| Lower version | Compare Silver source_version | Count stale; no write |
| Same version, differing state | State hash mismatch | Quarantine |
| Invalid contract or bad JSON | Boundary checks | Bronze retained and quarantine row |
| Same batch filename changed | Manifest checksum | Abort; no overwrite |
| Missing or unexpected legacy group | Key union | Gate blocked |
| Quarantine rate exceeds policy | Audit ratio | Gate blocked |
| Missing or overlapping customer lookup | Cardinality SQL | Gate blocked |

## Scaling roadmap

Use object storage for Bronze, checkpointed ingestion and immutable manifests, Delta tables with transactional merge and partition pruning, distributed audit and quarantine, and dedicated reconciliation controls. At scale avoid per-event SQLite operations; maintain a separate event hash registry and enforce bounded replay retention. Use Delta expectations or unit/data tests; optimize file sizes with platform-supported maintenance. Consider incremental Gold partitions and controlled cutover with dual-run checks, plus monitored source lag. These are architecture recommendations, not deployed components.

## Data privacy

All IDs and values are synthetic. Do not use employer data, customer identifiers, real account numbers, credentials, or confidential schemas. Cloud access should be least privilege, scoped to development storage and secrets outside source control.
