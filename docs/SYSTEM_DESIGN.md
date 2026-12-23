# ShopStream: System Design

> **Status:** implemented and deployed to an Azure Databricks dev workspace (1 Dec 2026) · **Owner:** Srinivasa Reddy Medagam
> **Reading guide:** values marked **Measured** come from runs in this repository. Values marked **Design target** are the sizing and service levels this design is built for. They have not been load-tested at production scale.

<p align="center"><img src="images/system_design.svg" alt="ShopStream system design" width="100%"/></p>

## TL;DR

| | |
|---|---|
| **What** | One governed lakehouse fed by 6 kinds of source (log-based CDC, streams, APIs, JDBC, files, ADF), on Azure Databricks + Delta Lake + Unity Catalog |
| **Hardest problem** | Applying millions of changes **correctly** when events arrive twice, late or out of order |
| **Core idea** | At-least-once transport + **sequence-guarded idempotent MERGE**: re-delivered and stale events become no-ops |
| **Safety net** | Immutable Bronze (replay anything), quarantine (never drop), **publish gate** (never serve bad data), version bookmarks (restore in minutes) |
| **Proof** | **Measured:** 5.1M events at ~389K/s, 0 mismatches; replay of 1.33M events changed 0 rows; 16/16 tasks green on Azure |
| **Scale path** | ×10 by partitions + autoscale; ×100 by domain-split streams. The correctness contract never changes |

---

## 1. Context

An e-commerce business runs on systems that change at different speeds and fail in different ways:

- an OLTP database mutates orders in place;
- a clickstream re-delivers, reorders and corrupts events;
- partner APIs rate-limit and paginate;
- partner SQL databases expose only rowversions or Change Tracking;
- files change schema without notice.

Finance, operations and product need **one trusted, current and auditable** view: revenue by hour, order lifecycle, customer history as it was at the time, and live funnel metrics.

## 2. Goals and non-goals

| Goals | Non-goals |
|---|---|
| Exactly-once *results* for every CDC change, even under re-delivery, reordering and replay | Exactly-once *delivery* end to end (not needed when writes are idempotent) |
| Full history of customers and products (SCD2), with point-in-time correct facts | Sub-second operational serving (this is analytics, not an OLTP read path) |
| Consumers never see unvalidated data | Replacing the source systems of record |
| Any table can be rebuilt from retained raw data | Cross-region active-active (DR is restore-based, see §10) |
| Platform deployed and promoted as code, with no long-lived secrets | |

## 3. Requirements

### Functional
1. Ingest six source types with the pattern that fits each: log-based CDC, event streams, REST, JDBC watermarks, file drops and metadata-driven copies.
2. Apply CDC in **source order** (by LSN) with insert, update and delete semantics.
3. Maintain SCD1 current state and SCD2 history. Re-link late-arriving dimensions.
4. Produce a Kimball star schema, streaming window aggregates and a governed semantic layer.
5. Quarantine invalid records with the reason and the raw payload, and allow replay after a fix.
6. Gate publishing to downstream systems on data-quality, integrity and freshness checks.

### Non-functional: service levels

| SLI | SLO (design target) | How it is measured |
|---|---|---|
| Freshness `silver.orders` | ≤ 30 min, 99% of 15-min checks | `20_freshness_checks.py` → `ops.freshness` |
| Freshness `silver.clickstream` | ≤ 15 min | same |
| Freshness `gold.fact_order_items` | ≤ 120 min | same |
| Correctness | 0 duplicate keys, 0 SCD2 overlaps on every published run | publish gate (`17_dq_gate.py`) |
| Completeness | input = Silver + quarantine + malformed (no silent loss) | integrity checks (`26_…`) |
| Recoverability | any Silver/Gold table restorable to the pre-run version in < 15 min | monthly restore drill |
| Change failure rate | rollback = redeploy previous tag + `RESTORE` bookmark | CD pipeline |

## 4. Capacity and sizing

| Dimension | Design target | Measured (this repo) |
|---|---|---|
| Peak CDC rate | 5,000 events/s sustained, 20,000 events/s burst | **~389K events/s** apply throughput (5.1M events, M4, Spark local) |
| Daily CDC volume | ~150M change events/day | 5.1M-event scale run, **0 mismatches** |
| Clickstream | 50M events/day, ~1 KB each → ~50 GB/day raw | 1.18M events in the cloud dev run |
| Customers (SCD2) | 10M keys, 2% daily change → 200K new versions/day | 1M keys, 50K changes in **3.9 s**, **0 multi-current keys** |
| Retention | Bronze 30 days hot (replay window), Silver/Gold 7-year history | retention + DEEP CLONE jobs |

**Back-of-envelope:** at 5K events/s with 1-minute micro-batches, each batch is about 300K events. The measured apply rate is about 150K–390K events/s, so one batch costs roughly 1–2 s of compute. That leaves **> 25× headroom** before the stream falls behind. This is why one small autoscaling cluster (1–4 workers) is the default and Photon is optional rather than required.

## 5. Architecture

The design is split into four planes:

- **Data plane:** sources → transport → Bronze → Silver → Gold → serving.
- **Control plane:** CI/CD, Asset Bundles and the orchestrator job.
- **Governance plane:** Unity Catalog, Entra ID and Key Vault.
- **Reliability plane:** monitoring, publish gate and the recovery toolkit.

The planes fail independently. A broken dashboard query cannot stall ingestion, and a failed deployment cannot corrupt data, because the data plane only ever moves forward from immutable Bronze.

```mermaid
flowchart LR
  subgraph DP[Data plane]
    S[Sources] --> T[Kafka / Event Hubs / ADF] --> B[(Bronze)] --> SV[(Silver)] --> G[(Gold)] --> GATE{Gate} --> SRV[Serving]
  end
  subgraph CP[Control plane]
    CI[CI] --> DAB[Asset Bundles] --> ORCH[Orchestrator]
  end
  subgraph RP[Reliability plane]
    MON[SLO monitors] --> GATE
    REC[Recovery toolkit] -.-> SV
  end
  ORCH -. runs .-> DP
  UC[Unity Catalog + Entra ID] -. governs .-> DP
```

## 6. Critical path: one CDC change, end to end

```mermaid
sequenceDiagram
  autonumber
  participant PG as PostgreSQL WAL
  participant DBZ as Debezium
  participant EH as Kafka / Event Hubs
  participant SS as Structured Streaming
  participant BR as Bronze
  participant SV as Silver
  participant G as Gold (CDF)
  participant GT as Publish gate
  PG->>DBZ: committed txn (LSN n)
  DBZ->>EH: envelope {before, after, op, lsn}
  SS->>EH: read from checkpointed offset
  SS->>BR: append raw + topic/partition/offset
  SS->>SV: foreachBatch: dedupe by key (max LSN), MERGE WHEN s.lsn > t.lsn
  SV-->>G: change data feed → incremental fact/dimension updates
  G->>GT: dup keys? overlaps? freshness? anomalies?
  alt all checks pass
    GT->>GT: publish to Azure SQL + semantic layer
  else any check fails
    GT->>GT: hold previous version, alert on-call
  end
```

## 7. Consistency model

| Concern | Decision | Why |
|---|---|---|
| Delivery | at-least-once from Kafka/Event Hubs | the cheapest durable option; duplicates are made harmless downstream |
| Result semantics | **exactly-once results** via checkpoint + sequence-guarded `MERGE` | `WHEN MATCHED AND s._seq > t._seq` makes stale and re-delivered events no-ops |
| Ordering | per key, by source LSN, **not** arrival time | partitions keep key order; the guard handles cross-batch reordering |
| Snapshots vs changes | snapshot rows only seed keys that have no real change | found in the cloud run: snapshot events carry no LSN |
| Cross-table | Gold is published atomically behind the gate | consumers never see half a refresh |
| Isolation for readers | Delta snapshot isolation | readers see the last committed version, never a partial write |

**Invariants I1–I7** (one row per key, monotonic state, idempotent replay, one current SCD2 version, no silent loss, no log gaps, validated publishing) are asserted in tests and on every run. See the README.

## 8. Data model

- **Bronze:** raw payload + `topic, partition, offset, ingest_ts`, append-only. It is the replay source of truth.
- **Silver:** typed, deduplicated entities.
  - SCD1: `orders`, `order_items`.
  - SCD2: `customers_scd2`, `products_scd2` with `valid_from / valid_to / is_current` and a row hash.
  - CDF is on, and `CHECK` constraints are enforced.
- **Gold:** Kimball star.
  - Facts: `fact_order_items` (transaction), `order_status_history` (CDF-driven), periodic snapshots.
  - Dimensions: conformed SCD2 with surrogate keys.
  - Unknown-member rows, plus late-arriving re-linking.
- **ops:** `quarantine`, `dq_results`, `run_log`, `alerts`, `version_bookmarks`.

## 9. Failure-mode analysis

| # | Failure | Blast radius | Detection (time) | Mitigation / recovery | Data loss |
|---|---|---|---|---|---|
| F1 | Debezium connector stops | CDC freshness only | health monitor, 30 s | auto restart; slot retains WAL | none (WAL retained) |
| F2 | Replication slot lag grows | source disk pressure | lag alert | alert at threshold; re-snapshot if dropped | none |
| F3 | Duplicate or out-of-order events | none | n/a (expected) | sequence guard | none |
| F4 | Poison / contract-violating message | one record | rule engine | quarantine with reason → fix → replay | none |
| F5 | Streaming checkpoint lost | one stream | stream fails to start | rebuild offsets from Bronze / restart from timestamp | none |
| F6 | Bad deploy corrupts Silver | tables touched by the run | gate + anomaly z-score | `RESTORE` to pre-run bookmark | none |
| F7 | Logic bug over a date range | affected partitions | investigation | idempotent `replaceWhere` rebuild from Bronze | none (within retention) |
| F8 | Silver diverges from source | affected keys | reconciliation | targeted CDC resync | none |
| F9 | Upstream outage | freshness SLA breach | 15-min freshness check | alert; gate holds publishing | none |
| F10 | Storage / region loss | platform | restore drill | DEEP CLONE backups restore | ≤ last backup (RPO 24 h) |

## 10. Scalability and evolution

| Scale step | What changes | What stays |
|---|---|---|
| **×10** (50K events/s) | more Event Hubs partitions (TUs); cluster autoscale 2–8; `maxOffsetsPerTrigger` tuning | code, contracts, guarantees |
| **×100** | split streams per domain (orders, clicks); dedicated Event Hubs namespaces; serverless DLT for Silver | the MERGE contract and the invariants |
| Many teams | catalog-per-domain and data products, shared contracts registry | gate and SLO model |
| DR | **RPO 24 h / RTO 4 h** today (DEEP CLONE + IaC redeploy) → **RPO 15 min** with geo-replicated Event Hubs and ADLS GRS plus a warm standby workspace | design unchanged |

## 11. Security and threat model (STRIDE)

| Threat | Example | Control |
|---|---|---|
| **S**poofing | stolen PAT deploys code | GitHub OIDC federated to Entra ID; no PATs; prod `run_as` service principal |
| **T**ampering | someone edits a Gold table by hand | UC grants (write only via service principal), Delta history audited, restore bookmarks |
| **R**epudiation | "who read PII?" | UC system tables audit + PII access query in monitoring |
| **I**nformation disclosure | analyst sees emails / phones | column masks outside `pii-readers`, row filters by country, masked serving views |
| **D**enial of service | runaway cluster cost | cluster policy (node allowlist, auto-termination, spot), DBU budget alert |
| **E**levation of privilege | notebook reads production secrets | Key Vault-backed scopes per environment; keyless managed-identity connections |

Privacy: GDPR erasure across every layer with `REORG … PURGE` + `VACUUM`, so erased values cannot be recovered through time travel.

## 12. Observability

- **Golden signals per stream:** input rate, processing rate, batch duration and backlog seconds (`StreamingQueryProgress`). Alert when the backlog exceeds 600 s.
- **Data signals:**
  - freshness per table against its SLA;
  - quarantine growth;
  - z-score anomalies (warn at z ≥ 3, critical at z ≥ 4, 28-day baseline);
  - Kafka offset gaps.
- **Platform signals:** failed tasks, slow queries, DBU spend against the daily budget, all from system tables.
- **Alert hygiene:** alerts are deduplicated and auto-resolve when the condition clears. A stale alert never blocks the gate after recovery.

## 13. Cost model (design estimate, dev → prod)

| Component | Driver | Lever |
|---|---|---|
| Streaming compute | always-on cluster | `availableNow` for batch-like streams; autoscale 1–4; spot workers with fallback |
| Batch compute | hourly 16-task job | job clusters only (no all-purpose); Photon only where it pays back |
| Storage | Bronze retention | 30-day hot Bronze; liquid clustering + nightly OPTIMIZE/VACUUM |
| Event Hubs | throughput units | auto-inflate with a cap |

## 14. Delivery

PR runs ruff, unit tests on local Spark and `bundle validate`. A merge to `main` deploys to **dev** and runs integration tests on Databricks. A version tag plus required reviewers promotes to **prod**: bookmark the table versions, then deploy. Rollback is the previous tag plus `RESTORE` to the bookmark.

## 15. Key decisions and alternatives

| Decision | Alternatives considered | Why this one |
|---|---|---|
| Log-based CDC (Debezium) | query-based polling on `updated_at` | captures deletes and every intermediate state; no load on OLTP tables |
| Sequence-guarded MERGE | Delta `APPLY CHANGES` only | the same logic works in plain Structured Streaming, DLT and tests; explicit, reviewable guard |
| Event Hubs Kafka endpoint | self-managed Kafka in Azure | managed, Entra-integrated, no broker operations; Kafka API keeps producers portable |
| Publish gate | trust tests in CI only | data defects are runtime, not build-time; the gate stops bad data reaching consumers |
| Liquid clustering | static partitioning + Z-ORDER | adapts to access keys without rewriting partitions |
| Asset Bundles | Terraform for jobs | first-class Databricks deployment unit; Terraform stays for infrastructure |

## 16. Risks and open questions

- Benchmarks are single-node local Spark. Cluster-scale throughput and cost still need a load test with `tools/load_test_producer.py` on a multi-node workspace.
- RPO 24 h is acceptable for analytics but not for regulatory reporting. Geo-replication is the next step (§10).
- Schema evolution on Avro is BACKWARD-only. A FULL-compatibility policy is needed before external teams publish to the bus.
