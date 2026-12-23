<div align="center">

# ShopStream

### A real-time e-commerce CDC lakehouse on Azure Databricks

**ShopStream brings change data capture, event streams, REST APIs, partner databases and drifting files into one governed lakehouse. Its writes are exactly-once and history-preserving, it enforces data contracts and quality gates, and it runs entirely as code.**

[![CI](https://github.com/Srinivas-49/ShopStream-Real-Time-E-Commerce-CDC-Lakehouse-on-Azure-Databricks/actions/workflows/ci-cd.yml/badge.svg)](.github/workflows/ci-cd.yml)
![Azure Databricks](https://img.shields.io/badge/Azure%20Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4?logo=delta&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka%20%2B%20Debezium-CDC-231F20?logo=apachekafka&logoColor=white)
![Event Hubs](https://img.shields.io/badge/Azure%20Event%20Hubs-Kafka%20API-0078D4?logo=microsoftazure&logoColor=white)
![Data Factory](https://img.shields.io/badge/Azure%20Data%20Factory-0078D4?logo=microsoftazure&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-governed-1B3139)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

[**System design**](docs/SYSTEM_DESIGN.md) ·
[Executive summary](#executive-summary) ·
[Architecture](#reference-architecture) ·
[Guarantees](#correctness-guarantees) ·
[Benchmarks](#benchmarks) ·
[Operations](#operational-excellence) ·
[Getting started](#getting-started)

</div>

<p align="center">
  <img src="docs/images/architecture.png" alt="ShopStream architecture" width="100%"/>
</p>

---

## System design

<p align="center"><img src="docs/images/system_design.svg" alt="System design" width="100%"/></p>

> 📐 **[Read the full system design →](docs/SYSTEM_DESIGN.md)**: TL;DR, requirements and SLOs, capacity planning, consistency model, failure-mode analysis, threat model, scaling roadmap and design trade-offs.

---

## Executive summary

| | |
|---|---|
| **Problem** | Commerce data lives in systems that change at different speeds and fail in different ways. An OLTP database mutates orders and customers in place. A clickstream re-delivers, reorders and corrupts events. APIs rate-limit and paginate. Partner SQL databases only expose rowversions or Change Tracking. Files change schema without notice. Analytics built on top of that is late, duplicated and impossible to audit. |
| **Solution** | A medallion lakehouse on **Delta Lake and Unity Catalog**. Every source enters through the ingestion pattern that fits it, and every write is **idempotent and ordered by source sequence**. History is kept as **SCD Type 2**. Data is governed by **contracts, quarantine and a publishing gate**, and the whole platform is deployed as **Databricks Asset Bundles** through a CI/CD promotion path. |
| **Outcome** | **5.1 million CDC events applied at ~389,000 events/s** on an Apple M4 (10 cores, Spark local mode), with **0 correctness mismatches and 0 duplicate keys across 4.98 million orders** against an independently computed truth. **Replay changed 0 rows** (verified row by row), **225,000 out-of-order events were ignored**, and SCD2 on **1 million customers** versioned 50,000 changes in 3.9 s with **0 keys holding more than one current version**. Every number is reproducible with one command. |

### Capability map

| Area | What is implemented |
|---|---|
| **Ingestion** | Log-based CDC (Debezium → Kafka → MirrorMaker 2 → Event Hubs), Structured Streaming, Auto Loader with schema evolution, ADF metadata-driven copies, Spark JDBC with four watermark strategies, REST APIs with keyset pagination |
| **Processing** | Sequence-guarded SCD1 `MERGE`, hash-based SCD2, streaming dedup with event-time watermarks, tumbling, sliding and session windows, stream–stream and stream–static joins, `foreachBatch` upserts, Change Data Feed propagation |
| **Modelling** | Kimball star schema with conformed SCD2 dimensions, point-in-time joins, unknown-member handling, late-arriving dimension re-linking, transaction, periodic-snapshot and history facts, a semantic layer |
| **Quality** | Avro data contracts with versioned compatibility, declarative rules with a central quarantine, Delta `CHECK` constraints, a publish gate, freshness SLAs, z-score anomaly detection, offset-level integrity checks |
| **Operations** | Jobs as code, continuous and scheduled workloads, health rules, deduplicated alerting, time-travel bookmarks and restore drills, checkpoint recovery, CDC resync, backfill/replay toolkit |
| **Governance** | Unity Catalog per environment, column masks and row filters, Key Vault secret scopes, keyless Entra ID connections, GDPR erasure with purge |
| **Delivery** | Databricks Asset Bundles (dev/prod), GitHub Actions with OIDC and an Azure DevOps pipeline, unit tests on local Spark, integration tests on Databricks, a reproducible benchmark |

---

## Reference architecture

```mermaid
flowchart LR
    subgraph SRC["Source systems"]
        PG[("PostgreSQL<br/>OLTP")]
        CLK["Clickstream<br/>JSON · Avro"]
        WX["Weather<br/>Open-Meteo"]
        FX["FX rates API"]
        API["Reviews API<br/>FastAPI"]
        AZ[("Azure SQL<br/>stores · inventory<br/>suppliers · campaigns")]
        FILES["Partner files<br/>CSV · JSON · Parquet"]
    end

    subgraph TRN["Transport & ingestion"]
        DBZ["Debezium<br/>Kafka Connect"]
        KAF["Kafka"]
        MM2["MirrorMaker 2"]
        EH["Azure Event Hubs<br/>Kafka endpoint"]
        ADF["Azure Data Factory"]
        JDBC["Spark JDBC<br/>watermarks"]
        AL["Auto Loader"]
    end

    subgraph LH["Delta Lake · Unity Catalog"]
        B["Bronze<br/>immutable, replayable"]
        S["Silver<br/>conformed · SCD1/SCD2"]
        G["Gold<br/>star schema · aggregates"]
        OPS["ops<br/>quarantine · DQ · runs · alerts"]
    end

    subgraph SRV["Consumption"]
        SQLW["Databricks SQL<br/>semantic layer"]
        PBI["Power BI"]
        AZS[("Azure SQL<br/>serving")]
    end

    PG --> DBZ --> KAF --> MM2 --> EH
    CLK --> KAF
    WX --> EH
    EH --> B
    FX --> AL
    API --> ADF --> AL
    AZ --> ADF
    AZ --> JDBC --> B
    FILES --> AL --> B
    B --> S --> G
    S -. rejected .-> OPS
    G -- DQ gate --> AZS
    G --> SQLW --> PBI
```

| Plane | Components | Responsibility |
|---|---|---|
| **Source** | PostgreSQL 16 (logical replication), Azure SQL (rowversion, identity, Change Tracking), FastAPI, producers | Systems of record and event emitters |
| **Transport** | Debezium, Kafka, MirrorMaker 2, Azure Event Hubs (Kafka API) | Durable, ordered, replayable change and event logs |
| **Ingestion** | Structured Streaming, Auto Loader, Spark JDBC, Azure Data Factory | Incremental, checkpointed movement into Bronze |
| **Storage** | ADLS Gen2, Delta Lake (liquid clustering, CDF, constraints) | ACID tables with time travel |
| **Compute** | Azure Databricks job clusters (Photon), serverless Lakeflow Declarative Pipelines | Transformations, streaming state (RocksDB) |
| **Governance** | Unity Catalog, Key Vault, Entra ID | Access control, masking, lineage, secrets |
| **Control** | Databricks Asset Bundles, Workflows, ADF triggers, GitHub Actions / Azure DevOps | Deployment, scheduling, promotion, alerting |
| **Serving** | Databricks SQL, Power BI, Azure SQL | BI, reverse ETL, application reads |

---

## End-to-end CDC path

```mermaid
sequenceDiagram
    autonumber
    participant PG as PostgreSQL (WAL)
    participant DBZ as Debezium
    participant K as Kafka / Event Hubs
    participant SS as Structured Streaming
    participant BR as Bronze (Delta)
    participant FB as foreachBatch
    participant SV as Silver (Delta)
    participant Q as ops.quarantine

    PG->>DBZ: logical replication (pgoutput, REPLICA IDENTITY FULL)
    DBZ->>K: envelope {before, after, op, source.lsn, ts_ms}
    SS->>K: poll from checkpointed offsets
    SS->>BR: append raw value + topic/partition/offset
    BR->>FB: micro-batch (availableNow or continuous)
    FB->>FB: parse envelope, cast, keep newest event per key (by LSN)
    FB->>Q: rows failing rules (rule names + JSON payload)
    FB->>SV: MERGE … WHEN MATCHED AND src._seq > tgt._seq
    Note over SS,SV: Checkpoint + sequence-guarded MERGE give exactly-once results.<br/>Re-delivered or stale events are no-ops.
```

---

## Data sources and ingestion patterns

| Domain | Source | Change pattern | Technique | Where |
|---|---|---|---|---|
| Orders, order items | PostgreSQL | insert / update / delete | **Log-based CDC** → SCD1, sequence-guarded, soft delete | `03`, `06` |
| Customers, products | PostgreSQL | attribute changes | **Log-based CDC** → hash-based **SCD2** (address and price history) | `03`, `06` |
| Clickstream | Producer → Kafka | high-volume append, duplicates, late and malformed events | Streaming, event-time watermarks, dedup, quarantine | `03`, `05` |
| Clickstream (contracted) | Producer → Kafka | schema-governed | Raw bytes in Bronze, `from_avro` against a versioned contract in Silver | `03c` |
| Weather | Producer → Event Hubs | telemetry | Native Event Hubs connector and the Kafka endpoint | `03b`, `05` |
| FX rates | REST API | daily snapshot | Client with retry + exponential backoff → landing → Auto Loader | `01`, `02` |
| Reviews | REST API | mutable records | ADF REST copy with **keyset pagination** and a watermark with look-back | `resources/adf`, `07` |
| Campaigns | Azure SQL | updated rows | ADF Lookup → Copy → stored-procedure watermark | `resources/adf` |
| Stores | Azure SQL | updated rows | **ROWVERSION** watermark bounded by `MIN_ACTIVE_ROWVERSION()` | `04` |
| Inventory movements | Azure SQL | append-only, high volume | **Identity watermark + parallel partitioned JDBC** | `04` |
| Suppliers | Azure SQL | insert / update / delete | **SQL Server Change Tracking** with an automatic full reload when the version has expired | `04` |
| Product catalog | Files | schema drift | **Auto Loader** with `addNewColumns`, schema hints and a rescued-data column | `02` |

---

## Medallion contracts

| Layer | Contract | Techniques |
|---|---|---|
| **Bronze** | Immutable, append-only and replayable. Every row carries lineage (`_source_file`, topic/partition/offset, `_ingested_at`) | Auto Loader, Kafka/Event Hubs streams, JDBC watermarks, one checkpoint per source |
| **Silver** | One valid row per business key (SCD1) or one row per version (SCD2). Typed, validated, deduplicated | Envelope parsing, LSN-ordered `MERGE`, hash-based SCD2, quarantine, `CHECK` constraints, CDF enabled |
| **Gold** | Business-ready and conformed | Star schema, point-in-time joins, CDF-driven incremental facts, late-arriving re-link, windowed aggregates, semantic views |
| **ops** | Platform metadata | Quarantine, per-rule DQ metrics, run log, deduplicated alert inbox, watermarks, version bookmarks |

The same lakehouse is also implemented declaratively as a **Lakeflow Declarative Pipeline** ([`15_dlt_pipeline.py`](notebooks/15_dlt_pipeline.py)), using `apply_changes` for SCD1/SCD2, expectations and streaming tables. It runs on serverless compute on a 30-minute schedule.

---

## Dimensional model

```mermaid
erDiagram
    dim_date ||--o{ fact_order_items : "date_key"
    dim_customer ||--o{ fact_order_items : "customer_sk (as of order_ts)"
    dim_product ||--o{ fact_order_items : "product_sk (as of order_ts)"
    dim_date ||--o{ fact_inventory_daily : "date_key"
    dim_product ||--o{ fact_inventory_daily : "product_sk (as of moved_at)"
    dim_store ||--o{ fact_inventory_daily : "store_id"
    fact_order_items }o--o{ order_status_history : "order_id"

    dim_customer {
        bigint customer_sk PK
        int customer_id
        string city
        string segment
        timestamp effective_from
        timestamp effective_to
        boolean is_current
    }
    dim_product {
        bigint product_sk PK
        int product_id
        string sku
        string category
        decimal list_price
        timestamp effective_from
        timestamp effective_to
    }
    dim_date {
        int date_key PK
        date date
        int year
        int quarter
        boolean is_weekend
    }
    dim_store {
        int store_id PK
        string store_code
        string country
    }
    fact_order_items {
        bigint order_item_id PK
        bigint order_id
        int date_key FK
        bigint customer_sk FK
        bigint product_sk FK
        int quantity
        decimal line_amount
        decimal line_amount_usd
    }
    fact_inventory_daily {
        int date_key FK
        int store_id FK
        bigint product_sk FK
        bigint units_in
        bigint units_out
        bigint net_change
    }
    order_status_history {
        bigint order_id
        string from_status
        string to_status
        timestamp changed_at
        bigint commit_version
    }
```

| Table | Type | Grain | Notes |
|---|---|---|---|
| `fact_order_items` | Transaction fact | one order line | Rebuilt incrementally for the orders changed since the last CDF version. Converted to USD with the FX rate of the order date, falling back to the latest known rate, using broadcast joins |
| `fact_inventory_daily` | Periodic snapshot | store × product × day | Point-in-time product join on `moved_at` |
| `order_status_history` | History fact | one status transition | Streamed from the **Change Data Feed** of `silver.orders`. Powers `v_order_fulfillment` (time to pay, ship and deliver) |
| `agg_daily_sales` | Aggregate | day × category × country × segment | Excludes cancelled orders |
| `clicks_5min`, `weather_hourly_sliding`, `user_sessions` | Streaming aggregates | tumbling, sliding and session windows | Event-time watermarks bound the state |

Dimensions carry an **unknown member (`-1`)** so facts are never dropped. Facts that land on `-1` are re-linked once the dimension arrives ([`09c`](notebooks/09c_gold_late_arriving_relink.py)). The first SCD2 version is backdated to `1900-01-01` so that history loaded before the CDC snapshot still resolves.

---

## Correctness guarantees

These invariants are enforced in code and verified by assertions in the benchmark and integration tests.

| # | Invariant | Mechanism | Verified by |
|---|---|---|---|
| I1 | **Exactly one row per key** in SCD1 tables | `row_number()` by LSN inside the batch + keyed `MERGE` | `orders_duplicate_keys = 0` |
| I2 | **Monotonic state**: an older event never overwrites a newer one | `WHEN MATCHED AND s._seq > t._seq` | `stale_events_ignored = 225,000`, `orders_mismatches = 0` (5M run) |
| I3 | **Idempotent replay**: re-delivery changes nothing | Sequence guard + checkpointed offsets | replay of 1.33M events: 0 MERGE commits, **0 rows changed** (row-level diff against the pre-replay Delta version) |
| I4 | **One current version per SCD2 key** | Hash comparison + single-statement close-and-insert `MERGE` | `keys_with_multiple_current = 0` |
| I5 | **No silent loss**: every message lands in Silver, the quarantine or the malformed count | Rule engine with a central quarantine + per-rule metrics | 5,105,000 messages = 5,050,000 valid + 50,000 quarantined + 5,000 malformed (5M run) |
| I6 | **No gaps in the log** | Kafka offset continuity per partition, Bronze vs Silver reconciliation | [`26_pipeline_integrity_checks.py`](notebooks/26_pipeline_integrity_checks.py) |
| I7 | **Consumers only see validated data** | Publish gate between Gold and serving | [`17_dq_gate.py`](notebooks/17_dq_gate.py) |

---

## Benchmarks

Measured with the project's own CDC and data-quality modules ([`src/shopstream`](src/shopstream)) on an **Apple M4 (10 cores, 16 GB RAM), Spark 3.5.3 + Delta Lake 3.2.1 in local mode**. Deletion vectors are on, with `local[*]` and 20 shuffle partitions. The data is synthetic and deterministic, with defects injected in known proportions: 2% re-delivered duplicates, 0.5% rule violations, 0.1% malformed JSON, deletes, and stale events with older LSNs. Because the expected end state is known exactly, every run is checked against it.

### Scale run: 5 million CDC events, 1 million customers

| Stage | Messages | Time | Throughput | Inserted | Updated | Deleted | Outcome |
|---|---:|---:|---:|---:|---:|---:|---|
| Initial load | **5,105,000** | 13.13 s | **388,804 msg/s** | 4,975,000 | 0 | 0 | 50,000 quarantined · 5,000 malformed |
| Incremental | 1,325,000 | 8.61 s | **153,891 msg/s** | 0 | 1,025,000 | 0 | soft deletes · **225,000 stale ignored** |
| Replay | 1,325,000 | 5.83 s | — | 0 | 0 | 0 | 0 MERGE commits · **0 rows changed** |
| SCD2 initial | 1,000,000 | 3.81 s | — | 1,000,000 | — | — | |
| SCD2 change (5%) | 50,000 | 3.89 s | — | 50,000 | 50,000 closed | — | **0 multi-current keys** |
| SCD2 replay | 50,000 | 1.87 s | — | 0 | 0 | — | **0 rows changed** |

Correctness: **0 mismatches** and **0 duplicate keys** across 4,975,000 orders. Raw output: [`local_benchmark_5m_results.json`](docs/benchmarks/local_benchmark_5m_results.json) · machine: [`machine.txt`](docs/benchmarks/machine.txt)

```bash
python tools/local_benchmark.py --orders 5000000 --customers 1000000 --driver-memory 9g \
  --out docs/benchmarks/local_benchmark_5m_results.json
```

### Parallelism: 2 Spark threads vs all 10 cores (1M events)

| Stage | 2 threads | 10 cores + deletion vectors | Change |
|---|---:|---:|---:|
| Initial load (1,021,000 msgs) | 126,518 msg/s | **142,598 msg/s** | +13% |
| Incremental (265,000 msgs) | 62,796 msg/s | **66,250 msg/s** | +6% |
| Replay | 2.88 s | **2.20 s** | −24% |
| SCD2 change (25,000 of 500,000) | 3.28 s | **2.89 s** | −12% |

At 1M the run is short enough that fixed costs (JVM, Delta commit, `MERGE` planning) still dominate, so extra cores help modestly. At 5M those costs are amortised, and throughput reaches **~389K msg/s**. The work is CPU- and shuffle-bound and scales with parallelism, which is the behaviour that carries over to a multi-node Databricks cluster.

Raw output: [`1M, 10 cores`](docs/benchmarks/local_benchmark_1m_results.json) · [`1M, 2 threads`](docs/benchmarks/local_benchmark_1m_2threads_results.json) · [`200K, 2 threads`](docs/benchmarks/local_benchmark_200k_2threads_results.json). On-cluster throughput and end-to-end latency per micro-batch come from `StreamingQueryProgress` in [`25_streaming_benchmark.py`](notebooks/25_streaming_benchmark.py), driven by [`tools/load_test_producer.py`](tools/load_test_producer.py).

---

## Azure Databricks deployment (1 Dec 2026)

The full platform was deployed with Databricks Asset Bundles to a **dev workspace on Azure Databricks** (Unity Catalog, Central US) and run end to end against live sources: Postgres + Debezium + MirrorMaker 2 to **Azure Event Hubs**, Azure SQL, the REST API and **Azure Data Factory** drops. The data is simulated by the producers in `producers/`; the subscription is a free trial capped at **4 vCPUs**, so every job runs on single-node or serverless compute.

**Orchestration.** One Lakeflow master job (`shopstream_orchestrator`) chains the deployed jobs: streaming ingest, then the DLT pipeline, then the 16-task batch job (DQ gate and Azure SQL serving), then the freshness SLAs. ADF only ingests; a file-arrival trigger on `landing/adf_campaigns/` is configured to start the orchestrator.

| Job | Tasks | Result |
|---|---|---|
| `shopstream_orchestrator` (master) | streaming → DLT → batch → freshness | ✅ success |
| `shopstream_batch` | 16 (Bronze → Silver CDC/SCD2 → Gold → integrity, anomaly, freshness re-check → **DQ gate** → serve to Azure SQL) | ✅ 16/16 |
| `shopstream_streaming` | Event Hubs (native + Kafka) → Bronze → Silver → Gold windows | ✅ 4/4 |
| `shopstream-dlt` pipeline | Bronze → Silver → Gold flows | ✅ |
| Ops jobs | freshness, maintenance (backup + OPTIMIZE/VACUUM), restore drill, GDPR erasure | ✅ |
| Integration tests | SCD2 and MERGE tests on Databricks | ✅ |

**Volumes after the run**

| Layer | Table | Rows |
|---|---|---|
| Bronze | `kafka_clickstream` / `kafka_cdc` / `kafka_clickstream_avro` | 1,182,237 / 849,389 / 365,906 |
| Bronze | `azsql_inventory_movements` / `reviews` / `eh_weather` | 201,000 / 49,317 / 4,480 |
| Silver | `clickstream` / `orders` / `order_items` | 1,135,304 / 111,469 / 266,510 |
| Silver | `customers_scd2` / `products_scd2` | 10,418 / 6,944 |
| Gold | `fact_order_items` / `order_status_history` / `user_sessions` | 172,700 / 158,867 / 96,572 |

**DQ gate on the final run:** SCD2 overlaps 0, PK duplicates 0, unknown-customer facts 0 %, CDF duplicates 0, negative revenue 0, open critical alerts 0 → Gold published. Integrity checks: Kafka offset gaps 0 and repeated messages 0 on every topic.

**Defects found by the first cloud deployment and fixed in this repository**

| Defect | Fix |
|---|---|
| Debezium incremental-snapshot events carry no LSN, so the SCD2 merge ordered them before older changes and inverted validity windows (caught by the DQ gate) | snapshot reads only seed keys that have no real change; SCD1 accepts updates to snapshot-seeded rows |
| CDC resync could roll rows back to an older snapshot | apply a snapshot row only if no real change happened after it; `MERGE` instead of `UPDATE` |
| Liquid clustering on a `BOOLEAN` column is not supported | SCD2 tables clustered by business key |
| First Azure SQL load wrote an untyped (`VOID`) watermark column that Delta cannot read back | typed watermark columns |
| Column masks / row filters on pipeline tables block dedicated-mode job compute | PII masking and row-level security moved to secure serving-layer views |
| DLT Kafka source had no SASL login; native Event Hubs needed a hub-level connection string | secrets read from Key Vault inside the pipeline; connection string built and validated from Key Vault |
| A stale freshness alert kept blocking publishing after the data recovered | alerts auto-resolve; freshness is re-checked after the load, before the gate |
| Backfills rewrite Silver and broke downstream streams | `skipChangeCommits` on downstream readers; derived streams recompute when a source is rebuilt |

## Data quality and observability

```mermaid
flowchart LR
    C["Contract<br/>Avro, BACKWARD"] --> R["Rules<br/>per table"] --> QU["Quarantine<br/>reason + payload"]
    R --> K["Delta CHECK<br/>constraints"] --> GT{"Publish gate"}
    GT -->|pass| SV["Serve"]
    GT -->|fail| AL["Alert + hold"]
    F["Freshness SLAs<br/>every 15 min"] --> AL
    AN["Anomaly z-score<br/>28-day history"] --> AL
    IN["Integrity<br/>offsets, duplicates"] --> GT
```

| Data SLA (from [`config/data_slas.json`](config/data_slas.json)) | Max age | Severity |
|---|---:|---|
| `silver.clickstream` | 15 min | critical |
| `silver.orders` | 30 min | critical |
| `gold.fact_order_items` | 120 min | critical |
| `silver.weather`, `gold.clicks_5min` | 30 min | warning |
| `silver.inventory_movements` | 180 min | warning |
| `silver.fx_rates` | 25 h | warning |

Anomaly detection runs on daily business and pipeline metrics: clickstream volume, orders, revenue in USD, quarantined rows, and the share of anonymous clicks. It warns at z ≥ 3 and goes critical at z ≥ 4, with a minimum of 7 days of history. The monitoring pack ([`14_monitoring.sql`](notebooks/14_monitoring.sql)) covers failed tasks, DQ trends, quarantine growth, streaming lag, PII access audit, slow queries, and DBU cost against a daily budget, all from system tables.

---

## Operational excellence

### Workloads

| Job | Trigger | Purpose | Guard rails |
|---|---|---|---|
| `shopstream-streaming` | continuous | Kafka / Event Hubs → Bronze → Silver → Gold windows | RocksDB state, Photon, autoscale 1–4, alert when the backlog is over 600 s |
| `shopstream-batch` | hourly `:15` | Bookmark → ingest → Silver → Gold → checks → gate → serve | Per-task retries, alert when the run takes over 1 h, failure branch |
| `shopstream-dlt-schedule` | every 30 min | Serverless declarative pipeline | Failure notifications |
| `shopstream-maintenance` | 02:30 UTC | Retention, DEEP CLONE backup, OPTIMIZE / VACUUM | |
| `shopstream-freshness` | every 15 min | SLA checks | Deduplicated alerts |
| `shopstream-gdpr-erasure` | 04:00 UTC | Right-to-be-forgotten requests | |
| `shopstream-restore-drill` | monthly | Proves backups can be restored | |
| `shopstream-integration-tests` | on deploy | SCD2 and MERGE behaviour on real Delta tables | |

```mermaid
flowchart LR
    BM[bookmark_versions] --> API[api_batch_to_landing] --> AL[bronze_autoloader] --> SF[silver_files]
    BM --> SQL[bronze_azure_sql] --> SAS[silver_azure_sql]
    BM --> CDC[silver_cdc]
    BM --> AVRO[avro_data_contract]
    SF --> STAR[gold_star_schema]
    SAS --> STAR
    CDC --> STAR
    CDC --> CDF[gold_cdf_order_history]
    STAR --> REL[late_arriving_relink] --> ANOM[anomaly_detection]
    STAR --> INT[integrity_checks]
    CDF --> INT
    ANOM --> GATE{dq_gate}
    INT --> GATE
    CDF --> GATE
    GATE -->|pass| SERVE[serve_azure_sql]
    GATE -->|fail| NOTIFY[notify_gate_failed]
```

Azure Data Factory handles cross-service orchestration: a parameter-driven `ForEach` watermark copy per source table, then a Databricks job triggered through REST, polled until it finishes, with alerts on failure. Schedule, storage-event and tumbling-window backfill triggers are included.

### Failure modes and recovery

| Failure | Detection | Recovery | Runbook |
|---|---|---|---|
| Debezium task fails / connector lost | Source health monitor (30 s) | Automatic restart / re-registration | [`source_health_monitor.py`](producers/source_health_monitor.py) |
| Replication slot inactive or lagging | Source health monitor | Alert. Debezium re-snapshots when needed | [`source_health_monitor.py`](producers/source_health_monitor.py) |
| Silver diverges from the source | Integrity checks, reconciliation | Targeted CDC resync | [`27_cdc_resync.py`](notebooks/27_cdc_resync.py) |
| Streaming checkpoint lost | Stream fails to start | Rebuild offsets from Bronze, or restart from a timestamp | [`29_checkpoint_recovery.py`](notebooks/29_checkpoint_recovery.py) |
| Bad deploy or corrupted run | DQ gate, anomaly detection | `RESTORE` to the pre-run version bookmark | [`16_rollback_restore.py`](notebooks/16_rollback_restore.py) |
| Bug corrupted a date range | Investigation | Idempotent `replaceWhere` rebuild from Bronze | [`13_backfill_replay.py`](notebooks/13_backfill_replay.py) |
| Contract-violating or invalid rows | Rules, `from_avro` PERMISSIVE | Inspect → fix → replay from the quarantine | [`19_quarantine_review.py`](notebooks/19_quarantine_review.py) |
| Dimension arrives after its facts | Unknown-member count | Automatic re-link | [`09c_gold_late_arriving_relink.py`](notebooks/09c_gold_late_arriving_relink.py) |
| Stale table | Freshness SLA | Alert with deduplication | [`20_freshness_checks.py`](notebooks/20_freshness_checks.py) |
| Unexpected metric shift | z-score anomaly | Alert, gate input | [`21_anomaly_detection.py`](notebooks/21_anomaly_detection.py) |
| Storage loss | Monthly restore drill | DEEP CLONE backups | [`22_retention_backup.py`](notebooks/22_retention_backup.py) |

---

## Security and governance

- **Isolation**: one Unity Catalog catalog per environment (`shopstream_dev`, `shopstream_prod`), external locations through an Access Connector managed identity, and managed and external volumes.
- **Fine-grained access**: column masks on PII (`email`, `phone`) for everyone outside `pii-readers`, row filters by country on Gold, and governed semantic views ([`10_gold_semantic_layer.sql`](notebooks/10_gold_semantic_layer.sql)).
- **Secrets and identity**: Key Vault-backed secret scope, and **keyless** Entra ID connections to Event Hubs, Azure SQL and ADLS ([`24_keyless_connections.py`](notebooks/24_keyless_connections.py)). Production jobs `run_as` a service principal, with a cluster policy (node allowlist, auto-termination cap, spot with fallback, user isolation).
- **Privacy**: GDPR erasure across all layers, with `REORG … PURGE` and `VACUUM` so erased values can't be recovered through time travel ([`23_gdpr_erasure.py`](notebooks/23_gdpr_erasure.py)). PII access is audited from Unity Catalog system tables.

---

## Performance and cost engineering

| Lever | Where |
|---|---|
| Liquid clustering on access keys (`order_id`, `date_key`, `customer_sk`) | Silver and Gold DDL |
| Broadcast joins and hints for the small dimension and FX tables, plus AQE | [`09`](notebooks/09_gold_star_schema.py), [`18`](notebooks/18_pyspark_optimization.py) |
| Incremental facts from the Change Data Feed instead of full rebuilds | [`09`](notebooks/09_gold_star_schema.py), [`09b`](notebooks/09b_gold_cdf_order_history.py) |
| Photon, job clusters per workload, autoscaling, spot with fallback | [`resources/`](resources) |
| RocksDB state store, watermark-bounded state | streaming job |
| `availableNow` triggers for batch-like streams | all streaming notebooks |
| Nightly OPTIMIZE / VACUUM / ANALYZE, retention policies | [`12`](notebooks/12_maintenance.py), [`22`](notebooks/22_retention_backup.py) |
| Daily DBU budget guard from billing system tables | [`14`](notebooks/14_monitoring.sql) |

Execution plans before and after optimization are walked through in [`18_pyspark_optimization.py`](notebooks/18_pyspark_optimization.py) and [`30_spark_internals.py`](notebooks/30_spark_internals.py).

---

## Delivery: CI/CD and environments

```mermaid
flowchart LR
    PR[Pull request] --> CI["ruff · pytest on local Spark · bundle validate"]
    CI --> MAIN[Merge to main] --> DEV["Deploy DEV · integration tests"]
    DEV --> TAG["Tag v*.*.*"] --> APPROVE{{Required reviewers}} --> PROD["Bookmark versions · deploy PROD"]
```

| | **dev** | **prod** |
|---|---|---|
| Bundle mode | `development` (prefixed resources, paused schedules) | `production` (no personal paths) |
| Catalog | `shopstream_dev` | `shopstream_prod` |
| Identity | developer | service principal (`run_as`) |
| Compute | `Standard_D4ds_v5` | `Standard_D8ds_v5` |
| Promotion | on merge to `main` | on version tag, after manual approval |

Deployments authenticate with **GitHub OIDC federated to Entra ID**, so no long-lived tokens are stored. An equivalent **Azure DevOps** pipeline is provided ([`azure-pipelines.yml`](azure-pipelines.yml)). Rollback means redeploying the previous tag and restoring data to the pre-deploy bookmark.

---

## Getting started

**1. Source systems (local)**
```bash
cp docker/.env.example docker/.env
docker compose -f docker/docker-compose.yml up -d --build
curl -X POST localhost:8083/connectors -H "Content-Type: application/json" \
     -d @docker/debezium/postgres-cdc-connector.json
```
This starts PostgreSQL with logical replication, Kafka, Debezium Connect, Kafka UI, the reviews API, the OLTP simulator, clickstream (JSON and Avro) and weather producers, and the source-health monitor. Add `-f docker/docker-compose.eventhubs.yml` to mirror topics to Azure Event Hubs.

**2. Test and benchmark (no cloud needed)**
```bash
pip install -r requirements-dev.txt
pytest tests/unit -q
python tools/local_benchmark.py --orders 1000000 --customers 500000
```

**3. Deploy to Azure Databricks**

Prerequisites: a Unity Catalog workspace, ADLS Gen2 with an Access Connector, the Key Vault-backed secret scope `shopstream-kv`, and Event Hubs. Set the workspace host in [`databricks.yml`](databricks.yml), then:
```bash
databricks bundle validate -t dev
databricks bundle deploy   -t dev
databricks bundle run      -t dev shopstream_batch
```
Run [`00_setup_unity_catalog.sql`](notebooks/00_setup_unity_catalog.sql) once per environment, and [`resources/azure_sql/setup.sql`](resources/azure_sql/setup.sql) on Azure SQL.

---

## Architecture decisions

| Decision | Rationale | Trade-off accepted |
|---|---|---|
| Log-based CDC over query-based extraction | Captures deletes and every intermediate state, with minimal load on the source | Replication slots need monitoring (automated) |
| Event Hubs Kafka endpoint + MirrorMaker 2 | A managed Azure service without leaving the Kafka/Debezium ecosystem | Partition counts must be planned up front |
| Immutable Bronze, raw bytes for Avro | Any Silver logic or contract fix can be replayed | Decoding cost sits in Silver |
| Sequence-guarded `MERGE` over append + dedupe-on-read | Readers always see one correct row per key | `MERGE` cost, reduced with liquid clustering on the key |
| Hash-based SCD2 | A version is only closed on a real attribute change, never on no-op updates | Hashing cost on tracked columns |
| Soft deletes in Silver facts | Audits and downstream history survive source deletes | Consumers filter on `is_deleted` |
| CDF-driven incremental Gold | Work grows with the change rate, not with table size | Needs version bookmarks in `ops.watermarks` |
| Gate between Gold and serving | Gold stays complete for investigation, while consumers only get validated data | Gold can briefly hold data that fails the gate |
| Imperative notebooks and DLT side by side | Fine-grained control vs declarative operations | Two implementations to keep aligned |

---

## Repository layout

```text
.
├── api/                  FastAPI source service: API-key auth, keyset-paginated reviews
├── config/               Metadata: Azure SQL source catalogue, data SLAs, anomaly metrics
├── contracts/            Avro data contract with version history
├── docker/               Local platform: Postgres, Kafka, Debezium, MirrorMaker 2, Kafka UI
├── docs/benchmarks/      Measured benchmark output
├── notebooks/            Databricks notebooks in pipeline order (00–31)
├── producers/            OLTP simulator, clickstream (JSON/Avro), weather, source-health monitor
├── resources/            Asset Bundle jobs and pipelines, ADF, Azure SQL, cluster policy
├── sample_data/          Schema-evolution scenarios for Auto Loader
├── src/shopstream/       Shared library: CDC parsing, SCD1/SCD2 MERGE, DQ engine, ops
├── tests/                Unit (local Spark) and integration (Databricks) tests
├── tools/                Benchmark, load generator, JDBC utilities
├── databricks.yml        Bundle definition with dev/prod targets
└── azure-pipelines.yml   Azure DevOps CI/CD
```

<details>
<summary><b>Notebook index</b></summary>

| # | Notebook | # | Notebook |
|---|---|---|---|
| 00 | Unity Catalog setup | 15 | Lakeflow Declarative Pipeline |
| 01 | Batch API → landing | 16 | Rollback and restore |
| 02 | Auto Loader → Bronze | 17 | Data-quality gate |
| 03 | Kafka → Bronze | 18 | PySpark optimization |
| 03b | Event Hubs → Bronze | 19 | Quarantine review and replay |
| 03c | Avro data contract | 20 | Freshness checks |
| 04 | Azure SQL incremental (4 watermark strategies) | 21 | Anomaly detection |
| 04b | Parallel JDBC snapshot | 22 | Retention and DEEP CLONE backup |
| 05 | Silver events | 23 | GDPR erasure |
| 06 | Silver CDC (SCD1 / SCD2) | 24 | Keyless connections |
| 07 | Silver files | 25 | Streaming benchmark |
| 07b | Silver Azure SQL | 26 | Pipeline integrity checks |
| 08 | Gold streaming windows | 27 | CDC resync |
| 09 | Gold star schema (CDF-driven) | 28 | Advanced Structured Streaming |
| 09b | Order status history (CDF) | 29 | Checkpoint and offset recovery |
| 09c | Late-arriving dimensions | 30 | Spark internals |
| 10 | Semantic layer and governance | 31 | Advanced SQL |
| 11 | Serve to Azure SQL | | |
| 12 | Table maintenance | | |
| 13 | Backfill / replay toolkit | | |
| 14 | Monitoring | | |
</details>

---

## Roadmap

- [ ] Terraform for the Azure resources (workspace, storage, Event Hubs, Key Vault, Data Factory)
- [ ] Azure Schema Registry compatibility checks in CI
- [ ] Lakehouse Monitoring profiles and drift metrics on Gold
- [ ] DQ test reports published as pipeline artifacts

---

## License

Released under the [MIT License](LICENSE).

<div align="center"><sub><b>Srinivas</b> · Data Engineering · Azure Databricks · Delta Lake · Kafka · Debezium · Azure Data Factory</sub></div>
