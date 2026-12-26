# Pipeline reference

How each layer works, what it writes and which guards protect it. [Back to the README](../../README.md)

Besides the Bronze, Silver and Gold layers there is a **shared platform layer** used across the pipeline: configuration, connections, identity, retries, auditing, checkpoints, staging, quarantine, validation and publication. It lets the pipeline fail safely, rerun in a controlled way and keep the last known-good data.

> **Core design principle:** features use shared infrastructure; shared infrastructure does not depend on any specific feature.

## Medallion Architecture

```text
Source (SQL Server — AdventureWorks2012)
    ↓  Extract
Bronze Layer   — raw data + audit / lineage / staging / quarantine
    ↓  dbt: record history, clean, test
Silver Layer   — 13 standardized tables with snapshot identity
    ↓  dbt: model, test, swap
Gold Layer     — star schemas for sales, inventory, production and purchasing + customer RFM and cohort tables
    ↓
Dashboard      — 5 report pages (Power BI)
```

| Layer | Role | Outcome |
|---|---|---|
| Bronze | Raw landing with audit and lineage | Source data, per-run staging, rejected records, retry-safe publication |
| Silver | Cleaning and standardization (dbt) | 13 clean analytical tables, Bronze row history in `history` |
| Gold | Analytical model (dbt) | 7 dimensions, 4 facts, `customer_rfm`, `customer_cohort`, tested, current + 1 previous version |
| Dashboard | Consumption / reporting | 5 Power BI pages: sales, category and channel, customers, inventory and production, purchasing |

---

## System Story

Initially, the application had only a thin entry point and jobs tightly coupled to Sales logic. As the scope expanded, the system was divided into three clearly defined areas:

```text
src/app/       — orchestration and pipeline gates
src/features/  — domain-specific business logic
src/shared/    — shared ingestion infrastructure
src/core/      — settings
```

### Phase 4A — Foundation

- `pydantic-settings` centralizes configuration and keeps secrets out of code.
- `TableSpec` describes the source, target, primary key, required columns, and ordering key.
- The result model standardizes status, identity, row counts, timing, and errors.
- Retry, staging, audit, quarantine, and checkpoint capabilities are injectable services.
- Domain ownership is separated into Sales, Person, Production, and Purchasing.

### Phase 4B — Bronze: Controlled Landing Zone

Bronze receives raw data from SQL Server AdventureWorks2012 through four domain jobs:

| Domain Job | Bronze targets |
|---|---|
| `SalesBronzeIngestionJob` | `sales_order_header`, `sales_order_detail`, `customer`, `sales_territory`, `sales_person`, `store` |
| `PersonBronzeJob` | `person` |
| `ProductionBronzeJob` | `product`, `product_category`, `product_subcategory`, `location`, `product_inventory`, `work_order`, `scrap_reason` |
| `PurchasingBronzeJob` | `purchase_order_header`, `purchase_order_detail`, `vendor` |

Each table is read in batches using a stable ordering key and written with PostgreSQL `COPY`. Data passes through per-run/load staging, receives lineage metadata, records audit/checkpoint information, quarantines rejected rows (by default a single one stops the load, see `quarantine_service.py` [below](#shared-infrastructure-srcsharedingestion)), and retries transient failures. Data is published to Bronze only after all staging data passes validation. If a failure occurs, reconciliation and deterministic identity identify what has already been committed without blindly appending duplicates.

### Phase 4C — Silver: Raw Data → Analytical Source

Before Silver runs, `BronzeSnapshotGate` checks that all 17 required Bronze results exist, completed with an accepted status, were published, include run/load identities, and belong to the pipeline's expected `snapshot_id`. This prevents Silver from starting with a missing or failed Bronze target, or with a result explicitly tagged to a different pipeline snapshot.

The `snapshot_id` groups the outputs of one pipeline execution; it is not a SQL Server transaction snapshot. The gate does not freeze the source database or guarantee that all 17 extracts observed the exact same point in time.

Silver is built by dbt (`dbt/models/silver`), in one `dbt build --selector silver`:

1. 17 snapshots (`dbt/snapshots/bronze_history.yml`) record every changed Bronze row in the `history` schema, using the row hash `_record_hash`. A row that stopped being valid keeps its `dbt_valid_to`; rows not valid for more than 90 days are deleted after each successful full or Gold run.
2. 13 models rebuild the Silver tables in place, one row per key (the latest load wins), followed by tests (keys, nulls, blank names, relationships).

Bronze has 17 targets, but Silver publishes 13 tables: it is an analytical layer, not a one-to-one copy of Bronze. Four Bronze tables are only lookups: `bronze.person` adds names to individual customers and salespeople, `bronze.store` adds names to store customers (with the account number in brackets when several stores share a name), and `bronze.product_subcategory` and `bronze.product_category` add the category columns to `product_clean`.

**Output — 13 clean tables:**

```text
silver.sales_order_header_clean
silver.sales_order_detail_clean
silver.customer_clean
silver.sales_territory_clean
silver.product_clean
silver.sales_person_clean
silver.location_clean
silver.product_inventory_clean
silver.work_order_clean
silver.scrap_reason_clean
silver.purchase_order_header_clean
silver.purchase_order_detail_clean
silver.vendor_clean
```

When a test fails the run stops before Gold. Silver is replaced in place, so it may then hold the failed data while Gold keeps serving the last good version. After the tests pass, `silver.silver_current_pointer` records the snapshot Silver holds, and Gold only reads Silver for that snapshot.

### Phase 4D — Gold: Safe Analytical Layer (Star Schema)

Gold builds a star schema for sales, inventory, production and purchasing, plus two customer tables. That is 13 tables: 7 dimensions, 4 facts, `customer_rfm` and `customer_cohort`:

```text
gold.dim_date
gold.dim_customer
gold.dim_product
gold.dim_territory
gold.dim_salesperson
gold.fact_sales          (grain: sales_order_detail_id)
gold.customer_rfm        (grain: customer; RFM scores 1-5, segment, historical CLV)
gold.customer_cohort     (grain: customer type + first-order month + months since; active customers, revenue)
gold.dim_location
gold.fact_inventory      (grain: product + location, as of the run; stock-out / reorder / overstock flags)
gold.fact_production     (grain: work order; scrap rate, production days, late)
gold.dim_vendor
gold.fact_purchasing     (grain: purchase order line; ordered, received, rejected and stocked quantity, amount)
```

**Sales by category and by channel.** `dim_product` has `product_category` and `product_subcategory`; a product with no subcategory in the source is labelled `Uncategorized`, so its sales stay in the totals. `fact_sales.is_online_order` is the channel: true for online, false for reseller orders. The dbt test `category_and_channel_sales_match_total` fails unless both breakdowns add up to exactly the total revenue.

**Purchasing.** Compare vendors by rejection rate, `sum(rejected_qty) / sum(received_qty)`. There is no on-time measure: the source has no received date, and the ship date is on or before the due date on 99.9% of the lines. `line_total` excludes tax and freight, which belong to the whole order and stay in `silver.purchase_order_header_clean`. `dim_date` covers the sales order dates and the purchase order, ship and due dates (2011-04-16 to 2014-10-22), so it has months without sales.

**New and returning customers.** `customer_cohort` groups customers by the month of their first order. New customers of a month are `active_customers` where `months_since_first = 0`; returning customers are the rest of that `activity_month`. Retention is `sum(active_customers) / sum(cohort_size)` for one `months_since_first`. Stores and individuals are separate because they buy at a different pace.

Gold is built by dbt (`dbt/models/gold`) and tested before anyone sees it: primary and foreign keys, not-null and unique columns, and a test that revenue, quantity and order counts match Silver exactly.

Gold is never built in the schema consumers read. The pipeline builds it in `gold_a` or `gold_b`, whichever is not in use, and records the dbt result in `bronze.dbt_candidate_validation`. Only when every test passed does one transaction repoint the stable views `gold.*`, `gold.gold_current_pointer` and `gold.gold_publication_audit` to the new build. If anything fails, the previous version keeps serving (fail-closed). The other schema keeps the previous version until the next build, so there is always one version to go back to. A dbt pre-hook refuses to rebuild the schema in use.

Consumers (Power BI, `validate_sales_kpis.py`, `validate_dashboard_metrics.py`) read the views. The publish drops and recreates them in the same transaction (column changes between versions do not block publication), with `lock_timeout` bounded by `GOLD_PUBLISH_LOCK_TIMEOUT_SECONDS` (default 30). The new views need `GRANT SELECT` for the BI role: set `GOLD_CONSUMER_READ_ROLE=<role>` to have every publish grant it.

---

## Repository Structure & Pipeline Flow

```text
main.py                          # Application entry point
 └─→ App.run()
      └─→ PipelineRunner.run(mode="full")
           ├─→ ConnectionHealthService      # Check SQL Server + PostgreSQL connectivity
           ├─→ PlatformBootstrapJob         # Create schemas and metadata tables
           ├─→ BronzeToSilverPipeline
           │    ├─→ SalesBronzeIngestionJob # Extract 5 Sales tables
           │    ├─→ PersonBronzeJob         # Extract person
           │    ├─→ ProductionBronzeJob     # Extract 7 Production tables
           │    ├─→ PurchasingBronzeJob     # Extract 3 Purchasing tables
           │    ├─→ BronzeSnapshotGate      # Validate 17 Bronze tables share snapshot_id
           │    └─→ DbtSilverJob            # dbt: history snapshots + 13 Silver tables + tests
           ├─→ DbtGoldJob                  # dbt: star schema in gold_a/gold_b + tests, then swap
           └─→ PostgresRunCleanup          # Delete old history and run-audit rows + leftover Bronze staging

src/
├── app/                         # Orchestration: pipeline runner, gates, CLI, reporter
│   ├── app.py
│   ├── pipeline_runner.py
│   ├── bronze_to_silver_pipeline.py
│   ├── bronze_snapshot_gate.py
│   ├── cli.py
│   └── reporter.py
├── core/                        # Settings (pydantic-settings)
├── jobs/                        # PlatformBootstrapJob: schemas and metadata tables
├── shared/                      # Shared ingestion infrastructure
│   ├── connectors/              # SQL Server + PostgreSQL connectors
│   ├── ingestion/               # Audit, staging, quarantine, retry, checkpoint, publish
│   ├── services/                # ConnectionHealthService
│   ├── observability/           # Structured logging
│   └── security/                # Log redaction (hides passwords and credentials in logs)
├── features/
│   ├── Sales_Performance/       # Sales Bronze + domain logic
│   │   ├── domain/bronze/       # SalesExtractor, BronzeLoader, BronzeValidator
│   │   └── jobs/                # Sales Bronze jobs
│   ├── Person/                  # Person Bronze ownership
│   ├── Production/              # Product/Production Bronze ownership
│   └── Purchasing/              # Purchase order and vendor Bronze ownership
└── utils/                       # Logger, helpers

scripts/
├── source/                      # Extraction / profiling from the source system
├── setup/                       # Creates the read-only SQL Server login for Airflow
├── ingestion/                   # Operational ingestion wrappers
├── transformation/              # Silver validation script
└── warehouse/                   # PostgreSQL schema, DDL, Gold validation scripts

airflow/                         # Airflow image, start script and the daily DAG
dbt/                             # dbt project: 17 snapshots, 13 Silver and 13 Gold models, tests
tests/                           # 44 test files — contract, unit, integration
docs/                            # Architecture page, feature documents, execution evidence
Dashboard/                       # Power BI report (.pbix) and preview image
.github/workflows/               # CI, and the GitHub Pages site (architecture page + data catalogue)
docker-compose.yml               # Local PostgreSQL warehouse
docker-compose.airflow.yml       # Airflow and its own PostgreSQL
docker-compose.integration.yml   # Throwaway PostgreSQL for the integration tests
requirements.txt                 # Python dependencies
requirements-dbt.txt             # dbt, installed in its own .venv-dbt
```

---

## Workflow overview

This is one full run (`python main.py`). Airflow runs the same steps as three tasks, `--stage bronze`, `--stage silver` and `--stage gold`, tied together by the `snapshot_id`; the cleanup then runs after Gold.

```mermaid
flowchart TD
    A[main.py] --> B[App.run]
    B --> C[PipelineRunner.run]
    C --> D[ConnectionHealthService.check_all]
    D -->|degraded| X1[FAILED health]
    D -->|ok| E[PlatformBootstrapJob.run]
    E -->|not ok| X2[FAILED bootstrap]
    E -->|ok| F[BronzeToSilverPipeline.run]
    F --> G1[SalesBronzeIngestionJob]
    F --> G2[PersonBronzeJob]
    F --> G3[ProductionBronzeJob]
    F --> G4[PurchasingBronzeJob]
    G1 --> H[Merge 17 Bronze results]
    G2 --> H
    G3 --> H
    G4 --> H
    H --> I[Annotate snapshot_id]
    I --> J[BronzeSnapshotGate]
    J -->|fail| X3[FAILED Bronze gate]
    J -->|pass| K[dbt snapshot: Bronze row history]
    K --> L[dbt: 13 Silver tables in place + tests]
    L -->|fail| X4[FAILED Silver, Gold unchanged]
    L -->|pass| P3[Update silver current pointer]
    P3 --> V[dbt: Gold in gold_a or gold_b, the one not in use + tests]
    V -->|fail| AC[Keep current Gold]
    V -->|pass| AB[One transaction: views, pointer, audit]
    AB --> CL[Delete history rows invalid for > 90 days and run-audit rows > 90 days old]
    CL --> R[PipelineRunner result]
```

---

### Shared Infrastructure (`src/shared/ingestion/`)

This is a collection of reusable services injected into every domain job. Each service addresses a specific operational concern:

| File | Purpose |
|---|---|
| `audit_service.py` | Records complete pipeline run history in PostgreSQL: every run, table, and batch has its own record. If the pipeline crashes, its exact progress is known. |
| `staging_manager.py` | New data is not written directly to the production table. It is written to a staging table first and swapped into place only after all validation passes. |
| `quarantine_service.py` | A bad row (for example, a failed type cast or missing primary key) is stored separately in `bronze.rejected_records` with the failure reason for later review. The table load fails once rejected rows exceed `BRONZE_REJECTED_THRESHOLD`; the default is 0, so set it higher to let a run continue without the bad rows. |
| `checkpoint_manager.py` | Records the last successfully committed batch. The Bronze job can resume a given load from there (`resume_load_ids`, from code only). A normal run, including an Airflow retry, starts a new load instead. |
| `retry_policy.py` | Tries up to 3 times in total, with increasing delays, for transient errors (such as intermittent database connections or timeouts) instead of failing immediately. |
| `postgres_publish_service.py` | Publishes Bronze by swapping staging data into the production table in one transaction, and records which snapshot Silver holds (`silver.silver_current_pointer`). |
| `postgres_writer_lease.py` | Lets only one pipeline write to the warehouse at a time. The lease lasts 15 minutes and is renewed in the background while a run works. |
| `postgres_snapshot_manifest.py` | Records which Bronze loads belong to each `snapshot_id`, so Silver can be rerun without reading SQL Server again. |
| `postgres_reconciliation_service.py` | After an interrupted write, checks whether the batch was really committed before trying again. |
| `dbt_jobs.py` | Runs dbt for Silver and Gold, records every run in `bronze.dbt_candidate_validation`, and stops on any failed model or test. |
| `postgres_dbt_gold.py` | Picks `gold_a` or `gold_b` for the next build and publishes it only if it is the tested build of this snapshot. |
| `postgres_gold_publish_service.py` | Moves the `gold.*` views, the current pointer and the publication audit to a new Gold build in one transaction, under the writer lease. |
| `postgres_run_cleanup.py` | After a successful run: deletes `history` rows invalid for more than 90 days, deletes run-audit rows (runs, loads, batches, checkpoints, rejected records, dbt results, Gold publications) older than 90 days, and drops tables left in `bronze_staging` by failed runs. |
| `ingestion_models.py` | Shared dataclass models: `RunAudit`, `TableLoadAudit`, `BatchLoadAudit`, `RejectedRecord`, and `TableSpec`. |
