# AdventureWorks Analytics Platform

AdventureWorks Analytics Platform is an **end-to-end data platform** built on the **Medallion architecture (Bronze → Silver → Gold)**. It moves data from SQL Server AdventureWorks2012 into a PostgreSQL warehouse, cleans and standardizes it, builds an analytical model, and serves a five-page Power BI report on sales, customers, inventory, production and purchasing.

In addition to the Bronze, Silver, and Gold layers, the system includes a **shared platform layer** used across the pipeline: configuration, connections, identity, retries, auditing, checkpoints, staging, quarantine, validation, and publication. This allows the pipeline to fail safely, rerun in a controlled manner, and preserve the last known-good data snapshot.

> **Core design principle:** Features use shared infrastructure; shared infrastructure does not depend on any specific feature.

**Interactive architecture diagram:** [open it in the browser](https://adventureworks-analytics-platform.github.io/AdventureWorks-Analytics-Platform/) (zoom, click a component to see its code links). Source: `docs/architecture/index.html`. Its counts are written by hand: update them when a table, model or DAG task is added.

**Data catalogue (dbt docs):** [open it in the browser](https://adventureworks-analytics-platform.github.io/AdventureWorks-Analytics-Platform/dbt/) to see what each table and column means and which tables it is built from. Source: the descriptions in `dbt/models/`; rebuilt by `.github/workflows/pages.yml` on each push to `main` that changes `dbt/`.

[![Architecture diagram](docs/architecture/preview.png)](https://adventureworks-analytics-platform.github.io/AdventureWorks-Analytics-Platform/)

## What the report answers

AdventureWorks is Microsoft's sample bicycle company, so every figure here is sample data (sales from 2011-05 to 2014-06). Figures checked on 2026-12-23.

| Question | Answer in the data | Report page |
|---|---|---|
| How much was sold? | $109.85M in 31,466 orders | Sales Performance |
| Which category and channel bring in the most? | Bikes are 86% of revenue; resellers 73%, online 27% | Category & Channel |
| Do customers come back? | In the 3rd month after the first order, 79.4% of stores buy again, 2.4% of individuals | Customers |
| Which vendors matter, and whose goods are rejected? | $63.8M bought from 86 vendors; the top 5 are 24.6%; about 3 in 100 received units are rejected | Purchasing |

## Recently added (December 2026)

| Addition | What changed | Details |
|---|---|---|
| dbt for Silver and Gold | Replaces the Python Silver and Gold; row history, tests and a safe Gold swap | [How dbt fits in](#how-dbt-and-airflow-fit-in-a-short-guide-for-learners) |
| Daily run with Airflow | 09:00 every day, one task per layer, so a failed layer is retried alone | [Scheduling with Airflow](#scheduling-with-airflow) |
| Email alert | Sent when a run fails or never happens | [Email alerts](#email-alerts) |
| Customer segments and retention | `customer_rfm`, `customer_cohort` | [Gold](#phase-4d--gold-safe-analytical-layer-star-schema) |
| Inventory and production | `fact_inventory`, `fact_production` | [Gold](#phase-4d--gold-safe-analytical-layer-star-schema) |
| Category, channel and purchasing | New columns in `dim_product` and `fact_sales`; `dim_vendor`, `fact_purchasing` | [Gold](#phase-4d--gold-safe-analytical-layer-star-schema) |
| Four new report pages | The report grew from 1 page to 5 | [Dashboard](#dashboard) |
| Faster runs | A full run went from 578 s to 241 s on the same PC (measured 2026-12-23) | [Bronze](#phase-4b--bronze-controlled-landing-zone) |
| Automatic cleanup | Run-audit rows and closed row history older than 90 days are deleted | [Shared infrastructure](#shared-infrastructure-srcsharedingestion) |
| Data catalogue | Every table and column described, on GitHub Pages | [Open it](https://adventureworks-analytics-platform.github.io/AdventureWorks-Analytics-Platform/dbt/) |

---

## Tech Stack

| Component | Technology |
|---|---|
| Language | Python 3.11 |
| Source DB | SQL Server + AdventureWorks2012 |
| Warehouse | PostgreSQL 15 (port 5432) |
| ORM / DB | SQLAlchemy 2.0, pyodbc, psycopg2 |
| Data processing | Pandas, NumPy |
| Configuration | pydantic-settings |
| Testing | pytest, pytest-cov |
| Code quality | Black, Flake8, MyPy (checked in CI); pylint, isort (local use) |
| SQL transformations | dbt Core 1.11.17, dbt-postgres 1.11.0 |
| Orchestration | Apache Airflow 3.4.1 (Docker, daily DAG with one task per layer) |
| Alerts | Healthchecks.io (email when the daily run fails or does not happen) |
| Infrastructure | Docker Compose (PostgreSQL, Airflow) |
| Reporting | Power BI |
| CI and docs | GitHub Actions, GitHub Pages |

---

## Local dbt setup (Windows)

The pipeline builds Silver and Gold with dbt, so `.venv-dbt` must exist before you run it. The pipeline passes its own PostgreSQL settings to dbt; the profile below is only needed to run dbt by hand. dbt is isolated from the Python ingestion environment to avoid dependency conflicts:

```powershell
py -3.11 -m venv .venv-dbt
.\.venv-dbt\Scripts\python.exe -m pip install -r requirements-dbt.txt
New-Item -ItemType Directory -Force "$env:USERPROFILE\.dbt" | Out-Null
if (-not (Test-Path "$env:USERPROFILE\.dbt\profiles.yml")) {
    Copy-Item .\dbt\profiles.yml.example "$env:USERPROFILE\.dbt\profiles.yml"
}
```

Set the `POSTGRES_*` environment variables for the PowerShell session before running dbt. The profile reads credentials from environment variables; dbt does not automatically load the application's `.env` file.

```powershell
.\.venv-dbt\Scripts\dbt.exe debug --project-dir .\dbt --profiles-dir "$env:USERPROFILE\.dbt"
```

---

## How dbt and Airflow fit in (a short guide for learners)

The work is split in three: **Python** moves data in, **dbt** turns it into Silver and Gold, and **Airflow** decides when it all runs.

```text
Airflow (09:00 daily)
  ├─ bronze: main.py --stage bronze   Python: SQL Server -> Bronze (staging, quarantine, checkpoints, audit)
  ├─ silver: main.py --stage silver   dbt build --selector silver (history snapshots + Silver models + tests)
  ├─ gold:   main.py --stage gold     dbt build --selector gold (Gold into the spare schema + tests, then swap)
  └─ validate_silver, validate_sales_kpis  (independent Python checks)
```

### dbt in this project

dbt runs SQL `select` statements and saves each result as a table. It also runs tests and knows the order to build things in, because each model says which other models it reads with `ref()` or `source()`.

| Piece | Where | What it does here |
|---|---|---|
| Sources | `dbt/models/sources.yml` | Declares the Bronze tables that Python loaded. dbt only reads them. |
| Snapshots | `dbt/snapshots/bronze_history.yml` | Keeps a history of every Bronze row, in the `history` schema (slowly changing dimension type 2: old versions are closed, not deleted). The pipeline deletes history rows that have been invalid for over 90 days. |
| Silver models | `dbt/models/silver/*.sql` | Clean, type and rename columns. One file = one table in `silver`. |
| Gold models | `dbt/models/gold/*.sql` | Dimensions, facts and two customer tables (`customer_rfm`, `customer_cohort`). One file = one table. |
| Tests | `*.yml` (`unique`, `not_null`, `relationships`, `accepted_values`) and `dbt/tests/*.sql` | A `.sql` test is a query that must return no rows, for example "Gold revenue equals Silver revenue". |
| Selectors | `dbt/selectors.yml` | `silver` and `gold` pick which part of the project one `dbt build` runs. |
| Macros | `dbt/macros/` | `generate_schema_name` writes to `silver`, `gold_a` or `gold_b` exactly; `refuse_current_gold` stops a build from overwriting the Gold that Power BI is reading. |

**`dbt build`** runs models, snapshots and tests together in dependency order, and stops what depends on a failed test. The Python job (`src/shared/ingestion/dbt_jobs.py`) calls it with `--vars` such as `source_snapshot_id` and `gold_schema`, then reads `target/run_results.json` and records the results in the warehouse.

**Safe Gold swap (blue/green).** Gold is built in whichever of `gold_a` / `gold_b` is not in use. Only after all tests pass does the pipeline repoint the views in the `gold` schema (what Power BI reads) to the new one. A failed build leaves the old Gold untouched, and the previous version is kept for rollback.

Try it by hand (after the "Local dbt setup" above):

```powershell
.\.venv-dbt\Scripts\dbt.exe ls --project-dir .\dbt --selector gold     # what would build
.\.venv-dbt\Scripts\dbt.exe compile --project-dir .\dbt -s customer_rfm  # see the final SQL in dbt\target
```

Do not run `dbt build --selector gold` by hand against the real warehouse: the pipeline chooses the spare schema and does the swap.

### Airflow in this project

Airflow runs tasks on a schedule, in order, and keeps a history of every run with its logs.

| Concept | Here |
|---|---|
| DAG (a workflow) | `adventureworks_daily` in `airflow/dags/adventureworks_daily.py` |
| Schedule | `0 9 * * *` in `Asia/Ho_Chi_Minh`, `catchup=False` (missed days are not run afterwards) |
| Tasks | 5 `BashOperator`s: `bronze`, `silver`, `gold`, then `validate_silver` and `validate_sales_kpis` in parallel |
| Passing data (XCom) | `bronze` returns its `snapshot_id` and `lease_owner_id`; `silver` and `gold` read them, so every layer works on the same snapshot |
| Retries, time limits | 1 retry per task after 20 minutes; limits: `bronze` 90 min, `silver` and `gold` 40 min, each check 15 min |
| One run at a time | `max_active_runs=1`, and each layer holds a writer lease in the warehouse while it works |
| Where it runs | Docker: `docker-compose.airflow.yml` (Airflow + its own Postgres for run history) |

Airflow only *starts* the pipeline. Everything that keeps data safe (checkpoints, quarantine, audit, the Gold swap) lives in the pipeline itself, so `python main.py` still runs all layers at once without Airflow.

**When a layer fails.** Only that task runs again, 20 minutes later; the finished layers are not repeated, so a failed `gold` does not read SQL Server again. To retry by hand, clear the failed task in the UI (keep "Downstream" selected).

- The writer lease is taken and released by each layer. It is free between tasks and during the retry delay. A killed task leaves its lease for up to 15 minutes, which is why the delay is 20.
- If another Bronze load started in between, `silver` refuses the older snapshot ("is not the newest") and `gold` refuses a Silver built from another snapshot. Clear `bronze` to start again.
- `bronze.pipeline_run_audit` gets one row per layer: `adventureworks.bronze`, `adventureworks.silver`, `adventureworks.gold`. A full `python main.py` run still writes one `adventureworks` row. The cleanup of old rows runs once, after Gold.

Common actions:

- Open the UI at http://localhost:8080 to see runs, task logs, and to pause or trigger the DAG.
- Run it now from the command line: `docker compose -f docker-compose.airflow.yml exec airflow airflow dags trigger adventureworks_daily`.
- After editing the DAG file, Airflow picks it up by itself (the project folder is mounted into the container).

### Things that differ in bigger companies

- **Executors and scale.** Here one container runs everything (LocalExecutor). Larger teams use CeleryExecutor or KubernetesExecutor so tasks run on separate workers.
- **One task per step.** Here each layer is one task, so a failed layer can be retried alone. Bigger DAGs often go further and turn each source table or each dbt model into a task (for example with Cosmos).
- **dbt in CI and environments.** Teams keep `dev`, `staging` and `prod` targets, build only changed models in pull requests (`state:modified+` with `--defer`), and use `dbt source freshness` to catch late data.
- **Incremental models.** Here every model is rebuilt in full, which is fine for this data size. Large fact tables use `materialized='incremental'` to add only new rows.
- **Alerts and on-call.** Here Healthchecks.io sends one email when a run fails or never happens (see [Email alerts](#email-alerts)). Companies send `on_failure_callback` to Slack or PagerDuty with an on-call rota.
- **Secrets.** Here they live in `.env`. Companies use Airflow connections backed by a secrets manager (Vault, AWS Secrets Manager).

### Problems teams often run into

- **Backfills and `catchup`.** Turning on a DAG with an old `start_date` and `catchup=True` starts one run per missed day. This DAG uses `catchup=False`.
- **Templates that need a logical date.** In Airflow 3 a manual run has no logical date, so templates like `{{ ts_nodash }}` fail. This DAG names its reports with the clock time instead (see the test).
- **Retries that are not safe.** A retry must not double-load data. Here it is safe because each layer starts over from the snapshot it was given and Gold is swapped atomically; the retry waits until a killed run's 15-minute writer lease has expired.
- **Heavy code at DAG parse time.** Airflow re-reads DAG files often, so DAG files should only define tasks, not query databases at import.
- **Two runs writing at once.** Prevented here by `max_active_runs=1` and the writer lease.
- **dbt and Airflow dependency clashes.** They are installed in separate virtualenvs inside the image (`/opt/airflow/aw-venv`, `/opt/airflow/dbt-venv`).

---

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
| `SalesBronzeIngestionJob` | `sales_order_header`, `sales_order_detail`, `customer`, `sales_territory`, `sales_person` |
| `PersonBronzeJob` | `person` |
| `ProductionBronzeJob` | `product`, `product_category`, `product_subcategory`, `location`, `product_inventory`, `work_order`, `scrap_reason` |
| `PurchasingBronzeJob` | `purchase_order_header`, `purchase_order_detail`, `vendor` |

Each table is read in batches using a stable ordering key and written with PostgreSQL `COPY`. Data passes through per-run/load staging, receives lineage metadata, records audit/checkpoint information, quarantines rejected rows (by default a single one stops the load, see `quarantine_service.py` [below](#shared-infrastructure-srcsharedingestion)), and retries transient failures. Data is published to Bronze only after all staging data passes validation. If a failure occurs, reconciliation and deterministic identity identify what has already been committed without blindly appending duplicates.

### Phase 4C — Silver: Raw Data → Analytical Source

Before Silver runs, `BronzeSnapshotGate` checks that all 16 required Bronze results exist, completed with an accepted status, were published, include run/load identities, and belong to the pipeline's expected `snapshot_id`. This prevents Silver from starting with a missing or failed Bronze target, or with a result explicitly tagged to a different pipeline snapshot.

The `snapshot_id` groups the outputs of one pipeline execution; it is not a SQL Server transaction snapshot. The gate does not freeze the source database or guarantee that all 16 extracts observed the exact same point in time.

Silver is built by dbt (`dbt/models/silver`), in one `dbt build --selector silver`:

1. 16 snapshots (`dbt/snapshots/bronze_history.yml`) record every changed Bronze row in the `history` schema, using the row hash `_record_hash`. A row that stopped being valid keeps its `dbt_valid_to`; rows not valid for more than 90 days are deleted after each successful full or Gold run.
2. 13 models rebuild the Silver tables in place, one row per key (the latest load wins), followed by tests (keys, nulls, blank names, relationships).

Bronze has 16 targets, but Silver publishes 13 tables: it is an analytical layer, not a one-to-one copy of Bronze. Three Bronze tables are only lookups: `bronze.person` adds names to individual customers and salespeople, and `bronze.product_subcategory` and `bronze.product_category` add the category columns to `product_clean`.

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
           │    ├─→ BronzeSnapshotGate      # Validate 16 Bronze tables share snapshot_id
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
dbt/                             # dbt project: 16 snapshots, 13 Silver and 13 Gold models, tests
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
    G1 --> H[Merge 16 Bronze results]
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

---

## Operational CLI

Instead of `python main.py` (which runs the full pipeline with default settings), the CLI provides more precise control:

```bash
# Run the full pipeline (Bronze → Silver → Gold) and write a JSON report
python -m src.app.cli --mode full --stage full --report logs/pipeline.json

# Run Bronze only and write a Markdown report
python -m src.app.cli --stage bronze --report logs/bronze.md --report-format markdown

# Run Silver independently when Bronze data from a previous run is available (recovery).
# Use the snapshot_id and lease_owner_id reported by the failed run.
python -m src.app.cli --stage silver --recovery-snapshot-id <snapshot_id> --lease-owner-id <lease_owner_id>

# Run Gold independently from a specific Silver snapshot
python -m src.app.cli --stage gold --source-snapshot-id <snapshot_id>
```

**Parameter descriptions:**

- `--recovery-snapshot <file.json>`: Use this to rerun Silver without re-extracting Bronze. Pass the JSON report from the previous Bronze run; the pipeline reads its `snapshot_id` to determine which Bronze data to use.
- `--recovery-snapshot-id <id>` + `--lease-owner-id <owner>`: snapshot recovery. Every run report contains `lease_owner_id`; the Bronze snapshot manifest (`bronze.pipeline_snapshot_manifest.lease_owner_id`) stores the same value. A recovery run renews that lease while it is still live (an orchestrator holds it; it is not released at the end). If the lease was released or has expired, including an expired lease row left by the crashed run itself, the recovery run takes it over with the same owner id and releases it at the end (it fails with `failed_stage=lock` if another live owner holds it). Recovery without `--lease-owner-id` fails with `failed_stage=configuration`. Only the newest Bronze snapshot can be recovered, because Bronze is loaded in place.
- `--source-snapshot-id <id>`: Use this when running Gold independently. Specify the `snapshot_id` of the published Silver data that Gold should read. Gold reads the published Silver metadata (`silver.silver_current_pointer`); if the pointer does not serve that snapshot, Gold returns an audited `FAILED` result instead of crashing.
- Silver is rebuilt in place in the `silver` schema, in the same dbt run that records Bronze row history in the `history` schema. If a dbt test fails, the pipeline stops before Gold; Silver may then hold the failed data, while Gold keeps serving the last good version.
- Gold is built in `gold_a` or `gold_b`, whichever is not in use, and the `gold.*` views switch to it once its tests pass. The other schema keeps the previous version until the next build.
- Every dbt build is recorded in `bronze.dbt_candidate_validation`. History rows that stopped being valid more than 90 days ago are deleted after each successful full or Gold run. So are run-audit rows older than 90 days, except those needed by the current Silver, the current or previous Gold, the highest Gold version, or the newest ready Bronze snapshot.

**Result status meanings:**

| Status | Meaning | Exit code |
|---|---|---|
| `SUCCESS` | The entire pipeline completed with no rejected rows | `0` |
| `SUCCESS_WITH_REJECTIONS` | The pipeline completed, but some rows were quarantined (no more than `BRONZE_REJECTED_THRESHOLD` per table) | `0` |
| `PARTIAL_SUCCESS` | Reserved: the CLI maps it, but the pipeline does not return it today | `2` |
| `FAILED` | A stage failed and the pipeline stopped | `1` |

> Exit code `0` is returned for both `SUCCESS` and `SUCCESS_WITH_REJECTIONS` because rejected rows within the limit you set are accepted (source data can contain errors). CI/CD scripts use the exit code to decide whether to continue. If writing the report fails (for example, because the disk is full or permission is denied), the exit code will be non-zero even if the pipeline itself succeeded.

---

## Configuration and Runtime

The full pipeline connects to two databases: a source SQL Server that already contains `AdventureWorks2012`, and a target PostgreSQL warehouse. This repository's Docker Compose file starts PostgreSQL only; it does not install SQL Server or provision the source database. `Settings` loads environment variables and can also read a local `.env` file. Copy `.env.example` to `.env`, then replace the placeholders with values for your machine.

For Windows Authentication, set `SQL_SERVER_HOST` to your reachable SQL Server host or `host\instance`; the Windows account running the pipeline must have access to `AdventureWorks2012`. For SQL Server authentication, set `SQL_SERVER_AUTH_MODE=sql` and provide `SQL_SERVER_USERNAME` and `SQL_SERVER_PASSWORD`.

Set a unique local `POSTGRES_PASSWORD` in `.env` before starting Compose. The Compose service publishes PostgreSQL on `127.0.0.1` only and refuses to start without that password. `.env` is ignored by Git; never commit it or put production credentials in `.env.example`. These local-development settings are not a production deployment recipe.

Docker Compose initializes the PostgreSQL schemas `bronze`, `bronze_staging`, `silver`, and `gold`, along with metadata tables, when the database volume is first created (through `init-db.sql`).

---

## Running the Application

**Step 1 — Create and configure your local environment:**

```powershell
Copy-Item .env.example .env
```

Edit `.env` before continuing. Set `SQL_SERVER_HOST` to your SQL Server instance and choose a non-empty, unique `POSTGRES_PASSWORD`. The source SQL Server and `AdventureWorks2012` database must already be installed and accessible; this repository does not create them.

**Step 2 — Create the Python environment and install dependencies:**

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

**Step 3 — Start the PostgreSQL warehouse:**

```powershell
docker compose up -d postgres
```

**Step 4 — Run the pipeline:**

```powershell
python main.py
```

`PlatformBootstrapJob` creates application schemas and metadata tables as needed. Docker loads `init-db.sql` only when it initializes a new PostgreSQL data volume.

**Prerequisites:**

- Python 3.11 with dependencies installed in `.venv` (`pip install -r requirements.txt`)
- Docker Desktop running (for PostgreSQL)
- SQL Server with the `AdventureWorks2012` database accessible
- ODBC Driver 17 for SQL Server installed
- `.env` created from `.env.example` and configured for both database connections

If you do not have access to an AdventureWorks2012 SQL Server instance, you cannot run the full ingestion pipeline. You can still run the offline unit tests without either database.

---

## Testing

**Unit tests — no database required; can run offline:**

```powershell
python -m pytest -m "not integration" -q
```

Unit tests use mocks and in-memory objects instead of a real database. For example:
- `AuditService` (in-memory) instead of `PostgresAuditService` (writes to the database)
- `QuarantineService` (in-memory list) instead of `PostgresQuarantineService` (writes to `bronze.rejected_records`)
- Pipeline logic, transformation rules, KPI formulas, and retry behavior can all be tested without a database

Unit tests verify:
- Transformation logic (for example, date casting and null handling)
- Whether rejected rows are quarantined correctly
- Whether retries occur the expected number of times
- Whether Gold KPIs are calculated according to their formulas
- Whether stage gates block execution when Bronze is incomplete

**Integration tests — require live SQL Server and PostgreSQL instances:**

```powershell
python -m pytest -q
```

Tests marked `@pytest.mark.integration` connect to the databases, read and write data, and verify end-to-end behavior. CI always runs the PostgreSQL tests in a throwaway container (`docker-compose.integration.yml`); it runs the SQL Server tests only when a SQL Server is configured for the repository.

**44 test files** cover: architecture contracts; Bronze (extraction, staging, audit, quarantine, retry, checkpoint, publication, resume); Silver (dbt models, tests, row history, gating); and Gold (dbt build, tests, swap, publication, constraints, retry, reruns, publication preservation); and the Airflow DAG.

**dbt tests** run inside every `dbt build`: 68 data tests with Silver, 28 data tests and 1 unit test with Gold.

---

## Validation Status

| Phase | Description | Status |
|---|---|---|
| Phase 4A | Foundation: injectable services, pydantic-settings, TableSpec, result model | ✅ Done |
| Phase 4B | Bronze runtime: audit, quarantine, staging, retry/reconciliation, atomic publication | ✅ Done |
| Phase 4C | Silver with dbt: 16 history snapshots, 13 models, 68 data tests, snapshot pointer | ✅ Done |
| Phase 4D | Gold with dbt: 13 models, 28 data tests and 1 unit test, build aside in gold_a/gold_b, atomic view swap | ✅ Done |
| Phase 4E | CLI + focused delivery tests | ✅ Done |
| Category and channel | `product_category`, `product_subcategory`, `is_online_order` in Gold and in the report | ✅ Done |
| Purchasing | 3 Bronze and 3 Silver tables, `dim_vendor`, `fact_purchasing`, report page | ✅ Done |
| Customer segments | `customer_rfm` (RFM scores, segment, historical CLV), Customers page | ✅ Done |
| Inventory and production | 4 Bronze and 4 Silver tables, `dim_location`, `fact_inventory`, `fact_production`, report page | ✅ Done |
| Customer retention | `customer_cohort`, new / returning / retained customer charts | ✅ Done |
| Operations | Email alert, cleanup of old run-audit rows, one Airflow task per layer | ✅ Done; the split DAG has run on the real warehouse |
| Data catalogue | dbt docs on GitHub Pages, all 26 models described | ✅ Done |

**Latest CI results (2026-12-25, commit `0082ece`):** 190 offline tests and 51 PostgreSQL integration tests passed. CI skips the 9 Airflow DAG tests, which need Airflow; run them in the container (see [Scheduling with Airflow](#scheduling-with-airflow)).

---

## Dashboard

The dashboard is the final data consumption layer. It reads the tested `gold.*` views. The report is `Dashboard/SalesPerformance.pbix`, with 5 pages:

| Page | Shows |
|---|---|
| Sales Performance | Revenue, orders, average order value; by month, salesperson and territory; top 10 products and top customers |
| Customers | RFM segments with their revenue; new and returning customers by month; retention by months since the first order |
| Inventory & Production | Stock units, value, stock-outs and low stock by location; scrap, late work orders and production days by scrap reason |
| Category & Channel | Revenue by category (drill down to subcategory), by channel, and the two crossed |
| Purchasing | Purchase cost by month, top 10 vendors by cost and by rejection rate, share of the top 5 vendors |

The image shows the first page as it was in September 2026. Since then its top 10 products are ranked by revenue, and the other four pages were added.

![Sales Performance Dashboard](Dashboard/SalesPerformanceDashboard.png)

## Scheduling with Airflow

`docker-compose.airflow.yml` runs Airflow 3 (standalone, LocalExecutor) next to the warehouse container:

```bash
docker compose -f docker-compose.airflow.yml up -d --build   # UI: http://localhost:8080
```

- DAG `adventureworks_daily` (`airflow/dags/`) is scheduled for 09:00 Asia/Ho_Chi_Minh: `bronze`, `silver` and `gold` (each one `main.py --stage ...` call), then `validate_silver` and `validate_sales_kpis` in parallel. It starts paused.
- The pipeline keeps its own writer lease, audit tables and safe Gold swap; Airflow only schedules it and keeps run history and logs.
- Each task retries once after 20 minutes (longer than the 15-minute writer lease a killed run leaves behind). Time limits: `bronze` 90 minutes, `silver` and `gold` 40 minutes each, each validator 15 minutes.
- The containers restart with Docker (`restart: unless-stopped`), so a PC restart does not skip the 09:00 run as long as Docker Desktop starts.
- The container runs `airflow/start.sh` instead of `airflow standalone`: the scheduler starts only after the API server answers, so a run caught up after a restart does not fail with "Connection refused". It also makes one call to the API that tasks use, because the first call takes about 30 seconds and would time out the first task. Task logs are kept in the `airflow_logs` volume.
- DAG tests: `docker compose -f docker-compose.airflow.yml exec airflow bash -c "cd /opt/aw && python -m pytest tests/test_airflow_dag.py"` (skipped on the host, which has no Airflow).
- From the container, SQL Server is reached at `host.docker.internal:1433` with a read-only SQL login (FreeTDS driver) and the warehouse at `adventureworks-warehouse:5432`. Create the login once with `scripts/setup/enable_sql_login.ps1`, which writes it to `.env`.

### Email alerts

[Healthchecks.io](https://healthchecks.io) emails you when the daily run fails, and also when it does not happen at all (PC or Docker off, DAG paused). When a run ends, the DAG calls the check's address: `<address>` after a good run, `<address>/fail` after a final failure (retries used up). If no call arrives in time, Healthchecks.io sends the email by itself.

1. Create a Healthchecks.io account and add a check with schedule type **Cron**, expression `0 9 * * *`, time zone `Asia/Saigon`, grace time **1 hour 30 minutes**. A normal run takes a few minutes; a failed try, the 20-minute wait and a second run still fit. A longer run sends an early "down" email, then an "up" email when it finishes.
2. Copy the check's ping URL into `.env` in the project folder: `HEALTHCHECKS_PING_URL=<your ping URL>`. Treat it as a secret: anyone who has it can send false signals.
3. Load it when no run is active: `docker compose -f docker-compose.airflow.yml up -d airflow` (a plain `restart` does not re-read `.env`).

Without the variable the DAG works as before and sends nothing. A failed ping only leaves a warning in the DAG processor log; it never changes the result of the run.

