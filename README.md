# AdventureWorks Analytics Platform

AdventureWorks Analytics Platform is an **end-to-end data platform** built on the **Medallion architecture (Bronze → Silver → Gold)**. It moves data from SQL Server AdventureWorks2012 into a PostgreSQL warehouse, cleans and standardizes it, builds an analytical model, and serves Sales Performance reporting.

In addition to the Bronze, Silver, and Gold layers, the system includes a **shared platform layer** used across the pipeline: configuration, connections, identity, retries, auditing, checkpoints, staging, quarantine, validation, and publication. This allows the pipeline to fail safely, rerun in a controlled manner, and preserve the last known-good data snapshot.

> **Core design principle:** Features use shared infrastructure; shared infrastructure does not depend on any specific feature.

---

## Tech Stack

| Component | Technology |
|---|---|
| Language | Python 3.11 |
| Source DB | SQL Server + AdventureWorks2012 |
| Warehouse | PostgreSQL 5432 |
| ORM / DB | SQLAlchemy 2.0, pyodbc, psycopg2 |
| Data processing | Pandas, NumPy, PyArrow |
| Configuration | pydantic-settings |
| Testing | pytest, pytest-cov |
| Code quality | Black, Flake8, MyPy, pylint, isort |
| SQL transformations | dbt Core 1.11.17, dbt-postgres 1.11.0 |
| Infrastructure | Docker Compose (PostgreSQL) |
| Reporting | Power BI |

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

## Medallion Architecture

```text
Source (SQL Server — AdventureWorks2012)
    ↓  Extract
Bronze Layer   — raw data + audit / lineage / staging / quarantine
    ↓  dbt: record history, clean, test
Silver Layer   — 6 standardized tables with snapshot identity
    ↓  dbt: model, test, swap
Gold Layer     — star schema: 5 dimensions + fact_sales
    ↓
Dashboard      — Sales Performance reporting (Power BI)
```

| Layer | Role | Outcome |
|---|---|---|
| Bronze | Raw landing with audit and lineage | Source data, per-run staging, rejected records, retry-safe publication |
| Silver | Cleaning and standardization (dbt) | 6 clean analytical tables, Bronze row history in `history` |
| Gold | Analytical model (dbt) | 5 dimensions, `fact_sales`, tested, current + 1 previous version |
| Dashboard | Consumption / reporting | Sales Performance reporting from analytical output |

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
- Domain ownership is separated into Sales, Person, and Production.

### Phase 4B — Bronze: Controlled Landing Zone

Bronze receives raw data from SQL Server AdventureWorks2012 through three domain jobs:

| Domain Job | Bronze targets |
|---|---|
| `SalesBronzeIngestionJob` | `sales_order_header`, `sales_order_detail`, `customer`, `sales_territory`, `sales_person` |
| `PersonBronzeJob` | `person` |
| `ProductionBronzeJob` | `product` |

Each table is read in batches using a stable ordering key. Data passes through per-run/load staging, receives lineage metadata, records audit/checkpoint information, quarantines rejected rows, and retries transient failures. Data is published to Bronze only after all staging data passes validation. If a failure occurs, reconciliation and deterministic identity identify what has already been committed without blindly appending duplicates.

### Phase 4C — Silver: Raw Data → Analytical Source

Before Silver runs, `BronzeSnapshotGate` checks that all 7 required Bronze results exist, completed with an accepted status, were published, include run/load identities, and belong to the pipeline's expected `snapshot_id`. This prevents Silver from starting with a missing or failed Bronze target, or with a result explicitly tagged to a different pipeline snapshot.

The `snapshot_id` groups the outputs of one pipeline execution; it is not a SQL Server transaction snapshot. The gate does not freeze the source database or guarantee that all seven extracts observed the exact same point in time.

Silver is built by dbt (`dbt/models/silver`), in one `dbt build --selector silver`:

1. 7 snapshots (`dbt/snapshots/bronze_history.yml`) record every changed Bronze row in the `history` schema, using the row hash `_record_hash`. A row that stopped being valid keeps its `dbt_valid_to`; rows not valid for more than 90 days are deleted after each successful run.
2. 6 models rebuild the Silver tables in place, one row per key (the latest load wins), followed by 32 tests (keys, nulls, blank names, relationships).

Bronze has 7 targets, but Silver publishes 6 tables because this is a Sales-focused analytical layer, not a one-to-one copy of Bronze. `bronze.person` is a lookup dependency used to add names to individual customers and salespeople.

**Output — 6 clean tables:**

```text
silver.sales_order_header_clean
silver.sales_order_detail_clean
silver.customer_clean
silver.sales_territory_clean
silver.product_clean
silver.sales_person_clean
```

When a test fails the run stops before Gold. Silver is replaced in place, so it may then hold the failed data while Gold keeps serving the last good version. After the tests pass, `silver.silver_current_pointer` records the snapshot Silver holds, and Gold only reads Silver for that snapshot.

### Phase 4D — Gold: Safe Analytical Layer (Star Schema)

Gold builds a star schema for sales, inventory and production, plus a customer mart:

```text
gold.dim_date
gold.dim_customer
gold.dim_product
gold.dim_territory
gold.dim_salesperson
gold.fact_sales          (grain: sales_order_detail_id)
gold.customer_rfm        (grain: customer; RFM scores 1-5, segment, historical CLV)
gold.dim_location
gold.fact_inventory      (grain: product + location, as of the run; stock-out / reorder / overstock flags)
gold.fact_production     (grain: work order; scrap rate, production days, late)
```

Gold is built by dbt (`dbt/models/gold`) and tested before anyone sees it: primary and foreign keys, not-null and unique columns, and a test that revenue, quantity and order counts match Silver exactly.

Gold is never built in the schema consumers read. The pipeline builds it in `gold_a` or `gold_b`, whichever is not in use, and records the dbt result in `bronze.dbt_candidate_validation`. Only when every test passed does one transaction repoint the stable views `gold.dim_*` / `gold.fact_sales`, `gold.gold_current_pointer` and `gold.gold_publication_audit` to the new build. If anything fails, the previous version keeps serving (fail-closed). The other schema keeps the previous version until the next build, so there is always one version to go back to. A dbt pre-hook refuses to rebuild the schema in use.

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
           │    ├─→ ProductionBronzeJob     # Extract product
           │    ├─→ BronzeSnapshotGate      # Validate 7 Bronze tables share snapshot_id
           │    └─→ DbtSilverJob            # dbt: history snapshots + 6 Silver tables + tests
           ├─→ DbtGoldJob                  # dbt: star schema in gold_a/gold_b + tests, then swap
           └─→ PostgresRunCleanup          # Delete old history rows + leftover Bronze staging

src/
├── app/                         # Orchestration: pipeline runner, gates, CLI, reporter
│   ├── app.py
│   ├── pipeline_runner.py
│   ├── bronze_to_silver_pipeline.py
│   ├── bronze_snapshot_gate.py
│   ├── cli.py
│   └── reporter.py
├── core/                        # Settings (pydantic-settings)
├── shared/                      # Shared ingestion infrastructure
│   ├── connectors/              # SQL Server + PostgreSQL connectors
│   ├── ingestion/               # Audit, staging, quarantine, retry, checkpoint, publish
│   ├── services/                # ConnectionHealthService
│   └── security/                # Log redaction (che password/credentials trong log)
├── features/
│   ├── Sales_Performance/       # Sales Bronze + domain logic
│   │   ├── domain/bronze/       # SalesExtractor, BronzeLoader, BronzeValidator
│   │   └── jobs/                # Sales Bronze jobs
│   ├── Person/                  # Person Bronze ownership
│   └── Production/              # Product/Production Bronze ownership
└── utils/                       # Logger, helpers

scripts/
├── source/                      # Extraction / profiling from the source system
├── ingestion/                   # Operational ingestion wrappers
├── transformation/              # Silver validation script
└── warehouse/                   # PostgreSQL schema, DDL, Gold validation scripts

dbt/                             # dbt project: snapshots, Silver and Gold models, tests
tests/                           # 43 test files — contract, unit, integration
docs/                            # Architecture, execution evidence, project notes
notebooks/                       # Exploratory and analytical notebooks
Dashboard/                       # Dashboard assets and preview image
docker-compose.yml               # Local PostgreSQL warehouse
requirements.txt                 # Python dependencies
```

## Workflow overview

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
    G1 --> H[Merge 7 Bronze results]
    G2 --> H
    G3 --> H
    H --> I[Annotate snapshot_id]
    I --> J[BronzeSnapshotGate]
    J -->|fail| X3[FAILED Bronze gate]
    J -->|pass| K[dbt snapshot: Bronze row history]
    K --> L[dbt: 6 Silver tables in place + tests]
    L -->|fail| X4[FAILED Silver, Gold unchanged]
    L -->|pass| P3[Update silver current pointer]
    P3 --> V[dbt: Gold in gold_a or gold_b, the one not in use + tests]
    V -->|fail| AC[Keep current Gold]
    V -->|pass| AB[One transaction: views, pointer, audit]
    AB --> CL[Delete history rows invalid for > 90 days]
    CL --> R[PipelineRunner result]
```

---

### Shared Infrastructure (`src/shared/ingestion/`)

This is a collection of reusable services injected into every domain job. Each service addresses a specific operational concern:

| File | Purpose |
|---|---|
| `audit_service.py` | Records complete pipeline run history in PostgreSQL: every run, table, and batch has its own record. If the pipeline crashes, its exact progress is known. |
| `staging_manager.py` | New data is not written directly to the production table. It is written to a staging table first and swapped into place only after all validation passes. |
| `quarantine_service.py` | A bad row (for example, a failed type cast or missing primary key) does not fail the whole batch. It is stored separately in `bronze.rejected_records` with the failure reason for later review. |
| `checkpoint_manager.py` | Records the last successfully committed batch. If the pipeline is interrupted, the next run skips completed batches and resumes from where it stopped. |
| `retry_policy.py` | Automatically retries up to 3 times with increasing delays for transient errors (such as intermittent database connections or timeouts) instead of failing immediately. |
| `postgres_publish_service.py` | Publishes Bronze by swapping staging data into the production table in one transaction, and records which snapshot Silver holds (`silver.silver_current_pointer`). |
| `dbt_jobs.py` | Runs dbt for Silver and Gold, records every run in `bronze.dbt_candidate_validation`, and stops on any failed model or test. |
| `postgres_dbt_gold.py` | Picks `gold_a` or `gold_b` for the next build and publishes it only if it is the tested build of this snapshot. |
| `postgres_gold_publish_service.py` | Moves the `gold.*` views, the current pointer and the publication audit to a new Gold build in one transaction, under the writer lease. |
| `postgres_run_cleanup.py` | After a successful run: deletes `history` rows invalid for more than 90 days and drops tables left in `bronze_staging` by failed runs. |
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
- `--recovery-snapshot-id <id>` + `--lease-owner-id <owner>`: snapshot recovery. Every run report contains `lease_owner_id`; the Bronze snapshot manifest (`bronze.pipeline_snapshot_manifest.lease_owner_id`) stores the same value. A recovery run renews that lease while it is still live (an orchestrator holds it; it is not released at the end). If the lease was released or has expired, including an expired lease row left by the crashed run itself, the recovery run takes it over with the same owner id and releases it at the end (it fails with `failed_stage=lock` if another live owner holds it). Recovery without `--lease-owner-id` fails with `failed_stage=configuration`.
- `--source-snapshot-id <id>`: Use this when running Gold independently. Specify the `snapshot_id` of the published Silver data that Gold should read. Gold reads the published Silver metadata (`silver.silver_current_pointer`); if the pointer does not serve that snapshot, Gold returns an audited `FAILED` result instead of crashing.
- Silver is rebuilt in place in the `silver` schema, in the same dbt run that records Bronze row history in the `history` schema. If a dbt test fails, the pipeline stops before Gold; Silver may then hold the failed data, while Gold keeps serving the last good version.
- Gold is built in `gold_a` or `gold_b`, whichever is not in use, and the `gold.*` views switch to it once its tests pass. The other schema keeps the previous version until the next build.
- Every dbt build is recorded in `bronze.dbt_candidate_validation`. History rows that stopped being valid more than 90 days ago are deleted after each successful run.

**Result status meanings:**

| Status | Meaning | Exit code |
|---|---|---|
| `SUCCESS` | The entire pipeline completed with no rejected rows | `0` |
| `SUCCESS_WITH_REJECTIONS` | The pipeline completed, but some rows were quarantined (invalid data was isolated without failing the pipeline) | `0` |
| `PARTIAL_SUCCESS` | Some stages completed and others were skipped | `2` |
| `FAILED` | A stage failed and the pipeline stopped | `1` |

> Exit code `0` is returned for both `SUCCESS` and `SUCCESS_WITH_REJECTIONS` because rejected rows are expected (source data can contain errors) and do not indicate a system failure. CI/CD scripts use the exit code to decide whether to continue. If writing the report fails (for example, because the disk is full or permission is denied), the exit code will be non-zero even if the pipeline itself succeeded.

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

Tests marked `@pytest.mark.integration` connect to the databases, read and write data, and verify end-to-end behavior. CI runs this test lane only when the database prerequisites are available.

**43 test files** cover: architecture contracts; Bronze (extraction, staging, audit, quarantine, retry, checkpoint, publication, resume); Silver (dbt models, tests, row history, gating); and Gold (dbt build, tests, swap, publication, constraints, retry, reruns, publication preservation).

---

## Validation Status

| Phase | Description | Status |
|---|---|---|
| Phase 4A | Foundation: injectable services, pydantic-settings, TableSpec, result model | ✅ Done |
| Phase 4B | Bronze runtime: audit, quarantine, staging, retry/reconciliation, atomic publication | ✅ Done |
| Phase 4C | Silver with dbt: history snapshots, 6 models, 32 tests, snapshot pointer | ✅ Done |
| Phase 4D | Gold with dbt: build aside in gold_a/gold_b, tests, atomic view swap | ✅ Done |
| Phase 4E | CLI + focused delivery tests | ✅ Done |

**Latest test results:** 179 unit tests and 43 PostgreSQL integration tests passed

---

## Dashboard

The dashboard is the final data consumption layer. It presents Sales Performance metrics to business users based on analytical tables validated in Silver/Gold.

![Sales Performance Dashboard](Dashboard/SalesPerformanceDashboard.png)

## Scheduling with Airflow

`docker-compose.airflow.yml` runs Airflow 3 (standalone, LocalExecutor) next to the warehouse container:

```bash
docker compose -f docker-compose.airflow.yml up -d --build   # UI: http://localhost:8080
```

- DAG `adventureworks_daily` (`airflow/dags/`) runs at 09:00 Asia/Ho_Chi_Minh: `run_pipeline` (`main.py`), then `validate_silver` and `validate_sales_kpis`. It starts paused.
- The pipeline keeps its own writer lease, audit tables and safe Gold swap; Airflow only schedules it and keeps run history and logs.
- Each task retries once after 20 minutes (longer than the 15-minute writer lease a killed run leaves behind); `run_pipeline` is stopped after 2 hours and each validator after 15 minutes. There are no failure alerts yet: check the UI.
- The containers restart with Docker (`restart: unless-stopped`), so a PC restart does not skip the 09:00 run as long as Docker Desktop starts.
- DAG tests: `docker compose -f docker-compose.airflow.yml exec airflow bash -c "cd /opt/aw && python -m pytest tests/test_airflow_dag.py"` (skipped on the host, which has no Airflow).
- From the container, SQL Server is reached at `host.docker.internal:1433` with a read-only SQL login (FreeTDS driver) and the warehouse at `adventureworks-warehouse:5432`. Create the login once with `scripts/setup/enable_sql_login.ps1`, which writes it to `.env`.

