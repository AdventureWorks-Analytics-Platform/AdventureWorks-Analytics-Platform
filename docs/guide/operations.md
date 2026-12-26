# Setup and operations

Install, run, schedule, test and recover. [Back to the README](../../README.md)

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

**dbt tests** run inside every `dbt build`: 69 data tests with Silver, 28 data tests and 1 unit test with Gold.

---

## Validation Status

| Phase | Description | Status |
|---|---|---|
| Phase 4A | Foundation: injectable services, pydantic-settings, TableSpec, result model | ✅ Done |
| Phase 4B | Bronze runtime: audit, quarantine, staging, retry/reconciliation, atomic publication | ✅ Done |
| Phase 4C | Silver with dbt: 17 history snapshots, 13 models, 69 data tests, snapshot pointer | ✅ Done |
| Phase 4D | Gold with dbt: 13 models, 28 data tests and 1 unit test, build aside in gold_a/gold_b, atomic view swap | ✅ Done |
| Phase 4E | CLI + focused delivery tests | ✅ Done |
| Category and channel | `product_category`, `product_subcategory`, `is_online_order` in Gold and in the report | ✅ Done |
| Purchasing | 3 Bronze and 3 Silver tables, `dim_vendor`, `fact_purchasing`, report page | ✅ Done |
| Customer segments | `customer_rfm` (RFM scores, segment, historical CLV), Customers page | ✅ Done |
| Inventory and production | 4 Bronze and 4 Silver tables, `dim_location`, `fact_inventory`, `fact_production`, report page | ✅ Done |
| Customer retention | `customer_cohort`, new / returning / retained customer charts | ✅ Done |
| Operations | Email alert, cleanup of old run-audit rows, one Airflow task per layer | ✅ Done; the split DAG has run on the real warehouse |
| Data catalogue | dbt docs on GitHub Pages, all 26 models described | ✅ Done |
| Store names | `store` in Bronze, store name instead of the account number in `dim_customer` | Built; the run on the real warehouse is still to do |

**Latest CI results (2026-12-25, commit `0082ece`):** 190 offline tests and 51 PostgreSQL integration tests passed. CI skips the 9 Airflow DAG tests, which need Airflow; run them in the container (see [Scheduling with Airflow](#scheduling-with-airflow)).
