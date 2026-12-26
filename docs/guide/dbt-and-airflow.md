# dbt and Airflow, a guide for learners

[Back to the README](../../README.md)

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

Try it by hand (after the [local dbt setup](operations.md#local-dbt-setup-windows)):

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
- **Alerts and on-call.** Here Healthchecks.io sends one email when a run fails or never happens (see [Email alerts](operations.md#email-alerts)). Companies send `on_failure_callback` to Slack or PagerDuty with an on-call rota.
- **Secrets.** Here they live in `.env`. Companies use Airflow connections backed by a secrets manager (Vault, AWS Secrets Manager).

### Problems teams often run into

- **Backfills and `catchup`.** Turning on a DAG with an old `start_date` and `catchup=True` starts one run per missed day. This DAG uses `catchup=False`.
- **Templates that need a logical date.** In Airflow 3 a manual run has no logical date, so templates like `{{ ts_nodash }}` fail. This DAG names its reports with the clock time instead (see the test).
- **Retries that are not safe.** A retry must not double-load data. Here it is safe because each layer starts over from the snapshot it was given and Gold is swapped atomically; the retry waits until a killed run's 15-minute writer lease has expired.
- **Heavy code at DAG parse time.** Airflow re-reads DAG files often, so DAG files should only define tasks, not query databases at import.
- **Two runs writing at once.** Prevented here by `max_active_runs=1` and the writer lease.
- **dbt and Airflow dependency clashes.** They are installed in separate virtualenvs inside the image (`/opt/airflow/aw-venv`, `/opt/airflow/dbt-venv`).
