# AdventureWorks Analytics Platform

A data platform that collects sales, customer, production and purchasing data from SQL Server, cleans and tests it, and serves a five-page Power BI report. It runs by itself every morning. The data is AdventureWorks, Microsoft's sample bicycle company, so every figure here is sample data.

**Look around without installing anything:** [interactive architecture diagram](https://adventureworks-analytics-platform.github.io/AdventureWorks-Analytics-Platform/) · [data catalogue](https://adventureworks-analytics-platform.github.io/AdventureWorks-Analytics-Platform/dbt/) (what every table and column means)

## What the data shows

<img src="docs/readme/results.svg" width="480" alt="Revenue $109.85M from 31,465 orders. Bikes are 86% of revenue, resellers 73%. In the 3rd month after the first order 79.4% of stores and 2.4% of individuals buy again. $63.8M bought from 86 vendors, about 3 in 100 received units rejected.">

Sales run from May 2011 to June 2014. Figures checked on 2026-12-23. The order card in the report shows one more (31.466K) because of a hand-typed row in its model. The source has no received date, so on-time delivery by vendor cannot be measured.

### The report

`Dashboard/SalesPerformance.pbix` reads the tested `gold.*` views.

| Page | Shows |
|---|---|
| Sales Performance | Revenue, orders, average order value; by month, salesperson and territory; top 10 products and top 20 customers by revenue |
| Customers | Customer segments (RFM) with their revenue; new and returning customers by month; retention |
| Inventory & Production | Stock units, value, stock-outs and low stock by location; scrap, late work orders and production days |
| Category & Channel | Revenue by category (drill down to subcategory), by channel, and the two crossed |
| Purchasing | Purchase cost by month, top 10 vendors by cost and by rejection rate, share of the top 5 vendors |

![Sales Performance page](Dashboard/SalesPerformanceDashboard.png)

<details>
<summary>Pictures of the other four pages</summary>

![Customers page](Dashboard/CustomersDashboard.png)

![Inventory & Production page](Dashboard/InventoryProductionDashboard.png)

![Category & Channel page](Dashboard/CategoryChannelDashboard.png)

![Purchasing page](Dashboard/PurchasingDashboard.png)

</details>

## What the platform does

<img src="docs/readme/blueprint.svg" width="480" alt="In: 17 SQL Server tables. Work: Python loads, dbt cleans, models and tests, Airflow runs it daily at 09:00. Out: a five-page Power BI report fed by 13 tested tables.">

| Part | Technology |
|---|---|
| Source | SQL Server, AdventureWorks2012 |
| Load | Python 3.11, Pandas, NumPy, SQLAlchemy 2.0, pyodbc, psycopg2, pydantic-settings |
| Warehouse | PostgreSQL 15 (Docker) |
| Transform and test | dbt Core 1.11.17, dbt-postgres 1.11.0 |
| Schedule | Apache Airflow 3.4.1 (Docker) |
| Alert | Healthchecks.io email |
| Report | Power BI |
| Quality and delivery | pytest, Black, Flake8, MyPy, GitHub Actions, GitHub Pages |

## Architecture

<img src="docs/readme/layers.svg" width="480" alt="From bottom to top: SQL Server source, Bronze raw copy with 17 tables, Silver cleaned with 13 tables, Gold ready for questions with 13 tables, Power BI report with 5 pages.">

This is the Medallion pattern: each layer is built only from the one below it.

| Layer | Built by | What it holds |
|---|---|---|
| Bronze | Python | 17 raw tables with load details, plus audit, checkpoint and rejected-row records |
| Silver | dbt | 13 clean tables, and a 90-day history of changed Bronze rows |
| Gold | dbt | 7 dimensions, 4 facts, `customer_rfm` (segments) and `customer_cohort` (retention) |

**Safe by design:**

- New data is loaded into staging and swapped in only when it is valid. By default one rejected row stops that table's load.
- Gold is built in a spare schema (`gold_a` or `gold_b`). The report's views switch to it in one transaction, only after every test passes. One previous version is kept.
- Only one run can write at a time, and every run leaves an audit record. Records older than 90 days are cleaned up.

All tables, guards and services are described in the [pipeline reference](docs/guide/pipeline.md).

## What happens every day

<img src="docs/readme/daily-run.svg" width="480" alt="At 09:00 Airflow starts. Bronze copies 17 tables, Silver cleans and tests, Gold is built beside the live version. If all tests pass the new Gold goes live. If not, the old Gold stays, the failed layer is retried after 20 minutes, and a second failure sends an email.">

Each layer is its own Airflow task, so a failure repeats only that layer. After Gold, two independent checks (`validate_silver`, `validate_sales_kpis`) run in parallel. The computer and Docker must be on at 09:00 (Asia/Ho_Chi_Minh).

New to these tools? Read [dbt and Airflow, a guide for learners](docs/guide/dbt-and-airflow.md), which explains both with this project as the example.

## How the project grew

<img src="docs/readme/timeline.svg" width="480" alt="2026. 30 Aug project start. 2 Sep first sales report. 8 Sep safe loading. 21 Dec dbt builds Silver and Gold. 22 Dec Airflow, customer segments, stock and production. 23 Dec category, channel, purchasing, retention, and a full run from 578 to 241 seconds. 24 Dec data catalogue.">

All dates are in 2026. Run times were measured on the same PC on 2026-12-23.

## Quick start (Windows)

You need Python 3.11, Docker Desktop, ODBC Driver 17 for SQL Server, and a SQL Server that already has the `AdventureWorks2012` database. This repository does not install SQL Server.

```powershell
# 1. Settings: set SQL_SERVER_HOST and your own POSTGRES_PASSWORD in .env
Copy-Item .env.example .env

# 2. Python environment
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

# 3. dbt, in its own environment (the pipeline looks for .venv-dbt)
py -3.11 -m venv .venv-dbt
.\.venv-dbt\Scripts\python.exe -m pip install -r requirements-dbt.txt

# 4. Warehouse, then one full run
docker compose up -d postgres
python main.py
```

Never commit `.env`. To schedule the daily run, set up the email alert, run one layer alone or recover a failed run, see [setup and operations](docs/guide/operations.md).

## Tests

```powershell
python -m pytest -m "not integration" -q   # no database needed
```

| Checked by | Tests | Result |
|---|---|---|
| pytest, offline | 190 | Passed in CI, 2026-12-25 |
| pytest with PostgreSQL | 51 | Passed in CI, 2026-12-25 |
| dbt, inside every run | 96 data tests, 1 unit test | A failure stops the run before Gold goes live |
| pytest for the Airflow DAG | 9 | Run in the Airflow container, skipped in CI |

How to run each group: [testing](docs/guide/operations.md#testing).

## Find your way around

| Folder | Holds |
|---|---|
| `src/` | The Python pipeline: `app/` runs it, `features/` loads each business area, `shared/` has the common services |
| `dbt/` | Silver and Gold models, row history and tests |
| `airflow/` | The daily DAG and its Docker image |
| `scripts/` | Setup, profiling and validation scripts |
| `tests/` | 44 test files |
| `Dashboard/` | The Power BI report |
| `docs/` | Guides, architecture page, feature documents |

| Read this | To learn |
|---|---|
| [Pipeline reference](docs/guide/pipeline.md) | Every layer, table and guard, and the full folder tree |
| [Setup and operations](docs/guide/operations.md) | Configure, run, schedule, alert, test, recover |
| [dbt and Airflow guide](docs/guide/dbt-and-airflow.md) | What the two tools do, for learners |
| [Feature documents](docs/features/README.md) | How features are specified, tested and released |

> **Updating this page:** the counts and the five pictures in `docs/readme/` are written by hand. Change them, and `docs/architecture/index.html`, when a table, model, report page or DAG task is added.
