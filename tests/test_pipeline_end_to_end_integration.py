"""Run the real App (Bronze -> Silver -> Gold) on its own temporary database.

Only SQL Server is replaced: SalesExtractor yields generated rows.
"""

from datetime import datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pandas as pd
import psycopg2
import pytest

from scripts.transformation.silver import validate_silver
from scripts.warehouse.postgres.gold import validate_sales_kpis
from scripts.warehouse.postgres.gold.sales_gold_load import _build_default_gold_job
from src.app.app import App
from src.app.bronze_to_silver_pipeline import BronzeToSilverPipeline
from src.core.settings import get_settings
from src.features.Sales_Performance.domain.bronze.sales_extractor import SalesExtractor
from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.dbt_jobs import dbt_executable, run_dbt
from src.shared.ingestion.ingestion_models import ExtractionBatch
from src.shared.ingestion.postgres_dbt_gold import next_gold_build, publish_gold_build
from src.shared.ingestion.postgres_gold_publish_service import (
    PostgresGoldPublicationError,
    PostgresGoldPublishService,
)
from src.shared.ingestion.postgres_publish_service import PostgresSilverPublishService

pytestmark = [pytest.mark.integration, pytest.mark.postgres_integration]

ORDERS = range(1, 9)
# With batch_size=4, the first customer batch has no PersonID and the first
# order batch no SalesPersonID.
ROWS = {
    "Person": [
        {"BusinessEntityID": i, "FirstName": f"F{i}", "LastName": f"L{i}"}
        for i in (5, 6, 7, 8, 275)
    ],
    "Customer": [
        {
            "CustomerID": i,
            "PersonID": i if i > 4 else None,
            "StoreID": 900 + i if i <= 6 else None,
            "TerritoryID": 1,
            "AccountNumber": f"AW{i}",
        }
        for i in range(1, 9)
    ],
    "SalesTerritory": [
        {"TerritoryID": 1, "Name": "West", "CountryRegionCode": "US", "Group": "NA"}
    ],
    "SalesPerson": [
        {
            "BusinessEntityID": 275,
            "TerritoryID": 1,
            "SalesQuota": 100,
            "Bonus": 1,
            "CommissionPct": 0.1,
        }
    ],
    "Product": [
        {
            "ProductID": 1,
            "Name": "Bike",
            "ProductNumber": "B1",
            "ProductLine": "R ",
            "Class": None,
            "Style": "U ",
            "ListPrice": 10.0,
            "StandardCost": 5.0,
            "DiscontinuedDate": None,
        }
    ],
    "SalesOrderHeader": [
        {
            "SalesOrderID": i,
            "OrderDate": datetime(2012, 1, 1) + timedelta(days=i),
            "DueDate": datetime(2012, 2, 1),
            "ShipDate": datetime(2012, 2, 1),
            "CustomerID": 5 + i % 4,
            "SalesPersonID": 275 if i > 4 else None,
            "TerritoryID": 1,
            "SubTotal": 20.0,
            "TaxAmt": 1.0,
            "Freight": 1.0,
            "TotalDue": 22.0,
            "OnlineOrderFlag": i <= 4,
            "Status": 5,
        }
        for i in ORDERS
    ],
    "SalesOrderDetail": [
        {
            "SalesOrderID": i,
            "SalesOrderDetailID": i,
            "ProductID": 1,
            "OrderQty": 2,
            "UnitPrice": 10.0,
            "UnitPriceDiscount": 0.0,
            "LineTotal": 20.0,
        }
        for i in ORDERS
    ],
}


def _fake_batches(self, spec, load_date=None, start_after=None, **_):
    rows, size = ROWS[spec.source_table], self.settings.batch_size
    for number, start in enumerate(range(0, len(rows), size), 1):
        frame = pd.DataFrame(rows[start:][:size])
        self._add_lineage(frame, spec.source_name, load_date or datetime.now())
        bounds = self._batch_bounds(frame, spec.ordering_key)
        yield ExtractionBatch(frame, number, *bounds)


@pytest.fixture
def settings():
    base = get_settings()
    name = f"aw_e2e_{uuid4().hex}"
    admin = psycopg2.connect(
        host=base.postgres_host,
        port=base.postgres_port,
        dbname=base.postgres_database,
        user=base.postgres_username,
        password=base.postgres_password.get_secret_value(),
    )
    admin.autocommit = True
    admin.cursor().execute(f'CREATE DATABASE "{name}"')
    try:
        yield base.model_copy(update={"postgres_database": name, "batch_size": 4})
    finally:
        admin.cursor().execute(f'DROP DATABASE "{name}" WITH (FORCE)')
        admin.close()


def _app(settings):
    health = SimpleNamespace(check_all=lambda: {"status": "ok"})
    return App(health_service=health, settings=settings)


def _run(settings, stage="full", **options):
    return _app(settings).pipeline_runner.run(stage=stage, **options)


def _run_python(settings):
    """Run the Silver and Gold that dbt replaces."""
    runner = _app(settings).pipeline_runner
    runner.bronze_to_silver_pipeline = BronzeToSilverPipeline(settings=settings)
    runner.gold_pipeline = _build_default_gold_job(settings)
    return runner.run()


def _tables(pg, schema):
    rows = pg.fetch_results(
        "SELECT tablename FROM pg_tables WHERE schemaname = %s ORDER BY 1", (schema,)
    )
    return [row[0] for row in rows]


def _schemas(pg, prefix):
    rows = pg.fetch_results(
        "SELECT nspname FROM pg_namespace WHERE nspname LIKE %s ORDER BY oid",
        (prefix + "%",),
    )
    return [row[0] for row in rows]


def test_pipeline_publishes_validates_and_cleans_old_versions(settings, monkeypatch):
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)

    first = _run_python(settings)
    assert first["status"] == "SUCCESS", first
    assert first["counts"]["bronze"]["rows_read"] == sum(map(len, ROWS.values()))
    assert first["counts"]["gold"]["rows_rejected"] == 0

    with PostgreSQLConnector(settings=settings) as pg:
        bronze_tables = _tables(pg, "bronze")
        kinds = pg.fetch_results(
            "SELECT customer_type, sum(net_sales) FROM gold.fact_sales "
            "JOIN gold.dim_customer USING (customer_id) GROUP BY 1 ORDER BY 1"
        )
        assert kinds == [("INDIVIDUAL", 80), ("STORE", 80)]
        assert validate_silver.validate(pg)["passed"] is True
        assert validate_sales_kpis.validate(pg)["passed"] is True
        # A user's own view on the first version must protect it from cleanup.
        pg.execute_query("CREATE SCHEMA mine")
        pg.execute_query("CREATE VIEW mine.v AS SELECT * FROM gold_v001.dim_date")
        # A copy left by a release that still renamed the old Bronze table.
        old_copy = f"bronze.customer__previous__{'0' * 32}"
        pg.execute_query(f"CREATE TABLE {old_copy} AS SELECT 1 AS id")
        # A failed candidate from long ago, and one from just now.
        for name, age in (("gold_v002", "2 days"), ("gold_v003", "1 minute")):
            pg.execute_query(f"CREATE SCHEMA {name}")
            pg.execute_query(
                f"CREATE TABLE {name}.dim_date AS "
                f"SELECT now() - interval '{age}' AS created_at"
            )

    runs = [_run_python(settings) for _ in range(4)]
    assert [run["status"] for run in runs] == ["SUCCESS"] * 4, runs[-1]
    assert [run["cleanup"]["status"] for run in runs] == ["SUCCESS"] * 4

    with PostgreSQLConnector(settings=settings) as pg:
        # v001 has a user view, v003 failed recently, v007 is current.
        assert _schemas(pg, "gold_v") == [
            "gold_v001",
            "gold_v003",
            "gold_v005",
            "gold_v006",
            "gold_v007",
        ]
        assert len(_schemas(pg, "silver_v")) == 3
        # Five runs later there are still only the 7 tables and no copies.
        assert _tables(pg, "bronze") == bronze_tables
        assert not [name for name in bronze_tables if "__previous__" in name]
        assert pg.fetch_results("SELECT count(*) FROM gold.fact_sales") == [(8,)]
        assert validate_silver.validate(pg)["passed"] is True
    assert runs[-1]["cleanup"]["skipped"] == ["gold_v001"]


needs_dbt = pytest.mark.skipif(
    dbt_executable() is None, reason="dbt is not installed in .venv-dbt"
)


def _dbt(settings, *command, variables=None):
    return run_dbt(settings, *command, variables=variables)[0]


def _history(settings):
    """Return {table: (all versions, versions no longer valid)}."""
    with PostgreSQLConnector(settings=settings) as pg:
        return {
            table: pg.fetch_results(
                f"SELECT count(*), count(dbt_valid_to) FROM history.{table}"
            )[0]
            for table in _tables(pg, "history")
        }


@needs_dbt
def test_dbt_history_stores_only_real_changes(settings, monkeypatch):
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)

    for _ in range(2):  # the second load has a new _load_date and nothing else
        assert _run(settings, "bronze")["status"] == "SUCCESS"
        assert _dbt(settings, "snapshot").returncode == 0
    unchanged = _history(settings)
    assert unchanged == {
        "customer": (8, 0),
        "person": (5, 0),
        "product": (1, 0),
        "sales_order_detail": (8, 0),
        "sales_order_header": (8, 0),
        "sales_person": (1, 0),
        "sales_territory": (1, 0),
    }

    # Deleting customer 1 moves every other customer to another position in its
    # batch, which must not look like a change.
    monkeypatch.setitem(ROWS, "Customer", ROWS["Customer"][1:])
    orders = [*ROWS["SalesOrderHeader"][:-1], {**ROWS["SalesOrderHeader"][-1]}]
    orders[-1]["Status"] = 6
    monkeypatch.setitem(ROWS, "SalesOrderHeader", orders)
    assert _run(settings, "bronze")["status"] == "SUCCESS"
    assert _dbt(settings, "snapshot").returncode == 0

    assert _history(settings) == {
        **unchanged,
        "customer": (8, 1),
        "sales_order_header": (9, 1),
    }


SILVER = PostgresSilverPublishService.required_tables


def differing_rows(pg, table, left, right):
    """Count rows found in only one schema; money compares by value, not type."""
    columns = pg.fetch_results(
        "SELECT column_name, bool_or(data_type = 'double precision') "
        "FROM information_schema.columns WHERE table_name = %s "
        "AND table_schema IN (%s, %s) AND column_name <> ALL(%s) "
        "GROUP BY 1 ORDER BY 1",
        (table, left, right, ["source_snapshot_id", "gold_version", "created_at"]),
    )
    names = ", ".join(
        f"{name}::double precision AS {name}" if is_float else name
        for name, is_float in columns
    )
    a = f"SELECT {names} FROM {left}.{table}"
    b = f"SELECT {names} FROM {right}.{table}"
    return pg.fetch_results(
        f"SELECT count(*) FROM (({a} EXCEPT ALL {b}) UNION ALL "
        f"({b} EXCEPT ALL {a})) AS differences"
    )[0][0]


@needs_dbt
def test_dbt_silver_matches_python_silver(settings, monkeypatch):
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)
    assert _run_python(settings)["status"] == "SUCCESS"

    # An older duplicate in Bronze must lose against the row Python kept.
    with PostgreSQLConnector(settings=settings) as pg:
        pg.execute_query(
            "INSERT INTO bronze.product SELECT * FROM bronze.product;"
            "UPDATE bronze.product SET \"Name\" = 'Old', _load_date = '2000-01-01' "
            "WHERE ctid = (SELECT max(ctid) FROM bronze.product)"
        )
    built = _dbt(settings, "build", "--selector", "silver")
    assert built.returncode == 0, built.stdout
    with PostgreSQLConnector(settings=settings) as pg:
        python_silver = validate_silver.published_silver_schema(pg)
        for table in sorted(SILVER):
            assert differing_rows(pg, table, python_silver, "silver") == 0, table
        pg.execute_query('DELETE FROM bronze.person WHERE "BusinessEntityID" = 8')

    # Customer 8 is a person without a name now: the build must fail.
    failed = _dbt(settings, "build", "--selector", "silver")
    assert failed.returncode == 1
    assert "not_blank_customer_clean_customer_name" in failed.stdout


GOLD = PostgresGoldPublishService.required_tables


@needs_dbt
def test_dbt_gold_matches_python_gold_and_swaps_safely(settings, monkeypatch):
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)
    assert _run_python(settings)["status"] == "SUCCESS"  # publishes gold_v001

    def build(target, snapshot, *models):
        variables = {**target, "source_snapshot_id": snapshot}
        select = ["--select", *(models or ["tag:silver", "tag:gold"])]
        return _dbt(settings, "build", *select, variables=variables)

    def publish(target, snapshot, passed=True):
        return publish_gold_build(
            settings,
            target,
            gold_run_id=f"run-{snapshot}",
            source_snapshot_id=snapshot,
            validation_report={"validation_passed": passed},
        )

    def in_use():
        with PostgreSQLConnector(settings=settings) as pg:
            return pg.fetch_results(
                "SELECT DISTINCT gold_version, source_snapshot_id, count(*) OVER () "
                "FROM gold.fact_sales"
            )

    first = next_gold_build(settings)
    assert first == {"gold_schema": "gold_a", "gold_version": "v002"}
    built = build(first, "s1")
    assert built.returncode == 0, built.stdout
    with PostgreSQLConnector(settings=settings) as pg:
        for table in sorted(GOLD):
            assert differing_rows(pg, table, "gold_v001", "gold_a") == 0, table
    with pytest.raises(PostgresGoldPublicationError, match="not a tested"):
        publish(first, "s1", passed=False)
    assert in_use()[0][0] == "v001"
    publish(first, "s1")
    assert in_use() == [("v002", "s1", 8)]

    # The schema in use cannot be rebuilt, so its views cannot disappear.
    refused = build(first, "s1", "tag:gold")
    assert refused.returncode == 1 and "is the Gold in use" in refused.stdout
    assert in_use() == [("v002", "s1", 8)]

    # A failed build stays aside and cannot be published by mistake.
    second = next_gold_build(settings)
    assert second == {"gold_schema": "gold_b", "gold_version": "v003"}
    with PostgreSQLConnector(settings=settings) as pg:
        pg.execute_query("DELETE FROM silver.sales_order_header_clean")
        pg.execute_query("CREATE SCHEMA gold_b")
        for table in GOLD:
            pg.execute_query(f"CREATE TABLE gold_b.{table} AS TABLE gold_a.{table}")
    assert build(second, "s2", "tag:gold").returncode == 1
    with pytest.raises(PostgresGoldPublicationError, match="is not from build v003"):
        publish(second, "s2")
    assert in_use() == [("v002", "s1", 8)]

    built = build(second, "s2")
    assert built.returncode == 0, built.stdout
    publish(second, "s2")
    assert in_use() == [("v003", "s2", 8)]
    assert next_gold_build(settings)["gold_schema"] == "gold_a"
    with PostgreSQLConnector(settings=settings) as pg:
        assert _schemas(pg, "gold_") == ["gold_v001", "gold_a", "gold_b"]
        # The previous version is still there to go back to.
        assert pg.fetch_results(
            "SELECT DISTINCT gold_version FROM gold_a.fact_sales"
        ) == [("v002",)]


@needs_dbt
def test_dbt_pipeline_keeps_a_fixed_number_of_tables(settings, monkeypatch):
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)

    def tables(pg):
        return pg.fetch_results(
            "SELECT schemaname, tablename FROM pg_tables WHERE schemaname NOT IN "
            "('pg_catalog', 'information_schema') ORDER BY 1, 2"
        )

    def gold_in_use(pg):
        return pg.fetch_results("SELECT DISTINCT gold_version FROM gold.fact_sales")

    for _ in range(2):
        run = _run(settings)
        assert run["status"] == "SUCCESS", run
    assert run["counts"]["gold"]["rows_written"] > 0
    with PostgreSQLConnector(settings=settings) as pg:
        after_two_runs = tables(pg)
        assert gold_in_use(pg) == [("v002",)]
        assert validate_silver.validate(pg)["passed"] is True
        assert validate_sales_kpis.validate(pg)["passed"] is True
        for days in (100, 10):
            pg.execute_query(
                "INSERT INTO history.customer SELECT * FROM history.customer "
                "WHERE dbt_valid_to IS NULL LIMIT 1;"
                "UPDATE history.customer SET dbt_valid_to = now() - "
                f"interval '{days} days' "
                "WHERE ctid = (SELECT max(ctid) FROM history.customer)"
            )

    third = _run(settings)
    assert third["status"] == "SUCCESS", third
    assert third["cleanup"]["history_rows_deleted"] == 1
    assert _history(settings)["customer"] == (9, 1)

    # Customer 8 loses its name: Silver fails and Gold stays as it was.
    monkeypatch.setitem(
        ROWS, "Person", [row for row in ROWS["Person"] if row["BusinessEntityID"] != 8]
    )
    failed = _run(settings)
    assert (failed["status"], failed["failed_stage"]) == ("FAILED", "silver")
    assert "customer_name" in failed["silver"]["error_message"]
    snapshot = failed["snapshot_id"]
    gold = _run(settings, "gold", source_snapshot_id=snapshot)
    assert (gold["status"], gold["failed_stage"]) == ("FAILED", "gold")

    with PostgreSQLConnector(settings=settings) as pg:
        assert gold_in_use(pg) == [("v003",)]
        assert tables(pg) == after_two_runs
        assert pg.fetch_results(
            "SELECT layer, status, count(*) FROM bronze.dbt_candidate_validation "
            "GROUP BY 1, 2 ORDER BY 1, 2"
        ) == [("gold", "PASSED", 3), ("silver", "FAILED", 1), ("silver", "PASSED", 3)]
