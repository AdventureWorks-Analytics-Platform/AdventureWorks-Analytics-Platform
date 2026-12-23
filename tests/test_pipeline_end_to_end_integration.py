"""Run the real App (Bronze -> Silver -> Gold) on its own temporary database.

Only SQL Server is replaced: SalesExtractor yields generated rows.
"""

from datetime import datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pandas as pd
import psycopg2
import pytest
from decimal import Decimal

from scripts.transformation.silver import validate_silver
from scripts.warehouse.postgres.gold import validate_sales_kpis
from src.app.app import App
from src.core.settings import get_settings
from src.features.Sales_Performance.domain.bronze.sales_extractor import SalesExtractor
from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.dbt_jobs import dbt_executable, run_dbt
from src.shared.ingestion.ingestion_models import ExtractionBatch
from src.shared.ingestion.postgres_dbt_gold import next_gold_build, publish_gold_build
from src.shared.ingestion.postgres_gold_publish_service import (
    PostgresGoldPublicationError,
)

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
            "ProductID": i,
            "Name": name,
            "ProductNumber": f"P{i}",
            "ProductLine": "R ",
            "Class": None,
            "Style": "U ",
            "ListPrice": 10.0,
            "StandardCost": 5.0,
            "SafetyStockLevel": 2,
            "ReorderPoint": 3,
            "DiscontinuedDate": None,
            "ProductSubcategoryID": subcategory,
        }
        for i, name, subcategory in ((1, "Bike", 1), (2, "Tube", None))
    ],
    "ProductCategory": [{"ProductCategoryID": 1, "Name": "Bikes"}],
    "ProductSubcategory": [
        {"ProductSubcategoryID": 1, "ProductCategoryID": 1, "Name": "Road Bikes"}
    ],
    "Location": [
        {"LocationID": i, "Name": f"Shelf {i}", "CostRate": 1.0, "Availability": 8.0}
        for i in (1, 2)
    ],
    # Bike: 4 + 3 = 7 units, above 3 x safety stock (6): overstock.
    "ProductInventory": [
        {
            "ProductID": 1,
            "LocationID": i,
            "Shelf": "A",
            "Bin": 1,
            "Quantity": 5 - i,
            "rowguid": f"00000000-0000-0000-0000-00000000000{i}",
        }
        for i in (1, 2)
    ],
    "ScrapReason": [{"ScrapReasonID": 1, "Name": "Paint"}],
    "WorkOrder": [
        {
            "WorkOrderID": i,
            "ProductID": 1,
            "OrderQty": 10,
            "StockedQty": 10 - i,
            "ScrappedQty": i,
            "StartDate": datetime(2012, 1, 1),
            "EndDate": datetime(2012, 1, 1) + timedelta(days=3 * i),
            "DueDate": datetime(2012, 1, 5),
            "ScrapReasonID": 1 if i else None,
        }
        for i in (0, 1, 2)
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
            "ProductID": 2 if i == 8 else 1,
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
        "location": (2, 0),
        "person": (5, 0),
        "product": (2, 0),
        "product_category": (1, 0),
        "product_inventory": (2, 0),
        "product_subcategory": (1, 0),
        "sales_order_detail": (8, 0),
        "sales_order_header": (8, 0),
        "sales_person": (1, 0),
        "sales_territory": (1, 0),
        "scrap_reason": (1, 0),
        "work_order": (3, 0),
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


@needs_dbt
def test_dbt_silver_keeps_the_latest_row_and_fails_on_bad_data(settings, monkeypatch):
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)
    assert _run(settings)["status"] == "SUCCESS"

    # An older duplicate in Bronze must lose against the latest row.
    with PostgreSQLConnector(settings=settings) as pg:
        pg.execute_query(
            "INSERT INTO bronze.product SELECT * FROM bronze.product;"
            "UPDATE bronze.product SET \"Name\" = 'Old', _load_date = '2000-01-01' "
            "WHERE ctid = (SELECT max(ctid) FROM bronze.product)"
        )
    built = _dbt(settings, "build", "--selector", "silver")
    assert built.returncode == 0, built.stdout
    with PostgreSQLConnector(settings=settings) as pg:
        assert pg.fetch_results(
            "SELECT product_name FROM silver.product_clean ORDER BY product_id"
        ) == [("Bike",), ("Tube",)]
        assert validate_silver.validate(pg)["passed"] is True
        pg.execute_query('DELETE FROM bronze.person WHERE "BusinessEntityID" = 8')
        pg.execute_query("DELETE FROM bronze.product_subcategory")

    # Customer 8 has no name and product 1 no known category: the build must fail.
    failed = _dbt(settings, "build", "--selector", "silver")
    assert failed.returncode == 1
    assert "not_blank_customer_clean_customer_name" in failed.stdout
    assert "not_blank_product_clean_product_category" in failed.stdout


@needs_dbt
def test_dbt_gold_swaps_safely(settings, monkeypatch):
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)
    assert _run(settings)["status"] == "SUCCESS"  # publishes v001 in gold_a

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
    assert first == {"gold_schema": "gold_b", "gold_version": "v002"}
    built = build(first, "s1")
    assert built.returncode == 0, built.stdout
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
    assert second == {"gold_schema": "gold_a", "gold_version": "v003"}
    with PostgreSQLConnector(settings=settings) as pg:  # gold_a still holds v001
        pg.execute_query("DELETE FROM silver.sales_order_header_clean")
    assert build(second, "s2", "tag:gold").returncode == 1
    with pytest.raises(PostgresGoldPublicationError, match="is not from build v003"):
        publish(second, "s2")
    assert in_use() == [("v002", "s1", 8)]

    built = build(second, "s2")
    assert built.returncode == 0, built.stdout
    publish(second, "s2")
    assert in_use() == [("v003", "s2", 8)]
    assert next_gold_build(settings)["gold_schema"] == "gold_b"
    with PostgreSQLConnector(settings=settings) as pg:
        assert _schemas(pg, "gold_") == ["gold_a", "gold_b"]
        # The previous version is still there to go back to.
        assert pg.fetch_results(
            "SELECT DISTINCT gold_version FROM gold_b.fact_sales"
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
        assert pg.fetch_results(
            "SELECT DISTINCT product_quantity, is_stockout, is_below_reorder, "
            "is_overstock, sum(inventory_value) OVER () FROM gold.fact_inventory"
        ) == [(7, False, False, True, Decimal("35.0000"))]
        assert pg.fetch_results(
            "SELECT work_order_id, scrap_rate, scrap_reason, production_days, is_late "
            "FROM gold.fact_production ORDER BY 1"
        ) == [
            (0, Decimal("0.0000"), None, 0, False),
            (1, Decimal("0.1000"), "Paint", 3, False),
            (2, Decimal("0.2000"), "Paint", 6, True),
        ]
        assert pg.fetch_results(
            "SELECT product_category, product_subcategory, is_online_order, "
            "sum(net_sales) FROM gold.fact_sales JOIN gold.dim_product "
            "USING (product_id) GROUP BY 1, 2, 3 ORDER BY 1, 3"
        ) == [
            ("Bikes", "Road Bikes", False, Decimal("60.0000")),
            ("Bikes", "Road Bikes", True, Decimal("80.0000")),
            ("Uncategorized", "Uncategorized", False, Decimal("20.0000")),
        ]
        segments = pg.fetch_results(
            "SELECT count(*), sum(monetary) FROM gold.customer_rfm"
        )
        assert segments == [(4, Decimal("160.0000"))]
        for days in (100, 10):
            pg.execute_query(
                "INSERT INTO history.customer SELECT * FROM history.customer "
                "WHERE dbt_valid_to IS NULL LIMIT 1;"
                "UPDATE history.customer SET dbt_valid_to = now() - "
                f"interval '{days} days' "
                "WHERE ctid = (SELECT max(ctid) FROM history.customer)"
            )
        # A failed run left its staging table behind.
        pg.execute_query("CREATE TABLE bronze_staging.left_by_failed_run (id int)")

    third = _run(settings)
    assert third["status"] == "SUCCESS", third
    assert third["cleanup"]["history_rows_deleted"] == 1
    assert third["cleanup"]["staging_tables_dropped"] == ["left_by_failed_run"]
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
