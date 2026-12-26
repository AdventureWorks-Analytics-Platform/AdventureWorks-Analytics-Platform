"""Run the real App (Bronze -> Silver -> Gold) on its own temporary database.

Only SQL Server is replaced: SalesExtractor yields generated rows.
"""

from datetime import datetime, timedelta
from pathlib import Path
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
from src.shared.ingestion.postgres_ingestion_schema import ensure_ingestion_schema
from src.shared.ingestion.postgres_run_cleanup import PostgresRunCleanup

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
    "Store": [{"BusinessEntityID": 900 + i, "Name": f"Store {i}"} for i in range(1, 7)],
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
    "Vendor": [
        {
            "BusinessEntityID": i,
            "AccountNumber": f"V{i}",
            "Name": f"Vendor {i}",
            "CreditRating": 1,
            "PreferredVendorStatus": True,
            "ActiveFlag": i == 1,
        }
        for i in (1, 2)
    ],
    # Ordered before the first sale and due after the last one: dim_date must reach both.
    "PurchaseOrderHeader": [
        {
            "PurchaseOrderID": i,
            "VendorID": i,
            "Status": status,
            "OrderDate": ordered,
            "ShipDate": ordered + timedelta(days=9),
            "SubTotal": Decimal(subtotal),
            "TaxAmt": Decimal("1.6000"),
            "Freight": Decimal("0.5000"),
            "TotalDue": Decimal(subtotal) + Decimal("2.1000"),
        }
        for i, status, ordered, subtotal in (
            (1, 4, datetime(2011, 4, 16), "50.0000"),
            (2, 3, datetime(2012, 3, 1), "10.0000"),
        )
    ],
    "PurchaseOrderDetail": [
        {
            "PurchaseOrderID": order,
            "PurchaseOrderDetailID": i,
            "DueDate": due,
            "OrderQty": quantity,
            "ProductID": 1,
            "UnitPrice": Decimal("5.0000"),
            "LineTotal": Decimal(5 * quantity).quantize(Decimal("0.0001")),
            "ReceivedQty": Decimal(f"{quantity}.00"),
            "RejectedQty": Decimal(f"{rejected}.00"),
            "StockedQty": Decimal(f"{quantity - rejected}.00"),
        }
        for i, order, due, quantity, rejected in (
            (1, 1, datetime(2011, 4, 30), 4, 0),
            (2, 1, datetime(2011, 4, 30), 6, 1),
            (3, 2, datetime(2012, 3, 15), 2, 2),
        )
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
        "purchase_order_detail": (3, 0),
        "purchase_order_header": (2, 0),
        "sales_order_detail": (8, 0),
        "sales_order_header": (8, 0),
        "sales_person": (1, 0),
        "sales_territory": (1, 0),
        "scrap_reason": (1, 0),
        "store": (6, 0),
        "vendor": (2, 0),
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
def test_dbt_store_customers_show_a_name_of_their_own(settings, monkeypatch):
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)
    # Customer 9 is a second account of store 901; customer 5 has no store row.
    more = [
        {
            **ROWS["Customer"][0],
            "CustomerID": i,
            "StoreID": s,
            "AccountNumber": f"AW{i}",
        }
        for i, s in ((9, 901), (10, 907), (11, 902))
    ]
    monkeypatch.setitem(ROWS, "Customer", [*ROWS["Customer"], *more])
    stores = {
        901: " Alpha Bikes ",
        902: "Twin Shop",
        903: "twin shop ",
        904: "   ",
        906: "Solo",
        907: None,
    }
    monkeypatch.setitem(
        ROWS,
        "Store",
        [{"BusinessEntityID": i, "Name": name} for i, name in stores.items()],
    )
    expected = [
        (1, "Alpha Bikes", "STORE"),
        (2, "Twin Shop (AW2)", "STORE"),
        (3, "twin shop (AW3)", "STORE"),
        (4, "AW4", "ACCOUNT"),
        (5, "AW5", "ACCOUNT"),
        (6, "Solo", "STORE"),
        (7, "F7 L7", "PERSON"),
        (8, "F8 L8", "PERSON"),
        (9, "Alpha Bikes", "STORE"),
        (10, "AW10", "ACCOUNT"),
        (11, "Twin Shop (AW11)", "STORE"),
    ]

    def names(pg, table):
        return pg.fetch_results(
            "SELECT customer_id, customer_name, customer_name_source "
            f"FROM {table} ORDER BY 1"
        )

    run = _run(settings)
    assert run["status"] == "SUCCESS", run
    with PostgreSQLConnector(settings=settings) as pg:
        assert names(pg, "silver.customer_clean") == expected
        assert names(pg, "gold.dim_customer") == expected
        # The rule never makes such a pair, so the dbt test is shown one here.
        pg.execute_query(
            "UPDATE silver.customer_clean SET customer_name = 'ALPHA BIKES' "
            "WHERE customer_id = 6"
        )
        # An older name of a store must not count as shared.
        pg.execute_query(
            "INSERT INTO bronze.store SELECT * FROM bronze.store "
            'WHERE "BusinessEntityID" = 906;'
            "UPDATE bronze.store SET \"Name\" = 'Alpha Bikes', "
            "_load_date = '2000-01-01' WHERE ctid = (SELECT max(ctid) FROM bronze.store)"
        )
    failed = _dbt(settings, "test", "--select", "store_names_are_unique")
    assert failed.returncode == 1 and "store_names_are_unique" in failed.stdout

    built = _dbt(settings, "build", "--selector", "silver")
    assert built.returncode == 0, built.stdout
    assert "PASS store_names_are_unique" in built.stdout
    with PostgreSQLConnector(settings=settings) as pg:
        assert names(pg, "silver.customer_clean") == expected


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
        assert pg.fetch_results(
            "SELECT vendor_name, order_status, sum(line_total), "
            "sum(rejected_qty) / sum(received_qty) FROM gold.fact_purchasing "
            "JOIN gold.dim_vendor USING (vendor_id) GROUP BY 1, 2 ORDER BY 1"
        ) == [
            ("Vendor 1", "Complete", Decimal("50.0000"), Decimal("0.1")),
            ("Vendor 2", "Rejected", Decimal("10.0000"), Decimal("1")),
        ]
        assert pg.fetch_results(
            "SELECT min(date_id), max(date_id), count(*) FROM gold.dim_date"
        ) == [(20110416, 20120315, 335)]
        segments = pg.fetch_results(
            "SELECT count(*), sum(monetary) FROM gold.customer_rfm"
        )
        assert segments == [(4, Decimal("160.0000"))]
        # Customers 5 and 6 are stores; everyone orders twice in January.
        assert pg.fetch_results(
            "SELECT customer_type, months_since_first, cohort_size, "
            "active_customers, revenue FROM gold.customer_cohort ORDER BY 1, 2"
        ) == [
            ("INDIVIDUAL", 0, 2, 2, Decimal("80.0000")),
            ("STORE", 0, 2, 2, Decimal("80.0000")),
        ]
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


AUDIT_KEYS = {
    "bronze.ingestion_checkpoint": "batch_id",
    "bronze.ingestion_batch_registry": "batch_id",
    "bronze.rejected_records": "load_id",
    "bronze.batch_load_audit": "batch_id",
    "bronze.table_load_audit": "load_id",
    "bronze.pipeline_run_audit": "run_id",
    "bronze.dbt_candidate_validation": "invocation_id",
    "bronze.pipeline_snapshot_target": "snapshot_id",
    "bronze.pipeline_snapshot_manifest": "snapshot_id",
    "gold.gold_publication_audit": "source_snapshot_id",
}


def _audit_rows(settings):
    with PostgreSQLConnector(settings=settings) as pg:
        return {
            table: {row[0] for row in pg.fetch_results(f"SELECT {key} FROM {table}")}
            for table, key in AUDIT_KEYS.items()
        }


def _add_run(pg, name, days, version=None, ready=True):
    """Store one complete run, named the same in every table."""
    status = "BRONZE_READY" if ready else "FAILED"
    at = f"now() - interval '{days} days'"
    pg.execute_query(
        f"""
        INSERT INTO bronze.pipeline_run_audit
            (run_id, pipeline_name, mode, status, started_at, finished_at)
        VALUES ('{name}', 'bronze', 'full', 'SUCCESS', {at}, {at});
        INSERT INTO bronze.pipeline_snapshot_manifest
            (snapshot_id, pipeline_run_id, mode, status, started_at, finished_at)
        VALUES ('{name}', '{name}', 'full', '{status}', {at}, {at});
        INSERT INTO bronze.pipeline_snapshot_target
            (snapshot_id, target_name, status, run_id, load_id)
        VALUES ('{name}', 'bronze.customer', 'SUCCESS', '{name}', '{name}');
        INSERT INTO bronze.table_load_audit
            (load_id, run_id, stage, source_table, target_table, status,
             started_at, finished_at)
        VALUES ('{name}', '{name}', 'bronze', 's', 't', 'SUCCESS', {at}, {at});
        INSERT INTO bronze.batch_load_audit
            (batch_id, load_id, batch_number, status, committed_at)
        VALUES ('{name}', '{name}', 1, 'SUCCESS', {at});
        INSERT INTO bronze.ingestion_checkpoint VALUES ('{name}', '1', {at});
        INSERT INTO bronze.ingestion_batch_registry
        VALUES ('{name}', 'hash', '1', {at});
        INSERT INTO bronze.rejected_records
            (run_id, load_id, batch_id, source_table, reason, rejected_at)
        VALUES ('{name}', '{name}', '{name}', 's', 'bad', {at});
        INSERT INTO bronze.dbt_candidate_validation
        VALUES ('{name}', 'silver', '{name}', 'silver', 'PASSED', 1, 1, 1, 1, 0,
                NULL, 'sha', {at});
        """
    )
    if version:
        pg.execute_query(
            "INSERT INTO gold.gold_publication_audit (gold_run_id, gold_version, "
            "candidate_schema, source_snapshot_id, status, published, "
            "validation_passed, constraints_verified, kpi_passed, published_at) "
            "VALUES (%s, %s, 'gold_a', %s, 'PUBLISHED', true, true, true, true, "
            "now() - %s * interval '1 day')",
            (name, version, name, days),
        )


@pytest.fixture
def aged_audit(settings):
    """Run history of every kind, in a database with init-db.sql's foreign keys."""
    init = Path(__file__).parents[1] / "scripts/warehouse/postgres/init/init-db.sql"
    with PostgreSQLConnector(settings=settings) as pg:
        pg.execute_query(init.read_text("utf-8"))
    ensure_ingestion_schema(settings)
    next_gold_build(settings)  # creates the Gold pointer and audit tables
    with PostgreSQLConnector(settings=settings) as pg:
        _add_run(pg, "expired", 200, "v001")
        _add_run(pg, "highest_version", 190, "v009")
        _add_run(pg, "previous_gold", 180, "v002")
        _add_run(pg, "current_gold", 170, "v003")
        _add_run(pg, "newest_gold", 160, "v004")
        _add_run(pg, "silver", 150)
        _add_run(pg, "newest_ready", 140)
        _add_run(pg, "resumed", 130, ready=False)
        _add_run(pg, "crashed", 120, ready=False)
        _add_run(pg, "recent", 80, ready=False)
        pg.execute_query(
            "INSERT INTO gold.gold_current_pointer VALUES (1, 'v003', 'gold_a', "
            "'current_gold', 'run', 'v002', now() - interval '170 days');"
            "CREATE TABLE silver.silver_current_pointer (pointer_id smallint, "
            "candidate_schema text, source_snapshot_id text, published_at timestamptz);"
            "INSERT INTO silver.silver_current_pointer VALUES "
            "(1, 'silver', 'silver', now() - interval '150 days');"
            # The resumed load committed a batch recently.
            "UPDATE bronze.batch_load_audit SET committed_at = now() "
            "WHERE batch_id = 'resumed';"
            # Crashed between the data commit and its batch audit.
            "INSERT INTO bronze.ingestion_checkpoint VALUES "
            "('old_orphan', '1', now() - interval '100 days'), "
            "('new_orphan', '1', now())"
        )
    return settings


def test_cleanup_deletes_only_unneeded_old_audit_rows(aged_audit):
    report = PostgresRunCleanup(aged_audit).run()

    kept_gold = {"highest_version", "previous_gold", "current_gold", "newest_gold"}
    kept = {*kept_gold, "silver", "newest_ready", "recent"}
    assert _audit_rows(aged_audit) == {
        "bronze.ingestion_checkpoint": {*kept, "resumed", "new_orphan"},
        "bronze.ingestion_batch_registry": {*kept, "resumed"},
        "bronze.rejected_records": {*kept, "resumed"},
        "bronze.batch_load_audit": {*kept, "resumed"},
        "bronze.table_load_audit": {*kept, "resumed"},
        "bronze.pipeline_run_audit": {*kept, "resumed"},
        "bronze.dbt_candidate_validation": kept,
        "bronze.pipeline_snapshot_target": kept,
        "bronze.pipeline_snapshot_manifest": kept,
        "gold.gold_publication_audit": kept_gold,
    }
    assert report["audit_rows_deleted"] == {
        "bronze.ingestion_checkpoint": 3,  # expired, crashed, old_orphan
        "bronze.ingestion_batch_registry": 2,
        "bronze.rejected_records": 2,
        "bronze.batch_load_audit": 2,
        "bronze.table_load_audit": 2,
        "bronze.pipeline_run_audit": 2,
        "bronze.dbt_candidate_validation": 3,  # and resumed
        "bronze.pipeline_snapshot_target": 3,
        "bronze.pipeline_snapshot_manifest": 3,
        "gold.gold_publication_audit": 1,
    }
    # v009 is neither the newest row nor in use, but it sets the next number.
    assert next_gold_build(aged_audit)["gold_version"] == "v010"

    after = _audit_rows(aged_audit)
    assert PostgresRunCleanup(aged_audit).run()["audit_rows_deleted"] == {}
    assert _audit_rows(aged_audit) == after


def test_cleanup_ages_batches_that_have_no_load(settings):
    ensure_ingestion_schema(settings)  # without init-db.sql: no foreign keys
    next_gold_build(settings)
    with PostgreSQLConnector(settings=settings) as pg:
        pg.execute_query(
            "CREATE TABLE silver.silver_current_pointer (source_snapshot_id text)"
        )
        for name, days in (("old", 100), ("new", 80)):
            _add_run(pg, name, days)
        pg.execute_query("DELETE FROM bronze.table_load_audit")

    PostgresRunCleanup(settings).run()

    rows = _audit_rows(settings)
    for table in ("batch_load_audit", "ingestion_checkpoint", "rejected_records"):
        assert rows[f"bronze.{table}"] == {"new"}


def test_failed_cleanup_deletes_nothing(aged_audit):
    with PostgreSQLConnector(settings=aged_audit) as pg:
        pg.execute_query(
            "CREATE TABLE bronze_staging.leftover (id int);"
            "CREATE TABLE blocker (id bigint REFERENCES gold.gold_publication_audit);"
            "INSERT INTO blocker SELECT audit_id FROM gold.gold_publication_audit "
            "WHERE gold_version = 'v001'"
        )
    before = _audit_rows(aged_audit)

    # Gold's audit is the last table deleted, after all the others.
    with pytest.raises(psycopg2.errors.ForeignKeyViolation):
        PostgresRunCleanup(aged_audit).run()

    assert _audit_rows(aged_audit) == before
    with PostgreSQLConnector(settings=aged_audit) as pg:
        assert _tables(pg, "bronze_staging") == ["leftover"]


def _age_everything(settings):
    with PostgreSQLConnector(settings=settings) as pg:
        for schema, table, column in pg.fetch_results(
            "SELECT table_schema, table_name, column_name "
            "FROM information_schema.columns WHERE data_type LIKE 'timestamp%%' "
            "AND (table_schema || '.' || table_name = ANY(%s) "
            "OR table_name LIKE '%%_current_pointer')",
            (list(AUDIT_KEYS),),
        ):
            pg.execute_query(
                f"UPDATE {schema}.{table} "
                f"SET {column} = {column} - interval '100 days'"
            )


@needs_dbt
def test_pipeline_deletes_old_audit_rows_and_continues(settings, monkeypatch):
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)
    first, second = _run(settings), _run(settings)
    _age_everything(settings)

    third = _run(settings)
    assert (third["status"], third["gold"]["gold_version"]) == ("SUCCESS", "v003")
    assert third["cleanup"]["status"] == "SUCCESS", third["cleanup"]
    # The second run is the previous Gold, so only the first one goes.
    assert third["cleanup"]["audit_rows_deleted"]["gold.gold_publication_audit"] == 1
    snapshots = _audit_rows(settings)["bronze.pipeline_snapshot_manifest"]
    assert first["snapshot_id"] not in snapshots
    assert snapshots == {second["snapshot_id"], third["snapshot_id"]}


@needs_dbt
def test_old_ready_snapshot_can_still_be_resumed_after_cleanup(settings, monkeypatch):
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)
    run = _run(settings)
    _age_everything(settings)
    PostgresRunCleanup(settings).run()

    options = {
        "recovery_snapshot_id": run["snapshot_id"],
        "lease_owner_id": run["lease_owner_id"],
    }
    resumed = _run(settings, "silver", **options)
    assert resumed["status"] == "SUCCESS", resumed
    gold = _run(settings, "gold", source_snapshot_id=run["snapshot_id"])
    assert (gold["status"], gold["gold"]["gold_version"]) == ("SUCCESS", "v002")


def _lease_rows(settings):
    with PostgreSQLConnector(settings=settings) as pg:
        return pg.fetch_results("SELECT owner_id FROM bronze.pipeline_writer_lease")


@needs_dbt
def test_layers_run_one_by_one_and_a_failed_gold_is_retried_alone(
    settings, monkeypatch
):
    """The way the Airflow DAG runs them: one process and one lease per layer."""
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)

    bronze = _run(settings, "bronze")
    assert bronze["status"] == "SUCCESS", bronze
    assert _lease_rows(settings) == []  # free while the next task waits
    snapshot = bronze["snapshot_id"]
    silver_options = {
        "recovery_snapshot_id": snapshot,
        "lease_owner_id": bronze["lease_owner_id"],
    }

    # From here on, reading SQL Server is an error.
    monkeypatch.setattr(
        SalesExtractor, "iter_table_batches", lambda *a, **k: pytest.fail("read source")
    )
    silver = _run(settings, "silver", **silver_options)
    assert silver["status"] == "SUCCESS", silver
    assert _lease_rows(settings) == []

    with PostgreSQLConnector(settings=settings) as pg:
        pg.execute_query(
            "ALTER TABLE silver.sales_order_detail_clean RENAME TO hidden_by_test"
        )
    failed = _run(settings, "gold", source_snapshot_id=snapshot)
    assert (failed["status"], failed["failed_stage"]) == ("FAILED", "gold")
    assert _lease_rows(settings) == []
    with PostgreSQLConnector(settings=settings) as pg:
        pg.execute_query(
            "ALTER TABLE silver.hidden_by_test RENAME TO sales_order_detail_clean"
        )

    gold = _run(settings, "gold", source_snapshot_id=snapshot)
    assert (gold["status"], gold["gold"]["gold_version"]) == ("SUCCESS", "v001"), gold
    assert gold["cleanup"]["status"] == "SUCCESS"
    assert bronze["cleanup"] is None and silver["cleanup"] is None
    with PostgreSQLConnector(settings=settings) as pg:
        assert pg.fetch_results(
            "SELECT sum(net_sales), min(source_snapshot_id) FROM gold.fact_sales"
        ) == [(Decimal("160.0000"), snapshot)]
        assert validate_silver.validate(pg)["passed"] is True
        assert validate_sales_kpis.validate(pg)["passed"] is True
        assert pg.fetch_results(
            "SELECT pipeline_name, status FROM bronze.pipeline_run_audit "
            "WHERE pipeline_name LIKE 'adventureworks%%' ORDER BY started_at"
        ) == [
            ("adventureworks.bronze", "SUCCESS"),
            ("adventureworks.silver", "SUCCESS"),
            ("adventureworks.gold", "FAILED"),
            ("adventureworks.gold", "SUCCESS"),
        ]


def test_silver_refuses_a_snapshot_when_a_newer_bronze_load_has_started(
    settings, monkeypatch
):
    monkeypatch.setattr(SalesExtractor, "iter_table_batches", _fake_batches)
    older, newer = _run(settings, "bronze"), _run(settings, "bronze")
    assert older["status"] == newer["status"] == "SUCCESS"

    refused = _run(
        settings,
        "silver",
        recovery_snapshot_id=older["snapshot_id"],
        lease_owner_id=older["lease_owner_id"],
    )
    assert refused["status"] == "FAILED"
    assert "is not the newest" in str(refused["bronze_gate"]["failures"])
    assert _lease_rows(settings) == []
