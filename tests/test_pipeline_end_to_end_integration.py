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
from src.app.app import App
from src.core.settings import get_settings
from src.features.Sales_Performance.domain.bronze.sales_extractor import SalesExtractor
from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.ingestion_models import ExtractionBatch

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


def _run(settings):
    health = SimpleNamespace(check_all=lambda: {"status": "ok"})
    return App(health_service=health, settings=settings).pipeline_runner.run()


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

    first = _run(settings)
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

    runs = [_run(settings) for _ in range(4)]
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
