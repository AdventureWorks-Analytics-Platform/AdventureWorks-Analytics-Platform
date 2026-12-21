"""Regression tests for connection, resume and customer-cleaning fixes."""

import pandas as pd
import psycopg2
import pytest

from scripts.transformation.silver.sales_silver_clean import clean_customer
from src.core.settings import Settings
from src.features.Sales_Performance.domain.bronze.bronze_validator import (
    BronzeValidator,
)
from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.connectors.sql_server_connector import SQLServerConnector
from src.shared.ingestion.audit_service import AuditService
from src.shared.ingestion.domain_bronze_job import DomainBronzeJob
from src.shared.ingestion.ingestion_models import (
    ExtractionBatch,
    IngestionStatus,
    TableSpec,
)
from src.shared.ingestion.retry_policy import RetryPolicy, execute_with_retry

SPEC = TableSpec("Sales", "Customer", "bronze", "customer", "ID", ("ID",), "ID")


@pytest.mark.parametrize(
    "message, attempts",
    [
        ('connection to server at "x", port 5432 failed: Connection refused', 3),
        ("server closed the connection unexpectedly", 3),
        ("password authentication failed for user", 1),
    ],
)
def test_connection_errors_keep_their_cause_and_retry(monkeypatch, message, attempts):
    calls = []

    def fail(**kwargs):
        calls.append(1)
        raise psycopg2.OperationalError(message)

    monkeypatch.setattr(psycopg2, "connect", fail)

    def operation():
        with PostgreSQLConnector(Settings(_env_file=None)):
            pass

    with pytest.raises(psycopg2.OperationalError, match=message[:20]):
        execute_with_retry(operation, RetryPolicy(), lambda _: None)
    assert len(calls) == attempts


@pytest.mark.parametrize(
    "host, port, server",
    [
        ("db", 1433, "Server=db;"),
        ("db", 1444, "Server=db,1444;"),
        ("PC\\SQL", 1444, "Server=PC\\SQL;"),
    ],
)
def test_windows_auth_uses_custom_port(monkeypatch, host, port, server):
    seen = []
    monkeypatch.setattr(
        "src.shared.connectors.sql_server_connector.pyodbc.connect",
        lambda text, **kwargs: seen.append(text),
    )
    settings = Settings(sql_server_host=host, sql_server_port=port, _env_file=None)
    SQLServerConnector(settings=settings).connect()
    assert server in seen[0]


class _Extractor:
    def __init__(self, settings=None):
        pass

    def iter_table_batches(self, spec, load_date):
        frame = pd.DataFrame(
            {
                "ID": [1],
                "_source_system": "s",
                "_source_table": spec.source_name,
                "_load_date": load_date,
                "_record_hash": "h",
            }
        )
        yield ExtractionBatch(frame, 1, 1, 1)
        raise ConnectionError("source went away")


class _Loader:
    def __init__(self, settings=None):
        pass

    def load(self, dataframe, schema, table, if_exists="replace"):
        return len(dataframe), True


def test_source_failure_is_audited_instead_of_escaping():
    audit = AuditService()
    batch_order = []
    record_batch = audit.record_batch
    audit.record_batch = lambda item: (
        batch_order.append(audit.get_table_load(item.load_id)),
        record_batch(item),
    )[1]
    job = DomainBronzeJob(
        (SPEC,), _Extractor, _Loader, BronzeValidator, audit_service=audit
    )

    first = job.run()["customer"]
    second = job.run()["customer"]

    assert first["status"] == "FAILED" and first["published"] is False
    assert first["error_type"] == "ConnectionError"
    assert audit.get_table_load(first["load_id"]).status is IngestionStatus.FAILED
    assert audit.runs[-1].status is IngestionStatus.FAILED
    assert all(batch_order), "table audit must exist before its batches"
    # A new load never reuses the batch identity of an earlier load.
    assert first["load_id"] != second["load_id"]
    assert len({batch.batch_id for batch in audit.batches}) == 2


def test_clean_customer_accepts_frames_with_dropped_rows():
    frame = pd.DataFrame(
        {
            "CustomerID": [1, 2, 3],
            "PersonID": [None, 10, None],
            "StoreID": [5, None, 6],
            "TerritoryID": [1, 1, 1],
            "AccountNumber": ["A1", "A2", "A3"],
            "_source_system": "s",
            "_load_date": "2026-01-01",
        }
    )
    people = pd.DataFrame(
        {"BusinessEntityID": [10], "FirstName": ["Ann"], "LastName": ["Lee"]}
    )

    cleaned = clean_customer(frame.iloc[1:], people)

    names = cleaned.set_index("customer_id")["customer_name"].to_dict()
    assert names == {2: "Ann Lee", 3: "A3"}
