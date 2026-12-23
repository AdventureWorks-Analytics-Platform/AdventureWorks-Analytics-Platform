"""The faster Bronze load must store and hash exactly what the old one did."""

from datetime import date, datetime
from decimal import Decimal
import hashlib
import json

import pandas as pd
import psycopg2
import pytest

from src.core.settings import Settings
from src.features.Sales_Performance.domain.bronze.bronze_loader import (
    BronzeLoader,
    _copy_value,
)
from src.features.Sales_Performance.domain.bronze.sales_extractor import (
    _record_hashes,
)
from src.shared.connectors.postgres_connector import (
    PostgreSQLConnector,
    reuse_connections,
)


def _row_by_row_hash(row: pd.Series) -> str:
    """The original implementation, kept as the reference."""
    payload = row.to_dict()
    for key, value in payload.items():
        if pd.isna(value):
            payload[key] = None
        elif isinstance(value, float) and value.is_integer():
            payload[key] = int(value)
    normalized = json.dumps(payload, default=str, sort_keys=True)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def _frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Id": [1, 2, 3],
            "NullableId": [5, None, 7],
            "Rate": [0.25, 3.0, None],
            "Price": [Decimal("10.0000"), None, Decimal("0E-7")],
            "Flag": [True, False, True],
            "Text": ["tab\tnewline\nback\\slash", "", None],
            "Name": ["Nguyễn", r"\N", "c\r"],
            "ModifiedDate": [
                datetime(2014, 1, 2),
                None,
                datetime(2014, 1, 2, 3, 4, 5, 120000),
            ],
            "Day": [date(2014, 1, 2), None, date(2015, 1, 2)],
            "Raw": [b"\x00\\a", None, b""],
        }
    )


def test_batch_hashes_match_the_row_by_row_hashes():
    frame = _frame()
    # The original saw object rows because the lineage columns are text.
    expected = [_row_by_row_hash(r) for _, r in frame.astype(object).iterrows()]
    assert _record_hashes(frame) == expected


def test_copy_value_keeps_null_empty_and_special_text_apart():
    assert _copy_value(None) == r"\N"
    assert _copy_value("") == ""
    assert _copy_value(r"\N") == r"\\N"
    assert _copy_value("a\tb\nc") == r"a\tb\nc"
    assert _copy_value(Decimal("0E-7")) == "0.0000000"
    assert _copy_value(True) == "true"
    assert (_copy_value(5.0), _copy_value(5.25)) == ("5", "5.25")
    assert _copy_value(b"\x01") == r"\\x01"


class _FakeConnection:
    def __init__(self):
        self.closed = 0
        self.alive = True
        self.resets = 0

    def reset(self):
        if not self.alive:
            raise psycopg2.OperationalError("server closed the connection")
        self.resets += 1

    def rollback(self):
        pass

    def close(self):
        self.closed = 1


@pytest.fixture
def opened(monkeypatch):
    connections = []

    def connect(**_):
        connections.append(_FakeConnection())
        return connections[-1]

    monkeypatch.setattr(psycopg2, "connect", connect)
    return connections


def _use():
    with PostgreSQLConnector(Settings(_env_file=None)):
        pass


def test_connection_is_reused_with_clean_settings_then_closed(opened):
    with reuse_connections():
        _use()
        _use()
        assert len(opened) == 1 and opened[0].resets == 1 and not opened[0].closed
        with PostgreSQLConnector(Settings(_env_file=None)):
            _use()  # a connection in use is never shared
        assert len(opened) == 2
    assert all(connection.closed for connection in opened)
    _use()
    assert len(opened) == 3 and opened[2].closed


def test_dead_idle_connection_is_replaced(opened):
    with reuse_connections():
        _use()
        opened[0].alive = False
        _use()
    assert len(opened) == 2 and opened[0].closed


@pytest.mark.integration
@pytest.mark.postgres_integration
def test_copy_stores_the_same_rows_as_insert():
    frame = _frame()
    names = ("speed_copy_test", "speed_insert_test")
    with PostgreSQLConnector() as pg:
        pg.execute_query("CREATE SCHEMA IF NOT EXISTS bronze")
    try:
        BronzeLoader().load(frame, "bronze", names[0])
        with PostgreSQLConnector() as pg:
            from sqlalchemy import create_engine
            from sqlalchemy.pool import StaticPool

            engine = create_engine(
                "postgresql://", creator=lambda: pg.connection, poolclass=StaticPool
            )
            frame.to_sql(names[1], engine, schema="bronze", index=False, method="multi")
            pg.connection.commit()
            copied, inserted = (
                pg.fetch_results(f'SELECT t::text FROM bronze.{name} t ORDER BY "Id"')
                for name in names
            )
        assert copied == inserted
    finally:
        with PostgreSQLConnector() as pg:
            for name in names:
                pg.execute_query(f"DROP TABLE IF EXISTS bronze.{name}")
