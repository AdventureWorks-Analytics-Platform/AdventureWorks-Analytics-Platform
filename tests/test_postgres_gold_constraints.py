import pytest

from src.shared.ingestion.postgres_gold_constraint_service import (
    PostgresGoldConstraintError,
    PostgresGoldConstraintService,
)
from src.features.Sales_Performance.jobs.sales_gold_job import (
    GOLD_TABLE_SPECS,
    GoldConstraintManager,
    GoldExecutionIdentity,
)
from tests.test_gold_validation import _frames


class _Cursor:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail
        self.last_query = ""

    def execute(self, query, params=None):
        self.last_query = str(query)
        self.calls.append(("execute", self.last_query, params))
        if self.fail and "CREATE TABLE" in self.last_query:
            raise RuntimeError("ddl failed")

    def fetchall(self):
        if "information_schema.columns" in self.last_query:
            return [
                (spec.target_table, column, "integer", "int4")
                for spec in GOLD_TABLE_SPECS
                for column in spec.required_columns
            ]
        return [
            (spec.target_table, f"pk_{spec.target_table}", "PRIMARY KEY")
            for spec in GOLD_TABLE_SPECS
        ] + [("fact_sales", "fk_fact_sales_customer_id", "FOREIGN KEY")]

    def close(self):
        pass


class _Connection:
    def __init__(self, cursor):
        self.connection = self
        self.cursor_value = cursor
        self.committed = False
        self.rolled_back = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self):
        return self.cursor_value

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True


def _service(cursor):
    connection = _Connection(cursor)
    return (
        PostgresGoldConstraintService(connector_factory=lambda settings: connection),
        connection,
    )


def _candidate():
    manager = GoldConstraintManager()
    return manager.create_candidate_schema(
        _frames(),
        GoldExecutionIdentity.create("pipeline-1", "silver-1"),
        GOLD_TABLE_SPECS,
    )


def test_postgres_adapter_executes_tables_data_pk_fk_and_catalog_inspection(
    monkeypatch,
):
    monkeypatch.setattr(
        "src.shared.ingestion.postgres_gold_constraint_service.execute_values",
        lambda cursor, query, rows, page_size: cursor.calls.append(
            ("insert", str(query), list(rows))
        ),
    )
    service, connection = _service(_Cursor())

    report = service.create_and_verify(_candidate(), GOLD_TABLE_SPECS)

    assert report["constraints_verified"] is True
    assert connection.committed is True
    calls = connection.cursor_value.calls
    create_index = next(i for i, call in enumerate(calls) if "CREATE TABLE" in call[1])
    insert_index = next(i for i, call in enumerate(calls) if call[0] == "insert")
    pk_index = next(i for i, call in enumerate(calls) if "pk_" in call[1])
    fk_index = next(i for i, call in enumerate(calls) if "fk_" in call[1])
    assert create_index < insert_index < pk_index < fk_index


def test_postgres_adapter_rolls_back_ddl_failure():
    service, connection = _service(_Cursor(fail=True))

    with pytest.raises(PostgresGoldConstraintError, match="transaction failed"):
        service.create_and_verify(_candidate(), GOLD_TABLE_SPECS)

    assert connection.committed is False
    assert connection.rolled_back is True


def test_postgres_adapter_rejects_unsafe_candidate_schema():
    service, _ = _service(_Cursor())
    candidate = _candidate()
    candidate["candidate_schema"] = "gold_v001;drop"

    with pytest.raises(PostgresGoldConstraintError, match="unsafe"):
        service.create_and_verify(candidate, GOLD_TABLE_SPECS)
