from uuid import uuid4

import pytest

from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.postgres_dbt_validation_registry import (
    DbtValidationError,
    PostgresDbtValidationRegistry,
)
from src.shared.ingestion.postgres_ingestion_schema import ensure_ingestion_schema


pytestmark = [
    pytest.mark.integration,
    pytest.mark.postgres_integration,
]


@pytest.fixture(autouse=True)
def validation_registry_schema():
    ensure_ingestion_schema()


def _run_results(invocation_id, test_status="pass"):
    return {
        "metadata": {"invocation_id": invocation_id},
        "results": [
            {"unique_id": "model.aw.silver_orders", "status": "success"},
            {"unique_id": "test.aw.not_null_orders_id", "status": test_status},
        ],
    }


def _delete_validation(invocation_id):
    with PostgreSQLConnector() as connection:
        connection.execute_query(
            "DELETE FROM bronze.dbt_candidate_validation WHERE invocation_id = %s",
            (invocation_id,),
        )


def test_validation_registry_persists_and_requires_exact_success_evidence():
    snapshot_id = str(uuid4())
    candidate_schema = f"silver_dbt_v{snapshot_id.replace('-', '')}"
    passed_invocation = str(uuid4())
    failed_invocation = str(uuid4())
    registry = PostgresDbtValidationRegistry()
    try:
        passed = registry.record_run_results(
            "silver",
            snapshot_id,
            candidate_schema,
            _run_results(passed_invocation),
        )
        repeated = registry.record_run_results(
            "silver",
            snapshot_id,
            candidate_schema,
            _run_results(passed_invocation),
        )
        failed = registry.record_run_results(
            "silver",
            snapshot_id,
            candidate_schema,
            _run_results(failed_invocation, test_status="fail"),
        )

        assert passed["status"] == "PASSED"
        assert repeated == passed
        assert len(passed["artifact_sha256"]) == 64
        assert failed["status"] == "FAILED"
        with pytest.raises(DbtValidationError, match="different evidence"):
            registry.record_run_results(
                "silver",
                snapshot_id,
                candidate_schema,
                _run_results(passed_invocation, test_status="fail"),
            )
        assert (
            registry.require_success(
                "silver",
                snapshot_id,
                candidate_schema,
                passed_invocation,
            )["status"]
            == "PASSED"
        )
        with pytest.raises(DbtValidationError, match="did not pass"):
            registry.require_success(
                "silver",
                snapshot_id,
                candidate_schema,
                failed_invocation,
            )
        with pytest.raises(DbtValidationError, match="not found"):
            registry.require_success(
                "silver",
                snapshot_id,
                candidate_schema,
                str(uuid4()),
            )
    finally:
        _delete_validation(passed_invocation)
        _delete_validation(failed_invocation)
