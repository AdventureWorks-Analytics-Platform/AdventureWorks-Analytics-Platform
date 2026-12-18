from __future__ import annotations

from collections.abc import Mapping
from hashlib import sha256
import json

from src.core.settings import Settings, get_settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector


class DbtValidationError(RuntimeError):
    """Raised when dbt validation evidence is missing or does not pass."""


class PostgresDbtValidationRegistry:
    """Persist dbt build/test evidence for a specific candidate and snapshot."""

    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    def record_run_results(
        self,
        layer: str,
        source_snapshot_id: str,
        candidate_schema: str,
        run_results: Mapping[str, object],
    ) -> dict[str, object]:
        self._validate_candidate(layer, source_snapshot_id, candidate_schema)
        summary = summarize_dbt_run_results(run_results)
        artifact_sha256 = sha256(
            json.dumps(run_results, sort_keys=True, separators=(",", ":")).encode(
                "utf-8"
            )
        ).hexdigest()
        values = (
            summary["invocation_id"],
            layer,
            source_snapshot_id,
            candidate_schema,
            summary["status"],
            summary["models_total"],
            summary["models_succeeded"],
            summary["tests_total"],
            summary["tests_passed"],
            summary["tests_failed"],
            summary["failure_reason"],
            artifact_sha256,
        )
        with PostgreSQLConnector(settings=self.settings) as connection:
            cursor = connection.execute_query(
                """
                INSERT INTO bronze.dbt_candidate_validation (
                    invocation_id, layer, source_snapshot_id, candidate_schema,
                    status, models_total, models_succeeded, tests_total,
                    tests_passed, tests_failed, failure_reason, artifact_sha256
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (invocation_id) DO NOTHING
                RETURNING invocation_id
                """,
                values,
            )
            persisted = cursor.fetchone()
            cursor.close()
        if persisted is None:
            with PostgreSQLConnector(settings=self.settings) as connection:
                cursor = connection.execute_query(
                    """
                    SELECT layer, source_snapshot_id, candidate_schema, status,
                           models_total, models_succeeded, tests_total,
                           tests_passed, tests_failed, failure_reason, artifact_sha256
                    FROM bronze.dbt_candidate_validation
                    WHERE invocation_id = %s
                    """,
                    (summary["invocation_id"],),
                )
                existing = cursor.fetchone()
                cursor.close()
            if existing is None or existing != values[1:]:
                raise DbtValidationError(
                    "dbt invocation ID is already registered with different evidence"
                )
        return {**summary, "artifact_sha256": artifact_sha256}

    def require_success(
        self,
        layer: str,
        source_snapshot_id: str,
        candidate_schema: str,
        invocation_id: str,
    ) -> dict[str, object]:
        self._validate_candidate(layer, source_snapshot_id, candidate_schema)
        if not invocation_id:
            raise ValueError("dbt validation invocation ID is required")
        with PostgreSQLConnector(settings=self.settings) as connection:
            cursor = connection.execute_query(
                """
                SELECT status, models_total, models_succeeded,
                       tests_total, tests_passed, tests_failed,
                       failure_reason, artifact_sha256
                FROM bronze.dbt_candidate_validation
                WHERE invocation_id = %s
                  AND layer = %s
                  AND source_snapshot_id = %s
                  AND candidate_schema = %s
                """,
                (invocation_id, layer, source_snapshot_id, candidate_schema),
            )
            row = cursor.fetchone()
            cursor.close()
        if row is None:
            raise DbtValidationError("matching dbt validation evidence was not found")
        if (
            row[0] != "PASSED"
            or row[1] <= 0
            or row[1] != row[2]
            or row[3] <= 0
            or row[3] != row[4]
            or row[5] != 0
        ):
            raise DbtValidationError(f"dbt validation did not pass: {row[6] or row[0]}")
        return {
            "invocation_id": invocation_id,
            "layer": layer,
            "source_snapshot_id": source_snapshot_id,
            "candidate_schema": candidate_schema,
            "status": row[0],
            "models_total": row[1],
            "models_succeeded": row[2],
            "tests_total": row[3],
            "tests_passed": row[4],
            "tests_failed": row[5],
            "failure_reason": row[6],
            "artifact_sha256": row[7],
        }

    @staticmethod
    def _validate_candidate(
        layer: str, source_snapshot_id: str, candidate_schema: str
    ) -> None:
        if layer not in {"silver", "gold"}:
            raise ValueError("dbt validation layer must be 'silver' or 'gold'")
        if not source_snapshot_id:
            raise ValueError("source snapshot ID is required")
        expected_schema = f"{layer}_dbt_v{source_snapshot_id.replace('-', '')}"
        if candidate_schema != expected_schema:
            raise ValueError(
                f"candidate schema mismatch: expected={expected_schema}, "
                f"found={candidate_schema}"
            )


def _resource_type(result: object) -> str | None:
    """Return the dbt resource type of one run_results.json entry.

    dbt's run_results.json does not carry a ``resource_type`` field; each entry
    is identified by ``unique_id`` such as ``model.<project>.<name>`` or
    ``test.<project>.<name>``, so the type is the prefix before the first dot.
    """
    if not isinstance(result, Mapping):
        return None
    unique_id = result.get("unique_id")
    if not isinstance(unique_id, str) or "." not in unique_id:
        return None
    return unique_id.split(".", 1)[0]


def summarize_dbt_run_results(
    run_results: Mapping[str, object],
) -> dict[str, object]:
    metadata = run_results.get("metadata")
    if not isinstance(metadata, Mapping):
        raise ValueError("dbt run_results metadata is missing")
    invocation_id = metadata.get("invocation_id")
    if not isinstance(invocation_id, str) or not invocation_id.strip():
        raise ValueError("dbt run_results invocation_id is missing")

    results = run_results.get("results")
    if not isinstance(results, list):
        raise ValueError("dbt run_results results must be a list")
    model_results = [result for result in results if _resource_type(result) == "model"]
    # Data tests ("test.") and unit tests ("unit_test.") both gate promotion.
    test_results = [
        result for result in results if _resource_type(result) in {"test", "unit_test"}
    ]
    models_succeeded = sum(
        result.get("status") == "success" for result in model_results
    )
    tests_passed = sum(result.get("status") == "pass" for result in test_results)
    tests_failed = len(test_results) - tests_passed
    failures = []
    if not model_results:
        failures.append("dbt run_results contains no model results")
    elif models_succeeded != len(model_results):
        failures.append("one or more dbt models did not succeed")
    if not test_results:
        failures.append("dbt run_results contains no test results")
    elif tests_passed != len(test_results):
        failures.append("one or more dbt tests did not pass")
    return {
        "invocation_id": invocation_id,
        "status": "PASSED" if not failures else "FAILED",
        "models_total": len(model_results),
        "models_succeeded": models_succeeded,
        "tests_total": len(test_results),
        "tests_passed": tests_passed,
        "tests_failed": tests_failed,
        "failure_reason": "; ".join(failures) or None,
    }
