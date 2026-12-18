from uuid import uuid4

import pytest

from src.app.bronze_snapshot_gate import REQUIRED_BRONZE_TARGETS
from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.postgres_ingestion_schema import ensure_ingestion_schema
from src.shared.ingestion.postgres_snapshot_manifest import (
    PostgresSnapshotManifestStore,
    SnapshotRecoveryError,
)


pytestmark = [
    pytest.mark.integration,
    pytest.mark.postgres_integration,
]


@pytest.fixture(autouse=True)
def snapshot_manifest_schema():
    ensure_ingestion_schema()


def _delete_snapshot(snapshot_id):
    with PostgreSQLConnector() as connection:
        connection.execute_query(
            "DELETE FROM bronze.pipeline_snapshot_manifest WHERE snapshot_id = %s",
            (snapshot_id,),
        )


def _successful_results():
    return {
        target: {
            "run_id": f"run-{target}",
            "load_id": f"load-{target}",
            "status": "SUCCESS",
            "rows_read": 1,
            "rows_written": 1,
            "rows_rejected": 0,
            "published": True,
        }
        for target in REQUIRED_BRONZE_TARGETS
    }


def test_snapshot_manifest_persists_ready_snapshot_and_target_lineage():
    snapshot_id = f"manifest-test-{uuid4()}"
    store = PostgresSnapshotManifestStore()
    try:
        store.create_snapshot(
            snapshot_id,
            "pipeline-run-test",
            "full",
            REQUIRED_BRONZE_TARGETS,
            "airflow/dag-run-test",
        )
        store.mark_targets_running(snapshot_id, len(REQUIRED_BRONZE_TARGETS))
        store.record_target_results(
            snapshot_id, _successful_results(), REQUIRED_BRONZE_TARGETS
        )
        store.complete_snapshot(
            snapshot_id, "BRONZE_READY", len(REQUIRED_BRONZE_TARGETS)
        )

        with PostgreSQLConnector() as connection:
            manifest = connection.fetch_results(
                """
                SELECT pipeline_run_id, lease_owner_id, status
                FROM bronze.pipeline_snapshot_manifest
                WHERE snapshot_id = %s
                """,
                (snapshot_id,),
            )[0]
            targets = connection.fetch_results(
                """
                SELECT target_name, status, run_id, load_id, rows_rejected, published
                FROM bronze.pipeline_snapshot_target
                WHERE snapshot_id = %s
                ORDER BY target_name
                """,
                (snapshot_id,),
            )

        assert manifest == (
            "pipeline-run-test",
            "airflow/dag-run-test",
            "BRONZE_READY",
        )
        assert len(targets) == len(REQUIRED_BRONZE_TARGETS)
        assert all(
            status == "SUCCESS"
            and run_id
            and load_id
            and rows_rejected == 0
            and published
            for _, status, run_id, load_id, rows_rejected, published in targets
        )
        recovered = store.load_ready_snapshot(
            snapshot_id,
            "airflow/dag-run-test",
            REQUIRED_BRONZE_TARGETS,
        )
        assert set(recovered) == set(REQUIRED_BRONZE_TARGETS)
        assert recovered["bronze.customer"]["run_id"] == "run-bronze.customer"
        with pytest.raises(SnapshotRecoveryError, match="different writer lease owner"):
            store.load_ready_snapshot(
                snapshot_id,
                "airflow/different-dag-run",
                REQUIRED_BRONZE_TARGETS,
            )
    finally:
        _delete_snapshot(snapshot_id)


def test_snapshot_manifest_rejects_rejected_rows_and_failed_targets():
    snapshot_id = f"manifest-test-{uuid4()}"
    store = PostgresSnapshotManifestStore()
    results = _successful_results()
    results["bronze.customer"].update(
        status="SUCCESS_WITH_REJECTIONS",
        rows_rejected=1,
    )
    try:
        store.create_snapshot(
            snapshot_id,
            "pipeline-run-test",
            "full",
            REQUIRED_BRONZE_TARGETS,
        )
        store.mark_targets_running(snapshot_id, len(REQUIRED_BRONZE_TARGETS))
        store.record_target_results(snapshot_id, results, REQUIRED_BRONZE_TARGETS)
        store.complete_snapshot(
            snapshot_id,
            "FAILED",
            len(REQUIRED_BRONZE_TARGETS),
            "Bronze table has rejected rows",
        )

        with PostgreSQLConnector() as connection:
            manifest_status = connection.fetch_results(
                """
                SELECT status
                FROM bronze.pipeline_snapshot_manifest
                WHERE snapshot_id = %s
                """,
                (snapshot_id,),
            )[0][0]
            rejected_target = connection.fetch_results(
                """
                SELECT status, rows_rejected
                FROM bronze.pipeline_snapshot_target
                WHERE snapshot_id = %s AND target_name = 'bronze.customer'
                """,
                (snapshot_id,),
            )[0]

        assert manifest_status == "FAILED"
        assert rejected_target == ("FAILED", 1)
    finally:
        _delete_snapshot(snapshot_id)


def test_snapshot_manifest_cannot_become_ready_with_incomplete_targets():
    snapshot_id = f"manifest-test-{uuid4()}"
    store = PostgresSnapshotManifestStore()
    results = _successful_results()
    results.pop("bronze.person")
    try:
        store.create_snapshot(
            snapshot_id,
            "pipeline-run-test",
            "full",
            REQUIRED_BRONZE_TARGETS,
        )
        store.mark_targets_running(snapshot_id, len(REQUIRED_BRONZE_TARGETS))
        store.record_target_results(snapshot_id, results, REQUIRED_BRONZE_TARGETS)

        with pytest.raises(RuntimeError, match="could not transition"):
            store.complete_snapshot(
                snapshot_id, "BRONZE_READY", len(REQUIRED_BRONZE_TARGETS)
            )
    finally:
        store.complete_snapshot(
            snapshot_id, "FAILED", len(REQUIRED_BRONZE_TARGETS), "incomplete targets"
        )
        _delete_snapshot(snapshot_id)
