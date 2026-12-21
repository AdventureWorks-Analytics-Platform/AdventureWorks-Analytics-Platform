from src.jobs.platform_bootstrap import (
    BOOTSTRAP_OBJECT_INVENTORY,
    PlatformBootstrapJob,
)
from src.shared.ingestion.postgres_ingestion_schema import PLATFORM_SCHEMA_VERSION


class _Connection:
    def __init__(self):
        self.responses = [
            [
                ("bronze", "schema", True),
                ("silver", "schema", True),
                ("gold", "schema", True),
                ("bronze_staging", "schema", True),
                ("silver_staging", "schema", True),
            ],
            [
                ("pipeline_run_audit", "table", True),
                ("pipeline_snapshot_manifest", "table", True),
                ("pipeline_snapshot_target", "table", True),
                ("pipeline_writer_lease", "table", True),
                ("dbt_candidate_validation", "table", True),
                ("platform_schema_version", "table", True),
            ],
            [(PLATFORM_SCHEMA_VERSION,)],
        ]

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def fetch_results(self, query):
        return self.responses.pop(0)


def test_bootstrap_owns_schema_creation_and_readiness():
    calls = []

    def ensure(settings):
        calls.append(settings)

    job = PlatformBootstrapJob(
        settings=object(),
        schema_ensurer=ensure,
        connector_factory=lambda **kwargs: _Connection(),
    )

    result = job.run()

    assert result["status"] == "ok"
    assert result["schema_version"] == PLATFORM_SCHEMA_VERSION
    assert result["migration"] == {}
    assert len(calls) == 1


def test_bootstrap_inventory_is_explicit_and_non_destructive():
    assert "bronze.pipeline_run_audit" in BOOTSTRAP_OBJECT_INVENTORY
    assert "bronze.pipeline_snapshot_manifest" in BOOTSTRAP_OBJECT_INVENTORY
    assert "bronze.pipeline_snapshot_target" in BOOTSTRAP_OBJECT_INVENTORY
    assert "bronze.pipeline_writer_lease" in BOOTSTRAP_OBJECT_INVENTORY
    assert "bronze.dbt_candidate_validation" in BOOTSTRAP_OBJECT_INVENTORY
    assert "silver" in BOOTSTRAP_OBJECT_INVENTORY
    assert all(
        forbidden not in " ".join(BOOTSTRAP_OBJECT_INVENTORY).upper()
        for forbidden in ("DROP", "TRUNCATE", "DELETE")
    )


def test_bootstrap_failure_is_non_success():
    result = PlatformBootstrapJob(
        settings=object(),
        schema_ensurer=lambda settings: (_ for _ in ()).throw(RuntimeError("boom")),
    ).run()

    assert result["status"] == "failed"
    assert result["ready"] is False


def test_bootstrap_reports_missing_objects_and_incompatible_version():
    connection = _Connection()
    connection.responses = [
        [("bronze", "schema", False)],
        [("pipeline_run_audit", "table", False)],
        [("999",)],
    ]
    result = PlatformBootstrapJob(
        settings=object(),
        schema_ensurer=lambda settings: None,
        connector_factory=lambda **kwargs: connection,
    ).run()

    assert result["status"] == "failed"
    assert result["readiness"]["phase"] == "post_bootstrap"
    assert result["readiness"]["status"] == "failed"
    assert result["error_type"] == "IncompatibleSchemaVersion"
    assert any(
        check["category"] == "version" for check in result["readiness"]["checks"]
    )


def test_bootstrap_can_retry_after_a_partial_setup_failure():
    attempts = []

    def flaky_ensurer(settings):
        attempts.append(settings)
        if len(attempts) == 1:
            raise RuntimeError("metadata migration interrupted")
        return {
            "schema_version": PLATFORM_SCHEMA_VERSION,
            "migration": "platform_metadata_v6",
        }

    first = PlatformBootstrapJob(settings=object(), schema_ensurer=flaky_ensurer).run()
    second = PlatformBootstrapJob(
        settings=object(),
        schema_ensurer=flaky_ensurer,
        connector_factory=lambda **kwargs: _Connection(),
    ).run()

    assert first["status"] == "failed"
    assert second["status"] == "ok"
    assert len(attempts) == 2
