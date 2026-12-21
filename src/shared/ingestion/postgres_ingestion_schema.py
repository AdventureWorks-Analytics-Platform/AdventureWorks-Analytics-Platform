from src.core.settings import Settings, get_settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector


PLATFORM_SCHEMA_VERSION = "6"


def ensure_ingestion_schema(settings: Settings | None = None) -> dict[str, object]:
    """Apply non-destructive platform metadata DDL and record its version.

    This helper owns only schemas and ingestion metadata. Published Bronze,
    Silver, and Gold data are never dropped, truncated, or replaced here.
    """
    with PostgreSQLConnector(settings=settings or get_settings()) as connection:
        connection.execute_query("CREATE SCHEMA IF NOT EXISTS bronze")
        connection.execute_query("CREATE SCHEMA IF NOT EXISTS silver")
        connection.execute_query("CREATE SCHEMA IF NOT EXISTS gold")
        connection.execute_query("CREATE SCHEMA IF NOT EXISTS bronze_staging")
        connection.execute_query("CREATE SCHEMA IF NOT EXISTS silver_staging")
        connection.execute_query(
            """
            CREATE TABLE IF NOT EXISTS bronze.platform_schema_version (
                component VARCHAR(128) PRIMARY KEY,
                version VARCHAR(64) NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        connection.execute_query(
            """
            CREATE TABLE IF NOT EXISTS bronze.pipeline_run_audit (
                run_id VARCHAR(128) PRIMARY KEY,
                pipeline_name VARCHAR(255) NOT NULL,
                mode VARCHAR(50) NOT NULL,
                status VARCHAR(50) NOT NULL,
                started_at TIMESTAMPTZ NOT NULL,
                finished_at TIMESTAMPTZ,
                error_count INTEGER NOT NULL DEFAULT 0,
                error_type VARCHAR(255),
                error_message TEXT
            )
            """
        )
        connection.execute_query(
            """
            CREATE TABLE IF NOT EXISTS bronze.pipeline_snapshot_manifest (
                snapshot_id VARCHAR(128) PRIMARY KEY,
                pipeline_run_id VARCHAR(128),
                lease_owner_id VARCHAR(255),
                mode VARCHAR(50) NOT NULL,
                status VARCHAR(32) NOT NULL
                    CHECK (status IN ('RUNNING', 'BRONZE_READY', 'FAILED')),
                started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                finished_at TIMESTAMPTZ,
                failure_reason TEXT
            )
            """
        )
        connection.execute_query(
            """
            CREATE TABLE IF NOT EXISTS bronze.pipeline_snapshot_target (
                snapshot_id VARCHAR(128) NOT NULL
                    REFERENCES bronze.pipeline_snapshot_manifest(snapshot_id)
                    ON DELETE CASCADE,
                target_name VARCHAR(255) NOT NULL,
                status VARCHAR(32) NOT NULL
                    CHECK (status IN ('PENDING', 'RUNNING', 'SUCCESS', 'FAILED')),
                run_id VARCHAR(128),
                load_id VARCHAR(128),
                rows_read BIGINT,
                rows_written BIGINT,
                rows_rejected BIGINT,
                published BOOLEAN NOT NULL DEFAULT FALSE,
                started_at TIMESTAMPTZ,
                finished_at TIMESTAMPTZ,
                failure_reason TEXT,
                PRIMARY KEY (snapshot_id, target_name)
            )
            """
        )
        connection.execute_query(
            """
            CREATE TABLE IF NOT EXISTS bronze.pipeline_writer_lease (
                lease_name VARCHAR(64) PRIMARY KEY
                    CHECK (lease_name = 'global'),
                owner_id VARCHAR(255) NOT NULL,
                pipeline_run_id VARCHAR(128),
                acquired_at TIMESTAMPTZ NOT NULL,
                heartbeat_at TIMESTAMPTZ NOT NULL,
                expires_at TIMESTAMPTZ NOT NULL
            )
            """
        )
        connection.execute_query(
            """
            CREATE TABLE IF NOT EXISTS bronze.dbt_candidate_validation (
                invocation_id VARCHAR(128) PRIMARY KEY,
                layer VARCHAR(16) NOT NULL
                    CHECK (layer IN ('silver', 'gold')),
                source_snapshot_id VARCHAR(128) NOT NULL,
                candidate_schema VARCHAR(128) NOT NULL,
                status VARCHAR(16) NOT NULL
                    CHECK (status IN ('PASSED', 'FAILED')),
                models_total INTEGER NOT NULL CHECK (models_total >= 0),
                models_succeeded INTEGER NOT NULL CHECK (models_succeeded >= 0),
                tests_total INTEGER NOT NULL CHECK (tests_total >= 0),
                tests_passed INTEGER NOT NULL CHECK (tests_passed >= 0),
                tests_failed INTEGER NOT NULL CHECK (tests_failed >= 0),
                failure_reason TEXT,
                artifact_sha256 VARCHAR(64) NOT NULL,
                recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        connection.execute_query(
            """
            CREATE TABLE IF NOT EXISTS bronze.table_load_audit (
                load_id VARCHAR(128) PRIMARY KEY,
                run_id VARCHAR(128) NOT NULL,
                stage VARCHAR(50) NOT NULL,
                source_table VARCHAR(255) NOT NULL,
                target_table VARCHAR(255) NOT NULL,
                status VARCHAR(50) NOT NULL,
                rows_read BIGINT NOT NULL DEFAULT 0,
                rows_written BIGINT NOT NULL DEFAULT 0,
                rows_rejected BIGINT NOT NULL DEFAULT 0,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                error_type VARCHAR(255),
                error_message TEXT,
                started_at TIMESTAMPTZ,
                finished_at TIMESTAMPTZ,
                duration_ms BIGINT
            )
            """
        )
        connection.execute_query(
            """
            CREATE TABLE IF NOT EXISTS bronze.batch_load_audit (
                batch_id VARCHAR(128) PRIMARY KEY,
                load_id VARCHAR(128) NOT NULL,
                batch_number INTEGER NOT NULL,
                lower_bound TEXT,
                upper_bound TEXT,
                rows_read BIGINT NOT NULL DEFAULT 0,
                rows_written BIGINT NOT NULL DEFAULT 0,
                rows_rejected BIGINT NOT NULL DEFAULT 0,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                status VARCHAR(50) NOT NULL,
                committed_at TIMESTAMPTZ
                ,duration_ms BIGINT
            )
            """
        )
        connection.execute_query(
            "ALTER TABLE bronze.pipeline_run_audit "
            "ADD COLUMN IF NOT EXISTS error_type VARCHAR(255)"
        )
        connection.execute_query(
            "ALTER TABLE bronze.pipeline_snapshot_manifest "
            "ADD COLUMN IF NOT EXISTS lease_owner_id VARCHAR(255)"
        )
        connection.execute_query(
            "ALTER TABLE bronze.pipeline_run_audit "
            "ADD COLUMN IF NOT EXISTS error_message TEXT"
        )
        connection.execute_query(
            "ALTER TABLE bronze.table_load_audit "
            "ADD COLUMN IF NOT EXISTS duration_ms BIGINT"
        )
        connection.execute_query(
            "ALTER TABLE bronze.batch_load_audit "
            "ADD COLUMN IF NOT EXISTS duration_ms BIGINT"
        )
        connection.execute_query(
            """
            CREATE TABLE IF NOT EXISTS bronze.rejected_records (
                rejected_id BIGSERIAL PRIMARY KEY,
                run_id VARCHAR(128) NOT NULL,
                load_id VARCHAR(128) NOT NULL,
                batch_id VARCHAR(128) NOT NULL,
                source_table VARCHAR(255) NOT NULL,
                record_key VARCHAR(255),
                source_hash VARCHAR(128),
                reason TEXT NOT NULL,
                rejected_at TIMESTAMPTZ NOT NULL,
                transform_version VARCHAR(128) NOT NULL DEFAULT 'unknown',
                error_type VARCHAR(128) NOT NULL DEFAULT 'TransformationError',
                UNIQUE (run_id, load_id, batch_id, record_key, source_hash)
            )
            """
        )
        connection.execute_query(
            "ALTER TABLE bronze.rejected_records "
            "ADD COLUMN IF NOT EXISTS transform_version VARCHAR(128) NOT NULL DEFAULT 'unknown'"
        )
        connection.execute_query(
            "ALTER TABLE bronze.rejected_records "
            "ADD COLUMN IF NOT EXISTS error_type VARCHAR(128) NOT NULL DEFAULT 'TransformationError'"
        )
        connection.execute_query(
            "ALTER TABLE bronze.batch_load_audit "
            "ADD COLUMN IF NOT EXISTS content_hash VARCHAR(128)"
        )
        connection.execute_query(
            """
            CREATE TABLE IF NOT EXISTS bronze.ingestion_batch_registry (
                batch_id VARCHAR(128) PRIMARY KEY,
                content_hash VARCHAR(128) NOT NULL,
                upper_bound TEXT NOT NULL,
                committed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        connection.execute_query(
            """
            CREATE TABLE IF NOT EXISTS bronze.ingestion_checkpoint (
                batch_id VARCHAR(128) PRIMARY KEY,
                upper_bound TEXT NOT NULL,
                committed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        connection.execute_query(
            """
            INSERT INTO bronze.platform_schema_version (component, version)
            VALUES ('platform', %s)
            ON CONFLICT (component) DO UPDATE SET
                version = EXCLUDED.version,
                updated_at = CURRENT_TIMESTAMP
            """,
            (PLATFORM_SCHEMA_VERSION,),
        )
    return {
        "schema_version": PLATFORM_SCHEMA_VERSION,
        "migration": "platform_metadata_v6",
        "objects": [
            "bronze",
            "silver",
            "gold",
            "bronze_staging",
            "silver_staging",
            "bronze.platform_schema_version",
            "bronze.pipeline_run_audit",
            "bronze.pipeline_snapshot_manifest",
            "bronze.pipeline_snapshot_target",
            "bronze.pipeline_writer_lease",
            "bronze.dbt_candidate_validation",
            "bronze.table_load_audit",
            "bronze.batch_load_audit",
            "bronze.rejected_records",
            "bronze.ingestion_batch_registry",
            "bronze.ingestion_checkpoint",
        ],
    }
