"""Choose where dbt builds Gold, and put a tested build in use."""

from __future__ import annotations

from typing import Any, Mapping

from psycopg2 import sql

from src.core.settings import Settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.postgres_gold_publish_service import (
    PostgresGoldPublicationError,
    PostgresGoldPublishService,
)

# One is in use, the other holds the previous version until the next build.
GOLD_SCHEMAS = ("gold_a", "gold_b")


def next_gold_build(settings: Settings) -> dict[str, str]:
    """Return the dbt variables for the next build: the schema not in use."""
    service = PostgresGoldPublishService(settings)
    with PostgreSQLConnector(settings=settings) as pg:
        cursor = pg.connection.cursor()
        cursor.execute("CREATE SCHEMA IF NOT EXISTS gold")
        service._ensure_pointer_table(cursor)
        service._ensure_audit_table(cursor)
        pg.connection.commit()
        pointer = service._current_pointer(cursor) or {}
        cursor.execute(
            "SELECT coalesce(max(substring(gold_version FROM 2)::INTEGER), 0) + 1 "
            "FROM gold.gold_publication_audit"
        )
        version = cursor.fetchone()[0]
    in_use = pointer.get("candidate_schema")
    schema = GOLD_SCHEMAS[1] if in_use == GOLD_SCHEMAS[0] else GOLD_SCHEMAS[0]
    return {"gold_schema": schema, "gold_version": f"v{version:03d}"}


def publish_gold_build(
    settings: Settings,
    build: Mapping[str, str],
    *,
    gold_run_id: str,
    source_snapshot_id: str,
    validation_report: Mapping[str, Any],
    lease_owner_id: str | None = None,
) -> dict[str, Any]:
    """Move gold.<table> to a build whose dbt tests passed, in one transaction."""
    schema, version = build["gold_schema"], build["gold_version"]
    if schema not in GOLD_SCHEMAS or not validation_report.get("validation_passed"):
        raise PostgresGoldPublicationError(f"{schema} is not a tested dbt build")

    tables = {}
    with PostgreSQLConnector(settings=settings) as pg:
        for table in sorted(PostgresGoldPublishService.required_tables):
            cursor = pg.connection.cursor()
            cursor.execute(
                sql.SQL(
                    "SELECT count(*), min(gold_version), max(gold_version), "
                    "min(source_snapshot_id), max(source_snapshot_id) FROM {}"
                ).format(sql.Identifier(schema, table))
            )
            rows, *lineage = cursor.fetchone()
            # A table left over from an older build must not be published.
            if lineage != [version, version, source_snapshot_id, source_snapshot_id]:
                raise PostgresGoldPublicationError(
                    f"{schema}.{table} is not from build {version} of snapshot "
                    f"{source_snapshot_id}: {lineage}"
                )
            tables[table] = {"rows": rows}
    return PostgresGoldPublishService(settings).publish(
        {
            "candidate_schema": schema,
            "gold_version": version,
            "source_snapshot_id": source_snapshot_id,
            "tables": tables,
        },
        gold_run_id=gold_run_id,
        source_snapshot_id=source_snapshot_id,
        validation_report=validation_report,
        lease_owner_id=lease_owner_id,
    )
