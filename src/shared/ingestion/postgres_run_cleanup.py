from __future__ import annotations

from psycopg2 import sql

from src.core.settings import Settings, get_settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector

HISTORY_RETENTION = "90 days"

# Every expired run-history row as (step, table, key column, key),
# children first because some databases have foreign keys between these tables.
# Nothing is deleted while this is read, so each rule sees the same rows.
EXPIRED_AUDIT_ROWS = """
WITH cutoff AS (
    SELECT now() - %(retention)s::interval AS oldest
),
kept_gold AS (
    -- The next version number is max(gold_version) + 1: never lose the highest.
    SELECT audit_id, source_snapshot_id
    FROM gold.gold_publication_audit AS audit
    WHERE published_at >= (SELECT oldest FROM cutoff)
       OR published_at = (
           SELECT max(published_at) FROM gold.gold_publication_audit
       )
       OR substring(gold_version FROM 2)::integer = (
           SELECT max(substring(gold_version FROM 2)::integer)
           FROM gold.gold_publication_audit
       )
       OR EXISTS (
           SELECT 1 FROM gold.gold_current_pointer AS pointer
           WHERE audit.gold_version
                 IN (pointer.gold_version, pointer.previous_version)
       )
),
kept_snapshot AS (
    SELECT source_snapshot_id AS snapshot_id FROM kept_gold
    UNION SELECT source_snapshot_id FROM gold.gold_current_pointer
    UNION SELECT source_snapshot_id FROM silver.silver_current_pointer
    UNION SELECT source_snapshot_id FROM bronze.dbt_candidate_validation
        WHERE recorded_at >= (SELECT oldest FROM cutoff)
    UNION SELECT snapshot_id FROM bronze.pipeline_snapshot_manifest
        WHERE coalesce(finished_at, started_at) >= (SELECT oldest FROM cutoff)
    -- Bronze still holds the newest ready snapshot, so it can be resumed.
    UNION (
        SELECT snapshot_id FROM bronze.pipeline_snapshot_manifest
        WHERE status = 'BRONZE_READY'
        ORDER BY coalesce(finished_at, started_at) DESC
        LIMIT 1
    )
),
kept_load AS (
    SELECT load_id, run_id
    FROM bronze.table_load_audit AS load
    WHERE coalesce(finished_at, started_at) IS NULL
       OR coalesce(finished_at, started_at) >= (SELECT oldest FROM cutoff)
       -- A resumed load keeps its first started_at; its run and batches do not.
       OR run_id IN (
           SELECT run_id FROM bronze.pipeline_run_audit
           WHERE coalesce(finished_at, started_at) >= (SELECT oldest FROM cutoff)
       )
       OR load_id IN (
           SELECT load_id FROM bronze.batch_load_audit
           WHERE committed_at >= (SELECT oldest FROM cutoff)
       )
       OR load_id IN (
           SELECT load_id FROM bronze.pipeline_snapshot_target
           JOIN kept_snapshot USING (snapshot_id)
       )
),
kept_batch AS (
    -- A batch lives as long as its load; one without a load has its own age.
    SELECT batch_id FROM bronze.batch_load_audit
    WHERE load_id IN (SELECT load_id FROM kept_load)
       OR (
           load_id NOT IN (SELECT load_id FROM bronze.table_load_audit)
           AND (committed_at < (SELECT oldest FROM cutoff)) IS NOT TRUE
       )
)
SELECT 1, 'bronze.ingestion_checkpoint', 'batch_id', batch_id
FROM bronze.ingestion_checkpoint
WHERE committed_at < (SELECT oldest FROM cutoff)
  AND batch_id NOT IN (SELECT batch_id FROM kept_batch)
UNION ALL
SELECT 2, 'bronze.ingestion_batch_registry', 'batch_id', batch_id
FROM bronze.ingestion_batch_registry
WHERE committed_at < (SELECT oldest FROM cutoff)
  AND batch_id NOT IN (SELECT batch_id FROM kept_batch)
UNION ALL
SELECT 3, 'bronze.rejected_records', 'rejected_id', rejected_id::text
FROM bronze.rejected_records
WHERE rejected_at < (SELECT oldest FROM cutoff)
  AND load_id NOT IN (SELECT load_id FROM kept_load)
UNION ALL
SELECT 4, 'bronze.batch_load_audit', 'batch_id', batch_id
FROM bronze.batch_load_audit
WHERE batch_id NOT IN (SELECT batch_id FROM kept_batch)
UNION ALL
SELECT 5, 'bronze.table_load_audit', 'load_id', load_id
FROM bronze.table_load_audit
WHERE load_id NOT IN (SELECT load_id FROM kept_load)
UNION ALL
SELECT 6, 'bronze.pipeline_run_audit', 'run_id', run_id
FROM bronze.pipeline_run_audit
WHERE coalesce(finished_at, started_at) < (SELECT oldest FROM cutoff)
  AND run_id NOT IN (SELECT run_id FROM kept_load)
  AND run_id NOT IN (
      SELECT pipeline_run_id FROM bronze.pipeline_snapshot_manifest
      JOIN kept_snapshot USING (snapshot_id)
      WHERE pipeline_run_id IS NOT NULL
  )
UNION ALL
SELECT 7, 'bronze.dbt_candidate_validation', 'invocation_id', invocation_id
FROM bronze.dbt_candidate_validation
WHERE source_snapshot_id NOT IN (SELECT snapshot_id FROM kept_snapshot)
UNION ALL
SELECT 8, 'bronze.pipeline_snapshot_target', 'snapshot_id', snapshot_id
FROM bronze.pipeline_snapshot_target
WHERE snapshot_id NOT IN (SELECT snapshot_id FROM kept_snapshot)
UNION ALL
SELECT 9, 'bronze.pipeline_snapshot_manifest', 'snapshot_id', snapshot_id
FROM bronze.pipeline_snapshot_manifest
WHERE snapshot_id NOT IN (SELECT snapshot_id FROM kept_snapshot)
UNION ALL
SELECT 10, 'gold.gold_publication_audit', 'audit_id', audit_id::text
FROM gold.gold_publication_audit
WHERE audit_id NOT IN (SELECT audit_id FROM kept_gold)
ORDER BY 1
"""


class PostgresRunCleanup:
    """Tidy up after a successful run, while it still holds the writer lease.

    - Deletes Bronze row history that stopped being valid over 90 days ago.
    - Deletes run-history rows (audits, checkpoints, rejected records) over 90
      days old that no kept row, current pointer or resumable snapshot needs.
    - Drops every table left in ``bronze_staging``: this run's staging was
      already moved into Bronze, so what is left belongs to earlier failed runs.
    """

    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    def run(self) -> dict[str, object]:
        deleted = 0
        dropped = []
        with PostgreSQLConnector(settings=self.settings) as pg:
            with pg.connection.cursor() as cursor:
                cursor.execute(
                    "SELECT tablename FROM pg_tables WHERE schemaname = 'history'"
                )
                for (table,) in cursor.fetchall():
                    # A row still valid has no dbt_valid_to, so it never matches.
                    cursor.execute(
                        sql.SQL(
                            "DELETE FROM {} WHERE dbt_valid_to < now() - %s::interval"
                        ).format(sql.Identifier("history", table)),
                        (HISTORY_RETENTION,),
                    )
                    deleted += cursor.rowcount
                audit_deleted = self._delete_expired_audit(cursor)
                cursor.execute(
                    "SELECT tablename FROM pg_tables "
                    "WHERE schemaname = 'bronze_staging' ORDER BY 1"
                )
                for (table,) in cursor.fetchall():
                    cursor.execute(
                        sql.SQL("DROP TABLE {}").format(
                            sql.Identifier("bronze_staging", table)
                        )
                    )
                    dropped.append(table)
            pg.connection.commit()
        return {
            "history_rows_deleted": deleted,
            "audit_rows_deleted": audit_deleted,
            "staging_tables_dropped": dropped,
        }

    @staticmethod
    def _delete_expired_audit(cursor) -> dict[str, int]:
        """Delete expired run-history rows and count them per table."""
        cursor.execute(
            "SELECT to_regclass('silver.silver_current_pointer') IS NOT NULL "
            "AND to_regclass('gold.gold_current_pointer') IS NOT NULL "
            "AND to_regclass('gold.gold_publication_audit') IS NOT NULL"
        )
        if not cursor.fetchone()[0]:
            # shortcut: keeps everything until the first Gold publish, revisit if
            # a warehouse ever runs without Gold.
            return {}
        cursor.execute(EXPIRED_AUDIT_ROWS, {"retention": HISTORY_RETENTION})
        expired: dict[tuple[str, str], list[str]] = {}
        for _, table, key, value in cursor.fetchall():
            expired.setdefault((table, key), []).append(value)
        counts = {}
        for (table, key), values in expired.items():
            cursor.execute(
                sql.SQL("DELETE FROM {} WHERE {}::text = ANY(%s)").format(
                    sql.Identifier(*table.split(".")), sql.Identifier(key)
                ),
                (values,),
            )
            counts[table] = cursor.rowcount
        return counts
