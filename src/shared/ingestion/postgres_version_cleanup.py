"""Drop superseded Bronze, Silver and Gold versions after a successful run."""

from __future__ import annotations

import logging
from typing import Any

import psycopg2
from psycopg2 import sql

from src.core.settings import Settings, get_settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.postgres_publish_service import PostgresSilverPublishService

logger = logging.getLogger(__name__)

PREVIOUS_VERSIONS_TO_KEEP = 2
FAILED_GOLD_RETENTION = "24 hours"
HISTORY_RETENTION = "90 days"


class PostgresVersionCleanup:
    """Keep the current and the newest previous Silver and Gold versions.

    Bronze is replaced in place; copies left by older releases are dropped.
    Row history that stopped being valid longer than 90 days ago is deleted.

    Run it only while holding the pipeline writer lease. Every version is
    dropped in its own transaction and without CASCADE: one that another object
    depends on, or that a reader has locked, is reported as skipped.
    """

    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    def run(self) -> dict[str, Any]:
        report: dict[str, Any] = {"dropped": [], "skipped": []}
        with PostgreSQLConnector(settings=self.settings) as pg:
            with pg.connection.cursor() as cursor:
                tables = [("bronze", name) for name in self._old_bronze(cursor)]
                schemas = self._old_silver(cursor) + self._old_gold(cursor)
                for schema, table in tables:
                    self._drop(cursor, report, f"{schema}.{table}", schema, [table])
                for schema in schemas:
                    cursor.execute(
                        "SELECT tablename FROM pg_tables WHERE schemaname = %s",
                        (schema,),
                    )
                    names = [row[0] for row in cursor.fetchall()]
                    self._drop(cursor, report, schema, schema, names, whole=True)
                report["history_rows_deleted"] = self._delete_old_history(cursor)
                pg.connection.commit()
        return report

    @staticmethod
    def _delete_old_history(cursor) -> int:
        cursor.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'history'")
        deleted = 0
        for (table,) in cursor.fetchall():
            # A row still valid has no dbt_valid_to, so it never matches.
            cursor.execute(
                sql.SQL(
                    "DELETE FROM {} WHERE dbt_valid_to < now() - %s::interval"
                ).format(sql.Identifier("history", table)),
                (HISTORY_RETENTION,),
            )
            deleted += cursor.rowcount
        return deleted

    @staticmethod
    def _old_bronze(cursor) -> list[str]:
        cursor.execute(
            """
            SELECT c.relname
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'bronze' AND c.relkind = 'r'
              AND c.relname ~ '^.+__previous__[0-9a-f]{32}$'
            """
        )
        return [row[0] for row in cursor.fetchall()]

    @staticmethod
    def _old_silver(cursor) -> list[str]:
        current = PostgresSilverPublishService._current_pointer_schema(cursor)
        if current is None:
            return []
        cursor.execute(
            """
            SELECT nspname FROM pg_namespace
            WHERE nspname ~ '^silver_v[0-9a-f]{32}(_[0-9a-f]{8})?$' AND nspname <> %s
            ORDER BY oid DESC
            """,
            (current,),
        )
        return [row[0] for row in cursor.fetchall()][PREVIOUS_VERSIONS_TO_KEEP:]

    @staticmethod
    def _old_gold(cursor) -> list[str]:
        cursor.execute(
            "SELECT to_regclass('gold.gold_current_pointer'), "
            "to_regclass('gold.gold_publication_audit')"
        )
        if None in cursor.fetchone():
            return []
        cursor.execute(
            """
            SELECT candidate_schema, 'gold_' || previous_version
            FROM gold.gold_current_pointer WHERE pointer_id = 1
            """
        )
        pointer = cursor.fetchone()
        if pointer is None:
            return []
        current, previous = pointer
        cursor.execute("SELECT candidate_schema FROM gold.gold_publication_audit")
        published = {row[0] for row in cursor.fetchall()} | {previous}
        cursor.execute(
            """
            SELECT nspname FROM pg_namespace
            WHERE nspname ~ '^gold_v[0-9]+$' AND nspname <> %s
            ORDER BY substring(nspname FROM 7)::INTEGER DESC
            """,
            (current,),
        )
        others = [row[0] for row in cursor.fetchall()]
        old = [name for name in others if name in published]
        old = old[PREVIOUS_VERSIONS_TO_KEEP:]
        for name in others:
            if name in published:
                continue
            # Never published: a failed candidate, kept for a while to debug it.
            cursor.execute("SELECT to_regclass(%s)", (f"{name}.dim_date",))
            if cursor.fetchone()[0] is None:
                continue
            cursor.execute(
                sql.SQL("SELECT max(created_at) < now() - %s::interval FROM {}").format(
                    sql.Identifier(name, "dim_date")
                ),
                (FAILED_GOLD_RETENTION,),
            )
            if cursor.fetchone()[0]:
                old.append(name)
        return old

    @staticmethod
    def _drop(cursor, report, label, schema, tables, whole=False) -> None:
        connection = cursor.connection
        connection.commit()
        try:
            cursor.execute("SET LOCAL lock_timeout = '5s'")
            if tables:
                cursor.execute(
                    sql.SQL("DROP TABLE {}").format(
                        sql.SQL(", ").join(
                            sql.Identifier(schema, table) for table in tables
                        )
                    )
                )
            if whole:
                cursor.execute(sql.SQL("DROP SCHEMA {}").format(sql.Identifier(schema)))
            if whole and schema.startswith("gold_v"):
                # A dropped version number can be reused; its batch evidence must not be.
                cursor.execute(
                    "DELETE FROM gold.gold_batch_registry WHERE candidate_schema = %s",
                    (schema,),
                )
            connection.commit()
            report["dropped"].append(label)
        except (
            psycopg2.errors.DependentObjectsStillExist,
            psycopg2.errors.LockNotAvailable,
        ) as exc:
            connection.rollback()
            logger.warning("Kept old version %s: %s", label, type(exc).__name__)
            report["skipped"].append(label)
