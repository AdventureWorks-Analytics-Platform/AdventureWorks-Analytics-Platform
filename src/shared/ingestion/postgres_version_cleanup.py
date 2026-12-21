"""Drop superseded Bronze, Silver and Gold versions after a successful run."""

from __future__ import annotations

from collections import defaultdict
import logging

import psycopg2
from psycopg2 import sql

from src.core.settings import Settings, get_settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.postgres_publish_service import PostgresSilverPublishService

logger = logging.getLogger(__name__)

PREVIOUS_VERSIONS_TO_KEEP = 2
FAILED_GOLD_RETENTION = "24 hours"


class PostgresVersionCleanup:
    """Keep the current version and the newest previous ones of every layer.

    Run it only while holding the pipeline writer lease. Every version is
    dropped in its own transaction and without CASCADE: one that another object
    depends on, or that a reader has locked, is reported as skipped.
    """

    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    def run(self) -> dict[str, list[str]]:
        report: dict[str, list[str]] = {"dropped": [], "skipped": []}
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
        return report

    @staticmethod
    def _old_bronze(cursor) -> list[str]:
        # shortcut: OID order is creation order until the OID counter wraps at
        # 4 billion; put a timestamp in the backup name if that ever gets close.
        cursor.execute(
            """
            SELECT c.relname
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'bronze' AND c.relkind = 'r'
              AND c.relname ~ '^.+__previous__[0-9a-f]{32}$'
            ORDER BY c.oid DESC
            """
        )
        backups = defaultdict(list)
        for (name,) in cursor.fetchall():
            backups[name.rsplit("__previous__", 1)[0]].append(name)
        return [
            name
            for names in backups.values()
            for name in names[PREVIOUS_VERSIONS_TO_KEEP:]
        ]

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
