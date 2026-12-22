from __future__ import annotations

from psycopg2 import sql

from src.core.settings import Settings, get_settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector

HISTORY_RETENTION = "90 days"


class PostgresRunCleanup:
    """Tidy up after a successful run, while it still holds the writer lease.

    - Deletes Bronze row history that stopped being valid over 90 days ago.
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
        return {"history_rows_deleted": deleted, "staging_tables_dropped": dropped}
