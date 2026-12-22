from __future__ import annotations

from psycopg2 import sql

from src.core.settings import Settings, get_settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector

HISTORY_RETENTION = "90 days"


class PostgresHistoryCleanup:
    """Delete Bronze row history that stopped being valid over 90 days ago.

    Run it only while holding the pipeline writer lease.
    """

    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    def run(self) -> dict[str, int]:
        deleted = 0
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
            pg.connection.commit()
        return {"history_rows_deleted": deleted}
