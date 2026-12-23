from decimal import Decimal
from io import StringIO
from typing import Any, Iterable, Tuple

import pandas as pd
from psycopg2 import sql
from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool

from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.core.settings import Settings, get_settings
from src.shared.ingestion.checkpoint_manager import PostgresCheckpointManager

_COPY_ESCAPES = str.maketrans({"\\": r"\\", "\t": r"\t", "\n": r"\n", "\r": r"\r"})


def _copy_value(value: Any) -> str:
    """Write one value the way PostgreSQL's COPY text format reads it."""
    if value is None:
        return r"\N"
    if isinstance(value, str):
        return value.translate(_COPY_ESCAPES)
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        # A NULL elsewhere in the batch turns 5 into 5.0, which an integer column
        # created by an earlier batch would refuse.
        return str(int(value))
    if isinstance(value, Decimal):
        # str() gives 0E-7 for 0.0000000, and pandas stores Decimal as TEXT.
        return format(value, "f")
    if isinstance(value, (bytes, bytearray, memoryview)):
        return r"\\x" + bytes(value).hex()
    return str(value)


def _copy_rows(table, connection, columns: list[str], rows: Iterable[tuple]) -> None:
    """pandas ``to_sql`` method: pandas creates the table, COPY fills it."""
    buffer = StringIO()
    for row in rows:
        buffer.write("\t".join(map(_copy_value, row)) + "\n")
    buffer.seek(0)
    statement = sql.SQL("COPY {}.{} ({}) FROM STDIN").format(
        sql.Identifier(table.schema),
        sql.Identifier(table.name),
        sql.SQL(", ").join(map(sql.Identifier, columns)),
    )
    with connection.connection.cursor() as cursor:
        cursor.copy_expert(statement, buffer)


class BronzeLoader:
    """Load DataFrames into PostgreSQL Bronze tables."""

    staging_schema = "bronze_staging"

    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    def load(
        self,
        df: pd.DataFrame,
        target_schema: str,
        target_table: str,
        if_exists: str = "replace",
    ) -> Tuple[int, bool]:
        with PostgreSQLConnector(settings=self.settings) as pg_conn:
            with pg_conn.connection.cursor() as cursor:
                cursor.execute(
                    "SET statement_timeout = %s",
                    (self.settings.bronze_query_timeout_seconds * 1000,),
                )
            pg_conn.connection.commit()
            engine = create_engine(
                "postgresql://",
                creator=lambda: pg_conn.connection,
                poolclass=StaticPool,
            )
            try:
                df.to_sql(
                    target_table,
                    engine,
                    schema=target_schema,
                    if_exists=if_exists,
                    index=False,
                    method=_copy_rows,
                )
                pg_conn.connection.commit()
                return len(df), True
            except Exception:
                pg_conn.connection.rollback()
                raise

    def read_staging(self, staging_table: str, spec) -> pd.DataFrame:
        """Read the complete run-specific staging table for resume validation."""
        with PostgreSQLConnector(settings=self.settings) as pg_conn:
            engine = create_engine(
                "postgresql://",
                creator=lambda: pg_conn.connection,
                poolclass=StaticPool,
            )
            try:
                return pd.read_sql_query(
                    f'SELECT * FROM "{self.staging_schema}"."{staging_table}"',
                    engine,
                )
            except Exception:
                pg_conn.connection.rollback()
                raise
            finally:
                engine.dispose()

    def load_batch_transactionally(
        self,
        df: pd.DataFrame,
        target_schema: str,
        target_table: str,
        batch_id: str,
        upper_bound,
        checkpoint_manager: PostgresCheckpointManager,
        content_hash: str | None = None,
        if_exists: str = "append",
    ) -> Tuple[int, bool]:
        """Write one batch and its checkpoint in the same database transaction."""
        with PostgreSQLConnector(settings=self.settings) as pg_conn:
            with pg_conn.connection.cursor() as cursor:
                cursor.execute(
                    "SET statement_timeout = %s",
                    (self.settings.bronze_batch_timeout_seconds * 1000,),
                )
            pg_conn.connection.commit()
            engine = create_engine(
                "postgresql://",
                creator=lambda: pg_conn.connection,
                poolclass=StaticPool,
            )
            # Not disposed: that would close the connection the connector reuses.
            with engine.begin() as transaction:
                df.to_sql(
                    target_table,
                    transaction,
                    schema=target_schema,
                    if_exists=if_exists,
                    index=False,
                    method=_copy_rows,
                )
                if content_hash is None:
                    checkpoint_manager.advance_in_transaction(
                        transaction, batch_id, upper_bound
                    )
                else:
                    checkpoint_manager.advance_in_transaction(
                        transaction, batch_id, upper_bound, content_hash
                    )
            return len(df), True
