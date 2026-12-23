from datetime import datetime
import hashlib
import json
from typing import Optional

import pandas as pd

from src.shared.connectors.sql_server_connector import SQLServerConnector
from src.core.settings import Settings, get_settings
from src.shared.ingestion.ingestion_models import ExtractionBatch, TableSpec


def _record_hashes(df: pd.DataFrame) -> list[str]:
    """Hash each source row. dbt snapshots compare these values between runs, so
    a change in the payload format would mark every row as changed."""
    columns = []
    for name in df.columns:
        # pandas turns 5 into 5.0 when another row of the batch is NULL; the
        # hash must depend on this row only.
        columns.append(
            [
                (
                    None
                    if missing
                    else (
                        int(value)
                        if isinstance(value, float) and value.is_integer()
                        else value
                    )
                )
                for value, missing in zip(df[name].tolist(), df[name].isna())
            ]
        )
    return [
        hashlib.sha256(
            json.dumps(dict(zip(df.columns, row)), default=str, sort_keys=True).encode(
                "utf-8"
            )
        ).hexdigest()
        for row in zip(*columns)
    ]


class SalesExtractor:
    """Extract sales-domain source tables from SQL Server."""

    def __init__(
        self,
        source_system: str = "AdventureWorks2012",
        settings: Optional[Settings] = None,
    ):
        self.source_system = source_system
        self.settings = settings or get_settings()

    def extract_table(
        self,
        source_schema: str,
        source_table: str,
        load_date: Optional[datetime] = None,
    ):
        legacy_spec = TableSpec(
            source_schema=source_schema,
            source_table=source_table,
            target_schema="bronze",
            target_table=source_table.lower(),
            primary_key="_legacy_row_key",
            required_columns=("_legacy_row_key",),
            ordering_key="_legacy_row_key",
        )
        batches = self.iter_table_batches(
            legacy_spec,
            load_date=load_date,
            legacy_query=True,
        )
        frames = [batch.dataframe for batch in batches]
        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)

    def iter_table_batches(
        self,
        spec: TableSpec,
        load_date: Optional[datetime] = None,
        legacy_query: bool = False,
        start_after=None,
    ):
        if load_date is None:
            load_date = datetime.now()

        if spec.ordering_key is None:
            raise ValueError("TableSpec ordering_key is required for batch extraction")
        ordering_key = spec.ordering_key

        query = f"SELECT * FROM {spec.source_name}"
        if not legacy_query:
            if start_after is not None:
                query += f" WHERE {ordering_key} > ?"
            # A small memory request: on a PC short of RAM, SQL Server kept the
            # default sort waiting over a minute for its memory grant.
            query += (
                f" ORDER BY {ordering_key}" " OPTION (MAXDOP 1, MAX_GRANT_PERCENT = 1)"
            )

        with SQLServerConnector(settings=self.settings) as sql_conn:
            cursor = sql_conn.connection.cursor()
            try:
                if hasattr(cursor, "timeout"):
                    cursor.timeout = self.settings.bronze_query_timeout_seconds
                elif hasattr(sql_conn.connection, "timeout"):
                    sql_conn.connection.timeout = (
                        self.settings.bronze_query_timeout_seconds
                    )
                if start_after is None:
                    cursor.execute(query)
                else:
                    cursor.execute(query, start_after)
                columns = [description[0] for description in cursor.description]
                batch_number = 1
                while True:
                    rows = cursor.fetchmany(self.settings.batch_size)
                    if not rows:
                        break
                    normalized_rows = [tuple(row) for row in rows]
                    df = pd.DataFrame(normalized_rows, columns=columns)
                    self._add_lineage(df, spec.source_name, load_date)
                    lower_bound, upper_bound = self._batch_bounds(df, ordering_key)
                    yield ExtractionBatch(df, batch_number, lower_bound, upper_bound)
                    batch_number += 1
            finally:
                cursor.close()

    def _add_lineage(
        self, df: pd.DataFrame, source_table: str, load_date: datetime
    ) -> None:
        record_hashes = _record_hashes(df)  # source columns only
        df["_source_system"] = self.source_system
        df["_source_table"] = source_table
        df["_load_date"] = load_date
        df["_record_hash"] = record_hashes

    @staticmethod
    def _batch_bounds(df: pd.DataFrame, ordering_key: str):
        if ordering_key not in df.columns or df.empty:
            return None, None
        return df[ordering_key].iloc[0], df[ordering_key].iloc[-1]
