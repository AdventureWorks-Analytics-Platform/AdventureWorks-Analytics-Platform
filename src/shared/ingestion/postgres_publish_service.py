import logging

from psycopg2 import sql

from src.core.settings import Settings, get_settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector

logger = logging.getLogger(__name__)


class PostgresPublishService:
    """Atomically promote a validated staging table into published Bronze."""

    staging_schema = "bronze_staging"
    published_schema = "bronze"

    def __init__(
        self,
        settings: Settings | None = None,
        staging_schema: str | None = None,
        published_schema: str | None = None,
    ):
        self.settings = settings or get_settings()
        self.staging_schema = staging_schema or type(self).staging_schema
        self.published_schema = published_schema or type(self).published_schema

    def publish(
        self,
        target_table: str,
        staging_table: str,
        validation_report: dict | None = None,
    ) -> str:
        if validation_report is None or not validation_report.get("validation_passed"):
            raise ValueError("staging validation must pass before PostgreSQL publish")
        self._validate_identifier(target_table)
        self._validate_identifier(staging_table)

        with PostgreSQLConnector(settings=self.settings) as connection:
            cursor = connection.connection.cursor()
            try:
                cursor.execute(
                    "SELECT to_regclass(%s)",
                    (f"{self.staging_schema}.{staging_table}",),
                )
                if cursor.fetchone()[0] is None:
                    raise ValueError(f"staging table does not exist: {staging_table}")

                # The report may describe in-memory rows; publish only what is stored.
                cursor.execute(
                    sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                        sql.Identifier(self.staging_schema),
                        sql.Identifier(staging_table),
                    )
                )
                stored_count = int(cursor.fetchone()[0])
                expected_count = validation_report.get("target_count", stored_count)
                if stored_count != expected_count:
                    raise ValueError(
                        f"staging row count mismatch for {staging_table}: "
                        f"validated={expected_count}, stored={stored_count}"
                    )

                # Same transaction as the swap, so any failure restores the old
                # table. No CASCADE: a view built on it stops the publish.
                cursor.execute(
                    sql.SQL("DROP TABLE IF EXISTS {}.{}").format(
                        sql.Identifier(self.published_schema),
                        sql.Identifier(target_table),
                    )
                )
                cursor.execute(
                    sql.SQL("ALTER TABLE {}.{} SET SCHEMA {}").format(
                        sql.Identifier(self.staging_schema),
                        sql.Identifier(staging_table),
                        sql.Identifier(self.published_schema),
                    )
                )
                cursor.execute(
                    sql.SQL("ALTER TABLE {}.{} RENAME TO {}").format(
                        sql.Identifier(self.published_schema),
                        sql.Identifier(staging_table),
                        sql.Identifier(target_table),
                    )
                )
                connection.connection.commit()
            except Exception:
                connection.connection.rollback()
                raise
            finally:
                cursor.close()
        return f"{self.published_schema}.{target_table}"

    @staticmethod
    def _validate_identifier(identifier: str) -> None:
        if not identifier or not identifier.replace("_", "a").isalnum():
            raise ValueError(f"Invalid publish identifier: {identifier!r}")
        if not (identifier[0].isalpha() or identifier[0] == "_"):
            raise ValueError(f"Invalid publish identifier: {identifier!r}")


class PostgresSilverPublishService(PostgresPublishService):
    """Record which schema serves the tested Silver of a snapshot."""

    published_schema = "silver"
    pointer_table = "silver_current_pointer"

    @staticmethod
    def _current_pointer_schema(cursor, lock: bool = False) -> str | None:
        """Return the schema the Silver pointer serves, or None if unpublished."""
        cursor.execute("SELECT to_regclass('silver.silver_current_pointer')")
        if cursor.fetchone()[0] is None:
            return None
        cursor.execute(
            "SELECT candidate_schema FROM silver.silver_current_pointer "
            "WHERE pointer_id = 1" + (" FOR SHARE" if lock else "")
        )
        row = cursor.fetchone()
        return None if row is None else str(row[0])

    required_tables = frozenset(
        {
            "sales_order_header_clean",
            "sales_order_detail_clean",
            "customer_clean",
            "sales_territory_clean",
            "product_clean",
            "sales_person_clean",
            "location_clean",
            "product_inventory_clean",
            "work_order_clean",
            "scrap_reason_clean",
            "purchase_order_header_clean",
            "purchase_order_detail_clean",
            "vendor_clean",
        }
    )

    def load_published_snapshot(self, source_snapshot_id: str) -> dict:
        """Describe the published Silver version for ``source_snapshot_id``.

        Used by a standalone Gold rerun (``--stage gold --source-snapshot-id``)
        in place of an in-run Silver result. Raises SilverSnapshotUnavailable
        when the Silver pointer does not serve that snapshot or the published
        schema is incomplete.
        """
        if not source_snapshot_id:
            raise SilverSnapshotUnavailable("source_snapshot_id is required")
        with PostgreSQLConnector(settings=self.settings) as connection:
            cursor = connection.connection.cursor()
            try:
                cursor.execute("SELECT to_regclass('silver.silver_current_pointer')")
                if cursor.fetchone()[0] is None:
                    raise SilverSnapshotUnavailable("Silver has never been published")
                cursor.execute(
                    "SELECT candidate_schema, source_snapshot_id, published_at "
                    "FROM silver.silver_current_pointer WHERE pointer_id = 1"
                )
                pointer = cursor.fetchone()
                if pointer is None:
                    raise SilverSnapshotUnavailable("Silver has never been published")
                candidate_schema, pointer_snapshot, published_at = pointer
                if pointer_snapshot != source_snapshot_id:
                    raise SilverSnapshotUnavailable(
                        f"published Silver serves snapshot {pointer_snapshot!r}, "
                        f"not {source_snapshot_id!r}"
                    )
                cursor.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = %s AND table_type = 'BASE TABLE'",
                    (candidate_schema,),
                )
                present = {row[0] for row in cursor.fetchall()}
            finally:
                cursor.close()
        missing = self.required_tables - present
        if missing:
            raise SilverSnapshotUnavailable(
                f"published Silver schema {candidate_schema} is incomplete: "
                f"{sorted(missing)}"
            )
        return {
            "snapshot_id": source_snapshot_id,
            "source_snapshot_id": source_snapshot_id,
            "candidate_schema": candidate_schema,
            "silver": {
                table: {
                    "status": "SUCCESS",
                    "published": True,
                    "source_snapshot_id": source_snapshot_id,
                    "published_target": f"{candidate_schema}.{table}",
                    "published_at": str(published_at),
                }
                for table in sorted(self.required_tables)
            },
        }

    def finalize_snapshot(self, candidate_schema: str, source_snapshot_id: str) -> str:
        self._validate_identifier(candidate_schema)
        required = set(self.required_tables)
        with PostgreSQLConnector(settings=self.settings) as connection:
            cursor = connection.connection.cursor()
            try:
                cursor.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = %s AND table_type = 'BASE TABLE'",
                    (candidate_schema,),
                )
                missing = required - {row[0] for row in cursor.fetchall()}
                if missing:
                    raise ValueError(
                        f"Silver candidate is incomplete: {sorted(missing)}"
                    )
                cursor.execute(
                    "CREATE TABLE IF NOT EXISTS silver.silver_current_pointer ("
                    "pointer_id SMALLINT PRIMARY KEY CHECK (pointer_id = 1), "
                    "candidate_schema VARCHAR(63) NOT NULL, "
                    "source_snapshot_id VARCHAR(128) NOT NULL, "
                    "published_at TIMESTAMPTZ NOT NULL)"
                )
                cursor.execute(
                    "INSERT INTO silver.silver_current_pointer "
                    "(pointer_id, candidate_schema, source_snapshot_id, published_at) "
                    "VALUES (1, %s, %s, CURRENT_TIMESTAMP) "
                    "ON CONFLICT (pointer_id) DO UPDATE SET "
                    "candidate_schema = EXCLUDED.candidate_schema, "
                    "source_snapshot_id = EXCLUDED.source_snapshot_id, "
                    "published_at = EXCLUDED.published_at",
                    (candidate_schema, source_snapshot_id),
                )
                connection.connection.commit()
            except Exception:
                connection.connection.rollback()
                raise
            finally:
                cursor.close()
        return f"silver.{self.pointer_table}"


class SilverSnapshotUnavailable(ValueError):
    """Raised when published Silver does not serve the requested snapshot."""


def published_silver_schema(connection: PostgreSQLConnector) -> str:
    """Return the schema the Silver pointer serves; raise if never published."""
    with connection.connection.cursor() as cursor:
        schema = PostgresSilverPublishService._current_pointer_schema(cursor)
    if schema is None:
        raise SilverSnapshotUnavailable("Silver has never been published")
    PostgresPublishService._validate_identifier(schema)
    return schema
