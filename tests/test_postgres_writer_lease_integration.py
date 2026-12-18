from uuid import uuid4

import pytest

from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.postgres_ingestion_schema import ensure_ingestion_schema
from src.shared.ingestion.postgres_writer_lease import (
    PostgresWriterLease,
    WriterLeaseConflictError,
    WriterLeaseLostError,
)


pytestmark = [
    pytest.mark.integration,
    pytest.mark.postgres_integration,
]


@pytest.fixture(autouse=True)
def writer_lease_schema():
    ensure_ingestion_schema()


def test_writer_lease_renews_rejects_conflicts_and_recovers_expired_owner():
    first_owner = f"lease-test-{uuid4()}"
    second_owner = f"lease-test-{uuid4()}"
    lease = PostgresWriterLease()
    try:
        lease.acquire(first_owner, "pipeline-run-first")
        lease.renew(first_owner, "pipeline-run-renewed")

        with pytest.raises(WriterLeaseConflictError, match="held by"):
            lease.acquire(second_owner, "pipeline-run-second")

        with PostgreSQLConnector() as connection:
            row = connection.fetch_results(
                """
                SELECT owner_id, pipeline_run_id, expires_at > CURRENT_TIMESTAMP
                FROM bronze.pipeline_writer_lease
                WHERE lease_name = 'global'
                """
            )[0]
            connection.execute_query(
                """
                UPDATE bronze.pipeline_writer_lease
                SET expires_at = CURRENT_TIMESTAMP - INTERVAL '1 second'
                WHERE lease_name = 'global' AND owner_id = %s
                """,
                (first_owner,),
            )

        assert row == (first_owner, "pipeline-run-renewed", True)
        lease.acquire(second_owner, "pipeline-run-second")

        with pytest.raises(WriterLeaseLostError, match="no longer owned"):
            lease.renew(first_owner)

        with pytest.raises(WriterLeaseLostError, match="cannot release"):
            lease.release(first_owner)
        assert lease.release(second_owner) is True
    finally:
        with PostgreSQLConnector() as connection:
            connection.execute_query(
                """
                DELETE FROM bronze.pipeline_writer_lease
                WHERE lease_name = 'global' AND owner_id IN (%s, %s)
                """,
                (first_owner, second_owner),
            )
