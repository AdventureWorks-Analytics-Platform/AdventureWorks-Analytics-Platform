"""Run the real Bronze job on brand-new PostgreSQL databases.

Each test creates its own temporary database, so it never touches existing
tables. ``docker`` starts from init-db.sql like Docker Compose does; ``plain``
starts empty and relies on the platform bootstrap alone.
"""

from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pandas as pd
import psycopg2
import pytest

from src.app.pipeline_runner import PipelineRunner
from src.core.settings import get_settings
from src.features.Sales_Performance.domain.bronze.bronze_loader import BronzeLoader
from src.features.Sales_Performance.domain.bronze.bronze_validator import (
    BronzeValidator,
)
from src.jobs.platform_bootstrap import PlatformBootstrapJob
from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.audit_service import PostgresAuditService
from src.shared.ingestion.checkpoint_manager import PostgresCheckpointManager
from src.shared.ingestion.domain_bronze_job import DomainBronzeJob
from src.shared.ingestion.ingestion_models import ExtractionBatch, TableSpec
from src.shared.ingestion.postgres_ingestion_schema import ensure_ingestion_schema
from src.shared.ingestion.postgres_publish_service import PostgresPublishService
from src.shared.ingestion.postgres_reconciliation_service import (
    PostgresReconciliationService,
)
from src.shared.ingestion.quarantine_service import PostgresQuarantineService

pytestmark = [pytest.mark.integration, pytest.mark.postgres_integration]

INIT_SQL = Path("scripts/warehouse/postgres/init/init-db.sql")
SPEC = TableSpec("Sales", "Customer", "bronze", "customer", "ID", ("ID",), "ID")


class _Extractor:
    def __init__(self, settings=None):
        self.fail_at = None

    def iter_table_batches(self, spec, load_date, start_after=None):
        for number, ids in enumerate(([1, 2], [3, 4], [5, 6]), 1):
            if start_after is not None and ids[0] <= int(start_after):
                continue
            if number == self.fail_at:
                raise ConnectionError("Communication link failure")
            frame = pd.DataFrame(
                {
                    "ID": ids,
                    "_source_system": "test",
                    "_source_table": spec.source_name,
                    "_load_date": load_date,
                    "_record_hash": [f"hash-{item}" for item in ids],
                }
            )
            yield ExtractionBatch(frame, number, ids[0], ids[-1])


@pytest.fixture(params=["docker", "plain"])
def new_database(request):
    base = get_settings()
    name = f"aw_fresh_{uuid4().hex}"

    def connect(database):
        connection = psycopg2.connect(
            host=base.postgres_host,
            port=base.postgres_port,
            dbname=database,
            user=base.postgres_username,
            password=base.postgres_password.get_secret_value(),
        )
        connection.autocommit = True
        return connection

    admin = connect(base.postgres_database)
    admin.cursor().execute(f'CREATE DATABASE "{name}"')
    try:
        if request.param == "docker":
            connection = connect(name)
            connection.cursor().execute(INIT_SQL.read_text(encoding="utf-8"))
            connection.close()
        yield base.model_copy(update={"postgres_database": name})
    finally:
        admin.cursor().execute(f'DROP DATABASE "{name}" WITH (FORCE)')
        admin.close()


@pytest.fixture
def settings(new_database):
    ensure_ingestion_schema(new_database)
    return new_database


def _job(settings):
    return DomainBronzeJob(
        (SPEC,),
        extractor_factory=_Extractor,
        loader_factory=BronzeLoader,
        validator_factory=BronzeValidator,
        settings=settings,
        audit_service=PostgresAuditService(settings),
        quarantine_service=PostgresQuarantineService(settings),
        reconciliation_service=PostgresReconciliationService(settings),
        publish_service=PostgresPublishService(settings),
        checkpoint_manager=PostgresCheckpointManager(settings),
        sleeper=lambda _: None,
    )


def _published_ids(settings):
    with PostgreSQLConnector(settings=settings) as connection:
        rows = connection.fetch_results('SELECT "ID" FROM bronze.customer ORDER BY 1')
    return [row[0] for row in rows]


def test_runner_starts_on_a_database_without_platform_tables(new_database):
    health = SimpleNamespace(check_all=lambda: {"status": "ok"})
    pipeline = SimpleNamespace(run=lambda **_: {"status": "SUCCESS"})

    result = PipelineRunner(
        health, PlatformBootstrapJob(new_database), pipeline, settings=new_database
    ).run()

    assert result["status"] == "SUCCESS", result["error"]


def test_bronze_publishes_on_a_fresh_database(settings):
    result = _job(settings).run()["customer"]

    assert result["status"] == "SUCCESS", result["error_message"]
    assert result["published"] is True
    assert _published_ids(settings) == [1, 2, 3, 4, 5, 6]


def test_source_drop_is_audited_and_can_be_resumed(settings):
    job = _job(settings)
    job.extractor.fail_at = 2
    failed = job.run()["customer"]

    assert failed["status"] == "FAILED"
    assert failed["error_type"] == "ConnectionError"
    assert PostgresAuditService(settings).get_run(failed["run_id"]).status == "FAILED"

    resumed = _job(settings).run(resume_load_ids={"bronze.customer": failed["load_id"]})
    assert resumed["customer"]["status"] == "SUCCESS"
    assert _published_ids(settings) == [1, 2, 3, 4, 5, 6]


def test_publish_refuses_staging_that_lost_rows(settings):
    with PostgreSQLConnector(settings=settings) as connection:
        connection.execute_query(
            "CREATE TABLE bronze_staging.partial AS SELECT 1 AS id"
        )

    with pytest.raises(ValueError, match="validated=2, stored=1"):
        PostgresPublishService(settings).publish(
            "customer", "partial", {"validation_passed": True, "target_count": 2}
        )

    with PostgreSQLConnector(settings=settings) as connection:
        published = connection.fetch_results("SELECT to_regclass('bronze.customer')")
    assert published == [(None,)]
