"""Real-PostgreSQL proof for the Gold view, Silver rerun and lease fixes.

The fixtures drop objects in ``gold`` and ``silver``, so everything here refuses
to run unless the connection is the disposable ``adventureworks_test`` database.
"""

from pathlib import Path
from uuid import uuid4

import psycopg2
import pytest

from src.core.settings import get_settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.postgres_gold_publish_service import (
    POINTER_TABLE,
    PostgresGoldPublicationError,
    PostgresGoldPublishService,
)
from src.shared.ingestion.postgres_ingestion_schema import ensure_ingestion_schema
from src.shared.ingestion.postgres_publish_service import (
    PostgresSilverPublishService,
    SilverSnapshotUnavailable,
)
from src.shared.ingestion.postgres_writer_lease import (
    PostgresWriterLease,
    WriterLeaseLostError,
)
from tests.test_postgres_gold_publish_integration import _candidate

pytestmark = [pytest.mark.integration, pytest.mark.postgres_integration]

LEGACY_DDL = (
    Path(__file__).resolve().parents[1]
    / "scripts/warehouse/postgres/schema/03_create_gold_schema.sql"
)
GOLD_TABLES = sorted(PostgresGoldPublishService().required_tables)
BI_ROLE = "agent_test_bi_reader"


def _query(sql, params=None):
    with PostgreSQLConnector() as connection:
        return connection.fetch_results(sql, params)


def _execute(*statements):
    with PostgreSQLConnector() as connection:
        for statement in statements:
            connection.execute_query(statement)


def _kinds():
    return dict(
        _query(
            "SELECT c.relname, c.relkind::text FROM pg_class c "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'gold' AND c.relkind IN ('r', 'v')"
        )
    )


def _reset():
    assert _query("SELECT current_database()") == [("adventureworks_test",)]
    schemas = _query(
        r"SELECT nspname FROM pg_namespace WHERE nspname ~ '^(gold|silver)_v'"
    )
    _execute(
        *[f'DROP SCHEMA "{name}" CASCADE' for (name,) in schemas],
        *[
            f'DROP {"VIEW" if kind == "v" else "TABLE"} IF EXISTS gold."{name}" CASCADE'
            for name, kind in _kinds().items()
        ],
        "DROP TABLE IF EXISTS silver.silver_current_pointer",
        "DELETE FROM bronze.pipeline_writer_lease WHERE owner_id LIKE 'fix-test-%'",
    )


@pytest.fixture(autouse=True)
def clean_test_database():
    assert get_settings().postgres_database == "adventureworks_test"
    ensure_ingestion_schema()
    _reset()
    yield
    _reset()


@pytest.fixture
def legacy_gold():
    _execute(
        LEGACY_DDL.read_text(encoding="utf-8"),
        "INSERT INTO gold.fact_sales (sales_order_detail_id) VALUES (-1)",
    )


@pytest.fixture
def owner():
    return f"fix-test-{uuid4()}"


def _publish(run_id, *, service=None, candidate=None, **kwargs):
    candidate = candidate or _candidate(run_id)
    result = (service or PostgresGoldPublishService()).publish(
        candidate,
        gold_run_id=run_id,
        source_snapshot_id=f"snapshot-{run_id}",
        **kwargs,
    )
    return result, candidate


def _assert_serves(schema):
    assert _query(f"SELECT candidate_schema FROM gold.{POINTER_TABLE}") == [(schema,)]
    targets = _query(
        "SELECT view_name, table_schema FROM information_schema.view_table_usage "
        "WHERE view_schema = 'gold'"
    )
    assert sorted(targets) == [(table, schema) for table in GOLD_TABLES]


def _expire(owner_id):
    _execute(
        "UPDATE bronze.pipeline_writer_lease SET expires_at = "
        "CURRENT_TIMESTAMP - INTERVAL '1 second' "
        f"WHERE owner_id = '{owner_id}'"
    )


def test_first_publish_keeps_legacy_rows_and_second_only_moves_views(legacy_gold):
    before = _kinds()
    migrated = {table for table in GOLD_TABLES if before.get(table) == "r"}
    assert "fact_sales" in migrated

    first, first_candidate = _publish("fix-first")
    _assert_serves(first["candidate_schema"])
    kinds = _kinds()
    assert {t for t in GOLD_TABLES if f"{t}__legacy" in kinds} == migrated
    assert _query("SELECT sales_order_detail_id FROM gold.fact_sales__legacy") == [
        (-1,)
    ]
    assert _query("SELECT count(*) FROM gold.fact_sales") == [
        (first_candidate["tables"]["fact_sales"]["rows"],)
    ]

    second, _ = _publish("fix-second")
    assert second["candidate_schema"] != first["candidate_schema"]
    _assert_serves(second["candidate_schema"])
    assert _kinds() == kinds


def test_failed_first_publish_rolls_back_the_legacy_rename(legacy_gold):
    before = _kinds()
    _execute("CREATE TABLE gold.dim_product__legacy (id INTEGER)")

    with pytest.raises(PostgresGoldPublicationError, match="already exists"):
        _publish("fix-rollback")

    assert _kinds() == {**before, "dim_product__legacy": "r"}
    assert _query("SELECT sales_order_detail_id FROM gold.fact_sales") == [(-1,)]


def test_column_changes_between_versions_do_not_block_publish():
    _publish("fix-columns-old")
    candidate = _candidate("fix-columns-new")
    schema = candidate["candidate_schema"]
    _execute(
        f'ALTER TABLE "{schema}".fact_sales DROP COLUMN order_qty',
        f'ALTER TABLE "{schema}".fact_sales ALTER COLUMN line_total TYPE TEXT',
    )

    _publish("fix-columns-new", candidate=candidate)

    _assert_serves(schema)
    columns = dict(
        _query(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = 'gold' AND table_name = 'fact_sales'"
        )
    )
    assert "order_qty" not in columns
    assert columns["line_total"] == "text"


def test_dependent_user_view_blocks_publish_and_survives():
    first, _ = _publish("fix-dependent-old")
    _execute("CREATE VIEW gold.user_report AS SELECT * FROM gold.fact_sales")

    with pytest.raises(PostgresGoldPublicationError, match="Dependent"):
        _publish("fix-dependent-new")

    assert _kinds()["user_report"] == "v"
    _execute("DROP VIEW gold.user_report")
    _assert_serves(first["candidate_schema"])


def test_long_reader_times_out_publish_and_old_version_keeps_serving():
    first, _ = _publish("fix-lock-old")
    candidate = _candidate("fix-lock-new")
    settings = get_settings().model_copy(
        update={"gold_publish_lock_timeout_seconds": 1}
    )
    with PostgreSQLConnector() as reader:
        cursor = reader.connection.cursor()
        cursor.execute("SELECT count(*) FROM gold.fact_sales")
        with pytest.raises(PostgresGoldPublicationError, match="LockNotAvailable"):
            _publish(
                "fix-lock-new",
                service=PostgresGoldPublishService(settings=settings),
                candidate=candidate,
            )
        reader.connection.rollback()
    _assert_serves(first["candidate_schema"])


def test_bi_role_can_read_views_after_every_publish():
    settings = get_settings().model_copy(update={"gold_consumer_read_role": BI_ROLE})
    service = PostgresGoldPublishService(settings=settings)
    _execute(
        f"CREATE ROLE {BI_ROLE} NOLOGIN", f"GRANT USAGE ON SCHEMA gold TO {BI_ROLE}"
    )
    try:
        for run_id in ("fix-role-1", "fix-role-2"):
            result, _ = _publish(run_id, service=service)
            with PostgreSQLConnector() as connection:
                cursor = connection.connection.cursor()
                cursor.execute(f"SET ROLE {BI_ROLE}")
                for table in GOLD_TABLES:
                    cursor.execute(f'SELECT count(*) FROM gold."{table}"')
                with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                    cursor.execute(
                        f'SELECT 1 FROM "{result["candidate_schema"]}".fact_sales'
                    )
    finally:
        _execute(f"DROP OWNED BY {BI_ROLE}", f"DROP ROLE {BI_ROLE}")


def test_publish_requires_a_live_lease_of_the_same_owner(owner):
    lease = PostgresWriterLease()
    lease.acquire(owner)
    first, _ = _publish("fix-fence-ok", lease_owner_id=owner)

    with pytest.raises(PostgresGoldPublicationError, match="lease is not held"):
        _publish("fix-fence-other", lease_owner_id=f"{owner}-other")
    _expire(owner)
    with pytest.raises(PostgresGoldPublicationError, match="lease is not held"):
        _publish("fix-fence-expired", lease_owner_id=owner)

    _assert_serves(first["candidate_schema"])


def test_expired_lease_cannot_be_renewed_but_can_be_taken_over(owner):
    lease = PostgresWriterLease()
    lease.acquire(owner)
    _expire(owner)

    with pytest.raises(WriterLeaseLostError):
        lease.renew(owner)
    lease.acquire(owner)
    lease.renew(owner)
    assert lease.release(owner) is True


def test_silver_rerun_uses_new_schema_and_cleanup_keeps_published_one():
    service = PostgresSilverPublishService()
    snapshot = str(uuid4())
    published = service.begin_snapshot(snapshot, "run-1")
    _execute(
        *[
            f'CREATE TABLE "{published}"."{table}" (id INTEGER)'
            for table in service.required_tables
        ]
    )
    service.finalize_snapshot(published, snapshot)

    rerun = service.begin_snapshot(snapshot, "run-2")
    assert rerun != published
    assert service.cleanup_snapshot(rerun) is True
    assert service.cleanup_snapshot(published) is False

    loaded = service.load_published_snapshot(snapshot)
    assert loaded["candidate_schema"] == published
    assert set(loaded["silver"]) == set(service.required_tables)
    with pytest.raises(SilverSnapshotUnavailable):
        service.load_published_snapshot(str(uuid4()))
