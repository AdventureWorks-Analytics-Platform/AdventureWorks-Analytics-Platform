"""Regression tests for fix B1/H2 (Gold consumption views) and the Gold half of
B3 (publish fencing on the writer lease).

The PostgreSQL publish service is exercised against an in-memory, transactional
fake database: every connection works on a copy of the committed state and only
``commit()`` makes it visible, so "rollback leaves the old version serving" is
checked on real state, not on call order alone. No real database is used.
"""

from __future__ import annotations

import copy
import re
from types import SimpleNamespace

import pytest

from src.shared.ingestion.postgres_gold_publish_service import (
    LEGACY_TABLE_SUFFIX,
    PostgresGoldPublicationError,
    PostgresGoldPublishService,
)


GOLD_TABLES = sorted(PostgresGoldPublishService.required_tables)
BASE_COLUMNS = ["id", "value"]


def _normalize(query) -> str:
    return " ".join(str(query).split())


class FakeGoldDatabase:
    """Committed state of the parts of PostgreSQL the Gold publish touches."""

    def __init__(self):
        self.state = {
            "pointer": None,
            "audit": [],
            # relations in schema "gold": name -> {"kind": "r"|"v"|"m", ...}
            "gold": {},
            # versioned candidate schemas: schema -> {table: [columns]}
            "schemas": {},
            "lease": None,  # {"owner": str, "expired": bool}
        }
        self.statements: list[str] = []
        self.commits = 0
        self.rollbacks = 0
        self.fail_on: str | None = None

    # -- helpers to arrange state -------------------------------------------
    def add_candidate(self, schema, columns=None, tables=GOLD_TABLES):
        self.state["schemas"][schema] = {
            table: list(columns or BASE_COLUMNS) for table in tables
        }

    def add_legacy_base_tables(self, tables=GOLD_TABLES):
        for table in tables:
            self.state["gold"][table] = {"kind": "r", "rows": [("legacy", table)]}

    def view_target(self, table):
        relation = self.state["gold"].get(table)
        if relation is None or relation["kind"] != "v":
            return None
        return relation["source_schema"]

    def connector_factory(self, settings=None):
        return _FakeConnector(self)


class _FakeConnector:
    def __init__(self, database):
        self.database = database

    def __enter__(self):
        return SimpleNamespace(connection=_FakeConnection(self.database))

    def __exit__(self, *exc):
        return False


class _FakeConnection:
    def __init__(self, database):
        self.database = database
        self.working = copy.deepcopy(database.state)

    def cursor(self):
        return _FakeCursor(self)

    def commit(self):
        self.database.state = copy.deepcopy(self.working)
        self.database.commits += 1

    def rollback(self):
        self.working = copy.deepcopy(self.database.state)
        self.database.rollbacks += 1


class _FakeCursor:
    VIEW = re.compile(r'CREATE VIEW gold\."(\w+)" AS SELECT \* FROM "(\w+)"\."(\w+)"')
    DROP_VIEW = re.compile(r'DROP VIEW IF EXISTS gold\."(\w+)"$')
    GRANT = re.compile(r'GRANT SELECT ON gold\."(\w+)" TO "(\w+)"$')
    RENAME = re.compile(r'ALTER TABLE gold\."(\w+)" RENAME TO "(\w+)"')

    def __init__(self, connection):
        self.connection = connection
        self._rows: list = []

    @property
    def state(self):
        return self.connection.working

    def close(self):
        return None

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def execute(self, query, params=None):
        sql = _normalize(query)
        database = self.connection.database
        database.statements.append(sql)
        if database.fail_on and database.fail_on in sql:
            raise RuntimeError(f"injected failure on: {database.fail_on}")
        state = self.state
        self._rows = []
        if "pg_advisory_xact_lock" in sql:
            return
        if sql.startswith("SET LOCAL lock_timeout"):
            return
        if "FROM bronze.pipeline_writer_lease" in sql:
            _, owner = params
            lease = state["lease"]
            if lease and lease["owner"] == owner and not lease["expired"]:
                self._rows = [(owner,)]
            return
        if sql.startswith("CREATE TABLE IF NOT EXISTS gold."):
            return
        if "FROM gold.gold_current_pointer" in sql:
            pointer = state["pointer"]
            if pointer is not None:
                self._rows = [
                    (
                        pointer["gold_version"],
                        pointer["candidate_schema"],
                        pointer["source_snapshot_id"],
                        pointer["gold_run_id"],
                        pointer["previous_version"],
                    )
                ]
            return
        if "FROM gold.gold_publication_audit" in sql:
            for row in state["audit"]:
                if row["gold_run_id"] == params[0]:
                    self._rows = [
                        (
                            row["gold_version"],
                            row["candidate_schema"],
                            row["source_snapshot_id"],
                            row["previous_version"],
                            row["audit_id"],
                        )
                    ]
                    break
            return
        if "information_schema.tables" in sql:
            tables = state["schemas"].get(params[0], {})
            self._rows = [(name,) for name in sorted(tables)]
            return
        if sql.startswith("INSERT INTO gold.gold_current_pointer"):
            gold_version, schema, snapshot, run_id, previous, _ = params
            state["pointer"] = {
                "gold_version": gold_version,
                "candidate_schema": schema,
                "source_snapshot_id": snapshot,
                "gold_run_id": run_id,
                "previous_version": previous,
            }
            return
        if "pg_catalog.pg_class" in sql:
            relation = state["gold"].get(params[0])
            if relation is not None:
                self._rows = [(relation["kind"],)]
            return
        if sql.startswith("SELECT to_regclass"):
            schema, name = params[0].split(".", 1)
            assert schema == "gold"
            self._rows = [(params[0] if name in state["gold"] else None,)]
            return
        match = self.RENAME.search(sql)
        if match:
            old, new = match.groups()
            if new in state["gold"]:
                raise RuntimeError(f'relation "{new}" already exists')
            state["gold"][new] = state["gold"].pop(old)
            return
        match = self.DROP_VIEW.search(sql)
        if match:
            (view,) = match.groups()
            existing = state["gold"].get(view)
            if existing is not None:
                if existing["kind"] != "v":
                    raise RuntimeError(f'"{view}" is not a view')
                del state["gold"][view]
            return
        match = self.GRANT.search(sql)
        if match:
            view, role = match.groups()
            state["gold"][view].setdefault("grants", []).append(role)
            return
        match = self.VIEW.search(sql)
        if match:
            view, source_schema, source_table = match.groups()
            columns = state["schemas"][source_schema][source_table]
            if view in state["gold"]:
                # PostgreSQL: plain CREATE VIEW fails if the name is taken.
                raise RuntimeError(f'relation "{view}" already exists')
            state["gold"][view] = {
                "kind": "v",
                "source_schema": source_schema,
                "columns": list(columns),
            }
            return
        if sql.startswith("INSERT INTO gold.gold_publication_audit"):
            audit_id = len(state["audit"]) + 1
            state["audit"].append(
                {
                    "audit_id": audit_id,
                    "gold_run_id": params[0],
                    "gold_version": params[1],
                    "candidate_schema": params[2],
                    "source_snapshot_id": params[3],
                    "previous_version": params[4],
                }
            )
            self._rows = [(audit_id,)]
            return
        raise AssertionError(f"unexpected SQL in fake: {sql}")


def _service(database):
    return PostgresGoldPublishService(
        settings=SimpleNamespace(), connector_factory=database.connector_factory
    )


def _publish(service, version, snapshot="snap-1", run_id=None, **kwargs):
    candidate = {
        "candidate_schema": f"gold_{version}",
        "gold_version": version,
        "source_snapshot_id": snapshot,
    }
    return service.publish(
        candidate,
        gold_run_id=run_id or f"run-{version}",
        source_snapshot_id=snapshot,
        **kwargs,
    )


# --- B1: views follow the pointer ----------------------------------------


def test_first_publish_creates_gold_views_pointing_at_published_version():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001")

    result = _publish(_service(database), "v001")

    assert result["published"] is True
    assert database.state["pointer"]["candidate_schema"] == "gold_v001"
    for table in GOLD_TABLES:
        assert database.view_target(table) == "gold_v001", table


def test_first_publish_renames_legacy_base_tables_and_keeps_their_data():
    database = FakeGoldDatabase()
    database.add_legacy_base_tables()
    database.add_candidate("gold_v001")

    _publish(_service(database), "v001")

    for table in GOLD_TABLES:
        legacy = database.state["gold"][f"{table}{LEGACY_TABLE_SUFFIX}"]
        assert legacy["kind"] == "r"
        assert legacy["rows"] == [("legacy", table)]
        assert database.view_target(table) == "gold_v001"


def test_second_publish_only_replaces_views_and_never_renames_again():
    database = FakeGoldDatabase()
    database.add_legacy_base_tables()
    database.add_candidate("gold_v001")
    database.add_candidate("gold_v002")
    service = _publish_service = _service(database)
    _publish(_publish_service, "v001")
    database.statements.clear()

    result = _publish(service, "v002", run_id="run-v002")

    assert not any(sql.startswith("ALTER TABLE") for sql in database.statements)
    assert result["previous_version"] == "v001"
    assert database.state["pointer"]["candidate_schema"] == "gold_v002"
    for table in GOLD_TABLES:
        assert database.view_target(table) == "gold_v002"
        assert f"{table}{LEGACY_TABLE_SUFFIX}" in database.state["gold"]


def test_views_are_refreshed_inside_the_pointer_transaction_before_commit():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001")

    _publish(_service(database), "v001")

    statements = database.statements
    pointer_index = next(
        i
        for i, sql in enumerate(statements)
        if sql.startswith("INSERT INTO gold.gold_current_pointer")
    )
    view_indexes = [
        i
        for i, sql in enumerate(statements)
        if sql.startswith("CREATE VIEW gold.")
    ]
    assert len(view_indexes) == len(GOLD_TABLES)
    assert min(view_indexes) > pointer_index
    assert database.commits == 1


def test_failure_before_commit_leaves_pointer_and_views_on_previous_version():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001")
    database.add_candidate("gold_v002")
    service = _service(database)
    _publish(service, "v001")
    database.fail_on = "INSERT INTO gold.gold_publication_audit"

    with pytest.raises(PostgresGoldPublicationError):
        _publish(service, "v002")

    assert database.rollbacks >= 1
    assert database.state["pointer"]["gold_version"] == "v001"
    for table in GOLD_TABLES:
        assert database.view_target(table) == "gold_v001"


def test_failed_first_publish_rolls_back_legacy_rename():
    database = FakeGoldDatabase()
    database.add_legacy_base_tables()
    database.add_candidate("gold_v001")
    database.fail_on = "INSERT INTO gold.gold_publication_audit"

    with pytest.raises(PostgresGoldPublicationError):
        _publish(_service(database), "v001")

    assert database.state["pointer"] is None
    for table in GOLD_TABLES:
        assert database.state["gold"][table]["kind"] == "r"
        assert f"{table}{LEGACY_TABLE_SUFFIX}" not in database.state["gold"]


def test_column_change_between_versions_publishes_by_dropping_and_recreating_views():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001", columns=["id", "value", "extra"])
    database.add_candidate("gold_v002", columns=["value", "id"])
    service = _service(database)
    _publish(service, "v001")
    database.statements.clear()

    _publish(service, "v002", run_id="run-v002")

    assert database.state["pointer"]["gold_version"] == "v002"
    for table in GOLD_TABLES:
        assert database.view_target(table) == "gold_v002"
        assert database.state["gold"][table]["columns"] == ["value", "id"]
    drops = [s for s in database.statements if s.startswith("DROP VIEW IF EXISTS")]
    assert len(drops) == len(GOLD_TABLES)
    assert not any("CASCADE" in s for s in drops)
    assert not any("CREATE OR REPLACE VIEW" in s for s in database.statements)


def test_failure_after_view_drop_rolls_back_to_previous_views():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001", columns=["id", "value", "extra"])
    database.add_candidate("gold_v002", columns=["id"])
    service = _service(database)
    _publish(service, "v001")
    database.fail_on = 'CREATE VIEW gold."fact_sales"'

    with pytest.raises(PostgresGoldPublicationError):
        _publish(service, "v002", run_id="run-v002")

    assert database.state["pointer"]["gold_version"] == "v001"
    for table in GOLD_TABLES:
        assert database.view_target(table) == "gold_v001"
        assert database.state["gold"][table]["columns"] == ["id", "value", "extra"]


def test_lock_timeout_is_set_locally_before_any_gold_ddl():
    database = FakeGoldDatabase()
    database.add_legacy_base_tables()
    database.add_candidate("gold_v001")

    _publish(_service(database), "v001")

    statements = database.statements
    timeout_index = next(
        i for i, s in enumerate(statements) if s.startswith("SET LOCAL lock_timeout")
    )
    assert statements[timeout_index] == "SET LOCAL lock_timeout = '30000ms'"
    first_ddl = min(
        i
        for i, s in enumerate(statements)
        if s.startswith(("ALTER TABLE", "DROP VIEW", "CREATE VIEW"))
    )
    assert timeout_index < first_ddl


def test_lock_timeout_comes_from_settings():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001")
    service = PostgresGoldPublishService(
        settings=SimpleNamespace(gold_publish_lock_timeout_seconds=5),
        connector_factory=database.connector_factory,
    )

    _publish(service, "v001")

    assert "SET LOCAL lock_timeout = '5000ms'" in database.statements


def test_views_get_no_grants_unless_a_read_role_is_configured():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001")

    _publish(_service(database), "v001")

    assert not any(s.startswith("GRANT") for s in database.statements)


def test_configured_read_role_gets_select_on_every_new_view():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001")
    database.add_candidate("gold_v002")
    service = PostgresGoldPublishService(
        settings=SimpleNamespace(gold_consumer_read_role="bi_reader"),
        connector_factory=database.connector_factory,
    )
    _publish(service, "v001")
    _publish(service, "v002", run_id="run-v002")

    for table in GOLD_TABLES:
        assert database.state["gold"][table]["grants"] == ["bi_reader"]


def test_unsafe_read_role_fails_publish_without_changes():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001")
    service = PostgresGoldPublishService(
        settings=SimpleNamespace(gold_consumer_read_role='x"; DROP SCHEMA gold; --'),
        connector_factory=database.connector_factory,
    )

    with pytest.raises(PostgresGoldPublicationError, match="unsafe"):
        _publish(service, "v001")

    assert database.state["pointer"] is None
    assert database.state["gold"] == {}


def test_existing_legacy_backup_blocks_migration_without_any_change():
    database = FakeGoldDatabase()
    database.add_legacy_base_tables()
    database.state["gold"][f"fact_sales{LEGACY_TABLE_SUFFIX}"] = {
        "kind": "r",
        "rows": [("older backup",)],
    }
    database.add_candidate("gold_v001")

    with pytest.raises(PostgresGoldPublicationError, match="already exists"):
        _publish(_service(database), "v001")

    assert database.state["pointer"] is None
    assert database.state["gold"]["fact_sales"]["kind"] == "r"
    assert database.state["gold"][f"fact_sales{LEGACY_TABLE_SUFFIX}"]["rows"] == [
        ("older backup",)
    ]
    # Tables migrated before fact_sales in the same transaction are restored.
    for table in GOLD_TABLES:
        assert database.state["gold"][table]["kind"] == "r"


@pytest.mark.parametrize("kind", ["m", "f", "S"])
def test_unexpected_relation_kind_under_gold_name_fails_publish(kind):
    database = FakeGoldDatabase()
    database.state["gold"]["dim_date"] = {"kind": kind}
    database.add_candidate("gold_v001")

    with pytest.raises(PostgresGoldPublicationError, match="relation kind"):
        _publish(_service(database), "v001")

    assert database.state["pointer"] is None
    assert database.state["gold"]["dim_date"] == {"kind": kind}


def test_incomplete_candidate_never_touches_views():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001")
    database.add_candidate(
        "gold_v002", tables=[t for t in GOLD_TABLES if t != "fact_sales"]
    )
    service = _service(database)
    _publish(service, "v001")
    database.statements.clear()

    with pytest.raises(PostgresGoldPublicationError, match="incomplete"):
        _publish(service, "v002")

    assert not any("CREATE VIEW" in sql for sql in database.statements)
    assert not any("DROP VIEW" in sql for sql in database.statements)
    assert all(database.view_target(t) == "gold_v001" for t in GOLD_TABLES)


# --- B3 (Gold side): fencing token in the publish transaction --------------


def test_publish_with_live_lease_owner_checks_lease_for_share_before_pointer():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001")
    database.state["lease"] = {"owner": "owner-a", "expired": False}

    _publish(_service(database), "v001", lease_owner_id="owner-a")

    statements = database.statements
    lease_index = next(
        i for i, sql in enumerate(statements) if "pipeline_writer_lease" in sql
    )
    pointer_index = next(
        i
        for i, sql in enumerate(statements)
        if sql.startswith("INSERT INTO gold.gold_current_pointer")
    )
    assert "FOR SHARE" in statements[lease_index]
    assert "expires_at > clock_timestamp()" in statements[lease_index]
    assert lease_index < pointer_index
    assert database.state["pointer"]["gold_version"] == "v001"


@pytest.mark.parametrize(
    "lease",
    [
        {"owner": "owner-b", "expired": False},
        {"owner": "owner-a", "expired": True},
        None,
    ],
    ids=["other-owner", "expired", "no-lease"],
)
def test_publish_refuses_when_lease_is_not_held_by_publisher(lease):
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001")
    database.add_candidate("gold_v002")
    service = _service(database)
    _publish(service, "v001")
    database.state["lease"] = lease
    database.statements.clear()

    with pytest.raises(PostgresGoldPublicationError, match="writer lease"):
        _publish(service, "v002", lease_owner_id="owner-a")

    assert database.state["pointer"]["gold_version"] == "v001"
    assert all(database.view_target(t) == "gold_v001" for t in GOLD_TABLES)
    assert not any(
        sql.startswith("INSERT INTO gold.gold_current_pointer")
        for sql in database.statements
    )


def test_publish_without_lease_owner_skips_fencing_for_legacy_callers():
    database = FakeGoldDatabase()
    database.add_candidate("gold_v001")

    _publish(_service(database), "v001")

    assert not any("pipeline_writer_lease" in sql for sql in database.statements)
