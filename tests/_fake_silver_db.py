"""In-memory, transactional fake of the PostgreSQL objects used by
``PostgresSilverPublishService`` (candidate schemas + Silver pointer).

Shared by the fix regression tests (not collected by pytest itself). Every
connection works on a copy of the committed state; only ``commit()`` makes
changes visible. Install it with ``FakeSilverDatabase.install(monkeypatch)``.
"""

from __future__ import annotations

import copy
from types import SimpleNamespace

from psycopg2 import sql as pg_sql

import src.shared.ingestion.postgres_publish_service as publish_module


def render(query) -> str:
    if isinstance(query, pg_sql.Composed):
        return "".join(render(part) for part in query.seq)
    if isinstance(query, pg_sql.SQL):
        return query.string
    if isinstance(query, pg_sql.Identifier):
        return ".".join(f'"{name}"' for name in query.strings)
    return " ".join(str(query).split())


class FakeSilverDatabase:
    def __init__(self):
        self.state = {
            "pointer": None,  # {"candidate_schema", "source_snapshot_id", ...}
            "pointer_table": False,
            "schemas": {},  # schema -> set(tables)
        }
        self.statements: list[str] = []
        self.commits = 0
        self.rollbacks = 0

    def install(self, monkeypatch):
        database = self

        class _Connector:
            def __init__(self, settings=None):
                self.settings = settings

            def __enter__(self):
                return SimpleNamespace(connection=_Connection(database))

            def __exit__(self, *exc):
                return False

        monkeypatch.setattr(publish_module, "PostgreSQLConnector", _Connector)
        return self

    # arrange helpers
    def publish_pointer(self, schema, snapshot, tables=None):
        self.state["pointer_table"] = True
        self.state["pointer"] = {
            "candidate_schema": schema,
            "source_snapshot_id": snapshot,
            "published_at": "2026-12-20T00:00:00+00:00",
        }
        self.state["schemas"][schema] = set(
            tables
            if tables is not None
            else publish_module.PostgresSilverPublishService.required_tables
        )


class _Connection:
    def __init__(self, database):
        self.database = database
        self.working = copy.deepcopy(database.state)

    def cursor(self):
        return _Cursor(self)

    def commit(self):
        self.database.state = copy.deepcopy(self.working)
        self.database.commits += 1

    def rollback(self):
        self.working = copy.deepcopy(self.database.state)
        self.database.rollbacks += 1


class _Cursor:
    def __init__(self, connection):
        self.connection = connection
        self._rows: list = []

    def close(self):
        return None

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def execute(self, query, params=None):
        text = render(query)
        self.connection.database.statements.append(text)
        state = self.connection.working
        self._rows = []
        if text.startswith("SELECT to_regclass('silver.silver_current_pointer')"):
            self._rows = [
                ("silver.silver_current_pointer" if state["pointer_table"] else None,)
            ]
            return
        if text.startswith("SELECT candidate_schema, source_snapshot_id, published_at"):
            pointer = state["pointer"]
            if pointer:
                self._rows = [
                    (
                        pointer["candidate_schema"],
                        pointer["source_snapshot_id"],
                        pointer["published_at"],
                    )
                ]
            return
        if text.startswith(
            "SELECT candidate_schema FROM silver.silver_current_pointer"
        ):
            if state["pointer"]:
                self._rows = [(state["pointer"]["candidate_schema"],)]
            return
        if text.startswith("CREATE SCHEMA IF NOT EXISTS"):
            name = text.split('"')[1]
            state["schemas"].setdefault(name, set())
            return
        if text.startswith("DROP SCHEMA IF EXISTS"):
            name = text.split('"')[1]
            state["schemas"].pop(name, None)
            return
        if "information_schema.tables" in text:
            self._rows = [
                (table,) for table in sorted(state["schemas"].get(params[0], ()))
            ]
            return
        if text.startswith("CREATE TABLE IF NOT EXISTS silver.silver_current_pointer"):
            state["pointer_table"] = True
            return
        if text.startswith("INSERT INTO silver.silver_current_pointer"):
            schema, snapshot = params
            state["pointer"] = {
                "candidate_schema": schema,
                "source_snapshot_id": snapshot,
                "published_at": "now",
            }
            return
        raise AssertionError(f"unexpected SQL in fake: {text}")
