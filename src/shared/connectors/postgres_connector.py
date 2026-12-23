from contextlib import contextmanager
import logging
from typing import Any, Iterator, Optional

import psycopg2

from src.core.settings import Settings, get_settings
from src.shared.connectors.base_connector import BaseConnector
from src.shared.observability.structured_logging import emit_event

logger = logging.getLogger(__name__)

# Idle connections by target while ``reuse_connections`` is active, else None.
_idle: dict[tuple, list[Any]] | None = None


@contextmanager
def reuse_connections() -> Iterator[None]:
    """Keep disconnected connections open for the next connect in this block.

    Each connector still has a connection of its own while it is in use, so the
    lease heartbeat thread never shares a transaction with the loader."""
    global _idle
    if _idle is not None:  # already active: the outer block closes them
        yield
        return
    _idle = {}
    try:
        yield
    finally:
        connections = [conn for group in _idle.values() for conn in group]
        _idle = None
        for conn in connections:
            conn.close()


class PostgreSQLConnector(BaseConnector):
    """PostgreSQL connection handler for the analytics warehouse."""

    def __init__(self, settings: Optional[Settings] = None):
        super().__init__()
        resolved_settings = settings or get_settings()
        self.host = resolved_settings.postgres_host
        self.port = resolved_settings.postgres_port
        self.database = resolved_settings.postgres_database
        self.username = resolved_settings.postgres_username
        self.password = resolved_settings.postgres_password.get_secret_value()

    def _target(self) -> tuple:
        return (self.host, self.port, self.database, self.username)

    def _take_idle(self) -> Any | None:
        """Return a live idle connection with default session settings."""
        group = _idle.get(self._target(), []) if _idle is not None else []
        while True:
            try:
                connection = group.pop()
            except IndexError:  # empty, or the heartbeat thread took the last one
                return None
            try:
                connection.reset()  # drops SET values; fails if the server is gone
                return connection
            except psycopg2.Error:
                connection.close()

    def connect(self) -> bool:
        self.connection = self._take_idle()
        if self.connection is not None:
            return True
        try:
            self.connection = psycopg2.connect(
                host=self.host,
                port=self.port,
                database=self.database,
                user=self.username,
                password=self.password,
            )
            emit_event(
                logger,
                logging.INFO,
                "adapter.connected",
                adapter="postgresql",
                operation="connect",
                status="SUCCESS",
            )
            return True
        except Exception as exc:  # pragma: no cover - logging branch
            emit_event(
                logger,
                logging.ERROR,
                "adapter.failed",
                adapter="postgresql",
                operation="connect",
                status="FAILED",
                error_type=type(exc).__name__,
            )
            self.connection = None
            raise

    def disconnect(self):
        if self.connection is not None:
            if not getattr(self.connection, "closed", False):
                try:
                    self.connection.rollback()
                    if _idle is not None:
                        _idle.setdefault(self._target(), []).append(self.connection)
                        self.connection = None
                        return
                except Exception:  # pragma: no cover - defensive cleanup
                    emit_event(
                        logger,
                        logging.WARNING,
                        "adapter.failed",
                        adapter="postgresql",
                        operation="rollback_on_disconnect",
                        status="FAILED",
                        error_type="RollbackError",
                    )
            self.connection.close()
            self.connection = None
            emit_event(
                logger,
                logging.INFO,
                "adapter.disconnected",
                adapter="postgresql",
                operation="disconnect",
                status="SUCCESS",
            )

    def execute_query(self, query: str, params: Optional[tuple] = None):
        if not self.connection:
            raise RuntimeError("Not connected to PostgreSQL")
        cursor = self.connection.cursor()
        cursor.execute(query, params)
        self.connection.commit()
        return cursor

    def fetch_results(self, query: str, params: Optional[tuple] = None):
        cursor = self.execute_query(query, params)
        try:
            return cursor.fetchall()
        finally:
            cursor.close()
