from __future__ import annotations

from threading import Event, Thread
from time import monotonic

from src.core.settings import Settings, get_settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector
from src.shared.ingestion.postgres_ingestion_schema import WRITER_LEASE_TABLE_DDL


class WriterLeaseError(RuntimeError):
    """Base error for pipeline writer lease failures."""

    retryable = False


class WriterLeaseConflictError(WriterLeaseError):
    """Raised when another active owner holds the global writer lease."""


class WriterLeaseLostError(WriterLeaseError):
    """Raised when this process no longer owns the global writer lease."""


class PostgresWriterLease:
    """Coordinate all pipeline writers through one durable PostgreSQL lease."""

    lease_name = "global"

    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    def acquire(self, owner_id: str, pipeline_run_id: str | None = None) -> None:
        self._validate_owner_id(owner_id)
        with PostgreSQLConnector(settings=self.settings) as connection:
            # The lease is taken before bootstrap, so a new database has no table yet.
            connection.execute_query("CREATE SCHEMA IF NOT EXISTS bronze")
            connection.execute_query(WRITER_LEASE_TABLE_DDL)
            cursor = connection.execute_query(
                """
                INSERT INTO bronze.pipeline_writer_lease
                    (lease_name, owner_id, pipeline_run_id, acquired_at,
                     heartbeat_at, expires_at)
                VALUES (
                    %s, %s, %s, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP + (%s * INTERVAL '1 second')
                )
                ON CONFLICT (lease_name) DO UPDATE SET
                    owner_id = EXCLUDED.owner_id,
                    pipeline_run_id = EXCLUDED.pipeline_run_id,
                    acquired_at = CASE
                        WHEN bronze.pipeline_writer_lease.owner_id = EXCLUDED.owner_id
                        THEN bronze.pipeline_writer_lease.acquired_at
                        ELSE CURRENT_TIMESTAMP
                    END,
                    heartbeat_at = CURRENT_TIMESTAMP,
                    expires_at = EXCLUDED.expires_at
                WHERE bronze.pipeline_writer_lease.owner_id = EXCLUDED.owner_id
                   OR bronze.pipeline_writer_lease.expires_at <= CURRENT_TIMESTAMP
                RETURNING owner_id
                """,
                (
                    self.lease_name,
                    owner_id,
                    pipeline_run_id,
                    self.settings.pipeline_writer_lease_ttl_seconds,
                ),
            )
            acquired = cursor.fetchone()
            cursor.close()
            if acquired is not None:
                return
            cursor = connection.execute_query(
                """
                SELECT owner_id, expires_at
                FROM bronze.pipeline_writer_lease
                WHERE lease_name = %s
                """,
                (self.lease_name,),
            )
            current_lease = cursor.fetchone()
            cursor.close()
        if current_lease is None:
            raise WriterLeaseError("global writer lease could not be acquired")
        raise WriterLeaseConflictError(
            "global pipeline writer lease is held by "
            f"{current_lease[0]!r} until {current_lease[1]}"
        )

    def renew(self, owner_id: str, pipeline_run_id: str | None = None) -> None:
        """Extend a live lease. An expired lease is lost, even for the same
        owner: it must be taken over with ``acquire`` instead."""
        self._validate_owner_id(owner_id)
        with PostgreSQLConnector(settings=self.settings) as connection:
            cursor = connection.execute_query(
                """
                UPDATE bronze.pipeline_writer_lease
                SET pipeline_run_id = COALESCE(%s, pipeline_run_id),
                    heartbeat_at = CURRENT_TIMESTAMP,
                    expires_at = CURRENT_TIMESTAMP + (%s * INTERVAL '1 second')
                WHERE lease_name = %s AND owner_id = %s
                  AND expires_at > clock_timestamp()
                RETURNING owner_id
                """,
                (
                    pipeline_run_id,
                    self.settings.pipeline_writer_lease_ttl_seconds,
                    self.lease_name,
                    owner_id,
                ),
            )
            renewed = cursor.fetchone()
            cursor.close()
        if renewed is None:
            raise WriterLeaseLostError(
                f"pipeline writer lease is no longer owned by {owner_id!r}"
            )

    def release(self, owner_id: str) -> bool:
        self._validate_owner_id(owner_id)
        with PostgreSQLConnector(settings=self.settings) as connection:
            cursor = connection.execute_query(
                """
                DELETE FROM bronze.pipeline_writer_lease
                WHERE lease_name = %s AND owner_id = %s
                RETURNING owner_id
                """,
                (self.lease_name, owner_id),
            )
            released = cursor.fetchone()
            cursor.close()
            if released is not None:
                return True
            cursor = connection.execute_query(
                """
                SELECT owner_id
                FROM bronze.pipeline_writer_lease
                WHERE lease_name = %s
                """,
                (self.lease_name,),
            )
            current_owner = cursor.fetchone()
            cursor.close()
        if current_owner is not None:
            raise WriterLeaseLostError(
                f"cannot release pipeline writer lease owned by {current_owner[0]!r}"
            )
        return False

    def start_heartbeat(self, owner_id: str) -> "WriterLeaseHeartbeat":
        return WriterLeaseHeartbeat(self, owner_id)

    @staticmethod
    def _validate_owner_id(owner_id: str) -> None:
        if not owner_id or not owner_id.strip():
            raise ValueError("pipeline writer lease owner_id cannot be empty")
        if len(owner_id) > 255:
            raise ValueError("pipeline writer lease owner_id cannot exceed 255 chars")


class WriterLeaseHeartbeat:
    """Renews the lease in the background.

    A failed renew is a lost lease only when another owner holds it, or when
    no renew has succeeded for a whole TTL (the lease may have expired). Any
    other error, such as a dropped connection, is retried on the next beat.
    """

    def __init__(self, lease: PostgresWriterLease, owner_id: str, clock=monotonic):
        self.lease = lease
        self.owner_id = owner_id
        self.interval_seconds = lease.settings.pipeline_writer_lease_heartbeat_seconds
        self.ttl_seconds = lease.settings.pipeline_writer_lease_ttl_seconds
        self._clock = clock
        self._last_renewed = clock()  # the lease was just acquired
        self._stop_event = Event()
        self._thread: Thread | None = None
        self._failure: Exception | None = None

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("writer lease heartbeat has already started")
        self._thread = Thread(
            target=self._run, name="pipeline-writer-lease", daemon=True
        )
        self._thread.start()

    def assert_owned(self) -> None:
        if self._failure is None:
            self._renew()
        if self._failure is not None:
            raise WriterLeaseLostError(
                f"pipeline writer lease heartbeat failed: {self._failure}"
            ) from self._failure

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join()

    def _renew(self) -> None:
        try:
            self.lease.renew(self.owner_id)
        except WriterLeaseLostError as exc:
            self._failure = exc
        except Exception as exc:
            if self._clock() - self._last_renewed >= self.ttl_seconds:
                self._failure = exc
        else:
            self._last_renewed = self._clock()

    def _run(self) -> None:
        while not self._stop_event.wait(self.interval_seconds):
            self._renew()
            if self._failure is not None:
                return
