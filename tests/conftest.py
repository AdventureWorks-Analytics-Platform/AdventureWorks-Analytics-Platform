"""Shared pytest fixtures.

Unit tests must never reach a real PostgreSQL instance. ``PipelineRunner``
creates a ``PostgresWriterLease`` by default, so any unit test that builds a
runner (directly or through ``App``) would otherwise acquire a real lease in
whatever database the local environment points at. Integration tests keep the
real lease.

The in-memory lease mirrors the PostgreSQL semantics: one global holder,
``acquire`` only succeeds when the lease is free, expired or already held by
the same owner, ``renew`` fails once the lease was released, taken over or has expired, and
``release`` of someone else's lease fails. All runners in one test share the
same state, so a recovery run sees what the failed run left behind.
"""

import pytest

import src.app.pipeline_runner as pipeline_runner_module
from src.shared.ingestion.postgres_writer_lease import (
    WriterLeaseConflictError,
    WriterLeaseLostError,
)


class InMemoryLeaseState:
    def __init__(self):
        self.owner: str | None = None
        self.expired = False

    def expire(self) -> None:
        """Simulate the TTL passing without a heartbeat."""
        self.expired = True


class _InMemoryHeartbeat:
    def __init__(self, lease, owner_id):
        self.lease = lease
        self.owner_id = owner_id

    def start(self):
        return None

    def assert_owned(self):
        self.lease.renew(self.owner_id)

    def stop(self):
        return None


class InMemoryWriterLease:
    def __init__(self, settings=None, state: InMemoryLeaseState | None = None):
        self.settings = settings
        self.state = state or InMemoryLeaseState()

    def acquire(self, owner_id, pipeline_run_id=None):
        state = self.state
        if state.owner not in (None, owner_id) and not state.expired:
            raise WriterLeaseConflictError(
                f"global pipeline writer lease is held by {state.owner!r}"
            )
        state.owner = owner_id
        state.expired = False

    def renew(self, owner_id, pipeline_run_id=None):
        # Like PostgresWriterLease.renew: an expired lease is lost, even for
        # the same owner; it must be taken over with acquire().
        if self.state.owner != owner_id or self.state.expired:
            raise WriterLeaseLostError(
                f"pipeline writer lease is no longer owned by {owner_id!r}"
            )
        self.state.expired = False

    def release(self, owner_id):
        if self.state.owner == owner_id:
            self.state.owner = None
            self.state.expired = False
            return True
        if self.state.owner is None:
            return False
        raise WriterLeaseLostError(
            f"cannot release pipeline writer lease owned by {self.state.owner!r}"
        )

    def start_heartbeat(self, owner_id):
        return _InMemoryHeartbeat(self, owner_id)


@pytest.fixture
def writer_lease_state():
    """Shared in-memory lease state for the current unit test."""
    return InMemoryLeaseState()


@pytest.fixture(autouse=True)
def _isolate_writer_lease_in_unit_tests(request, monkeypatch, writer_lease_state):
    if request.node.get_closest_marker("integration") is not None:
        return
    monkeypatch.setattr(
        pipeline_runner_module,
        "PostgresWriterLease",
        lambda settings=None: InMemoryWriterLease(settings, state=writer_lease_state),
    )
