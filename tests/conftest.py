"""Shared pytest fixtures.

Unit tests must never reach a real PostgreSQL instance. ``PipelineRunner``
creates a ``PostgresWriterLease`` by default, so any unit test that builds a
runner (directly or through ``App``) would otherwise acquire a real lease in
whatever database the local environment points at. Integration tests keep the
real lease.
"""

import pytest

import src.app.pipeline_runner as pipeline_runner_module


class _InMemoryHeartbeat:
    def start(self):
        return None

    def assert_owned(self):
        return None

    def stop(self):
        return None


class InMemoryWriterLease:
    def __init__(self, settings=None):
        self.settings = settings
        self.owners: set[str] = set()

    def acquire(self, owner_id):
        self.owners.add(owner_id)

    def renew(self, owner_id):
        self.owners.add(owner_id)

    def release(self, owner_id):
        self.owners.discard(owner_id)
        return True

    def start_heartbeat(self, owner_id):
        return _InMemoryHeartbeat()


@pytest.fixture(autouse=True)
def _isolate_writer_lease_in_unit_tests(request, monkeypatch):
    if request.node.get_closest_marker("integration") is not None:
        return
    monkeypatch.setattr(
        pipeline_runner_module, "PostgresWriterLease", InMemoryWriterLease
    )
