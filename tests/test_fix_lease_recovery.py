"""Regression tests for fix B3: the writer-lease owner is reported, and snapshot
recovery can reuse it after the failed run released it or after it expired,
while a live lease of another owner still blocks the recovery.

The lease is the in-memory fake from ``tests/conftest.py`` (shared state per
test via the ``writer_lease_state`` fixture). The Gold publish fencing check is
covered in ``test_fix_gold_views.py``; token propagation runner -> job ->
publisher in ``test_fix_gold_standalone.py``.
"""

from __future__ import annotations

import json
import logging

import pytest

from src.app.pipeline_runner import PipelineRunner
from src.app.reporter import PipelineReporter
from src.shared.ingestion.postgres_writer_lease import WriterLeaseError


SNAPSHOT = "snap-recover-1"


class _Health:
    def check_all(self):
        return {"status": "ok"}


class _Bootstrap:
    def run(self):
        return {"status": "ok"}


class _Stage:
    """Bronze->Silver stage fake: first call can fail, records its arguments."""

    def __init__(self, statuses=("SUCCESS",)):
        self.statuses = list(statuses)
        self.calls = []

    def run(
        self,
        mode="full",
        stage=None,
        recovery_snapshot=None,
        recovery_snapshot_id=None,
        lease_owner_id=None,
        pipeline_run_id=None,
        lease_guard=None,
    ):
        self.calls.append(
            {
                "stage": stage,
                "recovery_snapshot_id": recovery_snapshot_id,
                "lease_owner_id": lease_owner_id,
            }
        )
        if lease_guard is not None:
            lease_guard()
        status = self.statuses.pop(0) if self.statuses else "SUCCESS"
        silver = {"customer_clean": {"status": status}}
        return {
            "status": status,
            "snapshot_id": recovery_snapshot_id or SNAPSHOT,
            "bronze": {},
            "silver": silver,
        }


def _runner(stage):
    # writer_lease=None -> PostgresWriterLease, patched by conftest to the
    # shared in-memory lease.
    return PipelineRunner(
        health_service=_Health(),
        bootstrap_job=_Bootstrap(),
        bronze_to_silver_pipeline=stage,
    )


def _events(caplog, name):
    found = []
    for record in caplog.records:
        try:
            payload = json.loads(record.getMessage())
        except ValueError:
            continue
        if payload.get("event") == name:
            found.append(payload)
    return found


# --- owner is reported -------------------------------------------------------


def test_failed_run_reports_lease_owner_and_releases_lease(writer_lease_state, caplog):
    stage = _Stage(statuses=("FAILED",))

    with caplog.at_level(logging.INFO):
        result = _runner(stage).run(stage="full")

    assert result["status"] == "FAILED"
    owner = result["lease_owner_id"]
    assert owner
    assert writer_lease_state.owner is None
    events = _events(caplog, "pipeline.lease")
    assert events and events[-1]["lease_owner_id"] == owner


def test_lock_failure_result_reports_the_owner_that_was_refused(writer_lease_state):
    writer_lease_state.owner = "other-writer"
    stage = _Stage()

    result = _runner(stage).run(stage="full")

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "lock"
    assert result["lease_owner_id"]
    assert result["lease_owner_id"] != "other-writer"
    assert writer_lease_state.owner == "other-writer"
    assert stage.calls == []


def test_json_report_contains_lease_owner_id(writer_lease_state):
    result = _runner(_Stage(statuses=("FAILED",))).run(stage="full")

    rendered = json.loads(PipelineReporter.render(result, "json"))

    assert rendered["lease_owner_id"] == result["lease_owner_id"]


# --- recovery paths ------------------------------------------------------------


def test_recovery_after_failed_run_reuses_reported_owner(writer_lease_state, caplog):
    failed = _runner(_Stage(statuses=("FAILED",))).run(stage="full")
    owner = failed["lease_owner_id"]
    stage = _Stage()

    with caplog.at_level(logging.INFO):
        result = _runner(stage).run(
            stage="silver", recovery_snapshot_id=SNAPSHOT, lease_owner_id=owner
        )

    assert result["status"] == "SUCCESS", result["error"]
    assert result["lease_owner_id"] == owner
    assert stage.calls[0]["lease_owner_id"] == owner
    assert stage.calls[0]["recovery_snapshot_id"] == SNAPSHOT
    assert [e["lease_owner_id"] for e in _events(caplog, "lease.taken_over")] == [owner]
    assert writer_lease_state.owner is None


def test_recovery_takes_over_expired_lease_of_another_owner(writer_lease_state):
    writer_lease_state.owner = "crashed-writer"
    writer_lease_state.expire()

    result = _runner(_Stage()).run(
        stage="silver", recovery_snapshot_id=SNAPSHOT, lease_owner_id="owner-a"
    )

    assert result["status"] == "SUCCESS", result["error"]
    assert writer_lease_state.owner is None


def test_recovery_with_own_expired_lease_succeeds(writer_lease_state):
    writer_lease_state.owner = "owner-a"
    writer_lease_state.expire()

    result = _runner(_Stage()).run(
        stage="silver", recovery_snapshot_id=SNAPSHOT, lease_owner_id="owner-a"
    )

    assert result["status"] == "SUCCESS", result["error"]
    assert result["lease_owner_id"] == "owner-a"


def test_recovery_with_own_expired_lease_releases_it_at_the_end(writer_lease_state):
    writer_lease_state.owner = "owner-a"
    writer_lease_state.expire()

    _runner(_Stage()).run(
        stage="silver", recovery_snapshot_id=SNAPSHOT, lease_owner_id="owner-a"
    )

    assert writer_lease_state.owner is None


def test_recovery_fails_lock_while_another_owner_is_live(writer_lease_state):
    writer_lease_state.owner = "live-writer"
    stage = _Stage()

    result = _runner(stage).run(
        stage="silver", recovery_snapshot_id=SNAPSHOT, lease_owner_id="owner-a"
    )

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "lock"
    assert result["lease_owner_id"] == "owner-a"
    assert writer_lease_state.owner == "live-writer"
    assert stage.calls == []


def test_recovery_without_owner_is_a_configuration_failure(writer_lease_state):
    stage = _Stage()

    result = _runner(stage).run(stage="silver", recovery_snapshot_id=SNAPSHOT)

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "configuration"
    assert "--lease-owner-id" in result["error"]
    assert result["lease_owner_id"] is None
    assert writer_lease_state.owner is None
    assert stage.calls == []


def test_recovery_with_inline_snapshot_also_requires_owner(writer_lease_state):
    result = _runner(_Stage()).run(
        stage="silver", recovery_snapshot={"snapshot_id": SNAPSHOT}
    )

    assert result["failed_stage"] == "configuration"


# --- external (orchestrator) owner, not a recovery ---------------------------


def test_external_owner_without_lease_is_not_taken_over(writer_lease_state):
    stage = _Stage()

    result = _runner(stage).run(stage="full", lease_owner_id="airflow/run-1")

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "lock"
    assert writer_lease_state.owner is None
    assert stage.calls == []


def test_external_live_owner_is_renewed_and_never_released(writer_lease_state):
    writer_lease_state.owner = "airflow/run-1"

    result = _runner(_Stage()).run(stage="full", lease_owner_id="airflow/run-1")

    assert result["status"] == "SUCCESS", result["error"]
    assert result["lease_owner_id"] == "airflow/run-1"
    assert writer_lease_state.owner == "airflow/run-1"


def test_lease_lost_during_run_fails_and_does_not_report_success(writer_lease_state):
    class _StealingStage(_Stage):
        def run(self, **kwargs):
            writer_lease_state.owner = "thief"
            return super().run(**kwargs)

    # Current behaviour: the runner raises (no structured FAILED result).
    with pytest.raises((WriterLeaseError, RuntimeError), match="writer lease"):
        _runner(_StealingStage()).run(stage="full")

    assert writer_lease_state.owner == "thief"


class _RecordingConnector:
    """Stands in for PostgreSQLConnector; records SQL, never connects."""

    statements: list = []

    def __init__(self, settings=None):
        self.settings = settings

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute_query(self, query, params=None):
        type(self).statements.append(" ".join(query.split()))

        class _Cursor:
            def fetchone(self):
                return None

            def close(self):
                return None

        return _Cursor()


def test_real_lease_renew_does_not_extend_an_expired_lease(monkeypatch):
    import src.shared.ingestion.postgres_writer_lease as lease_module

    _RecordingConnector.statements = []
    monkeypatch.setattr(lease_module, "PostgreSQLConnector", _RecordingConnector)
    lease = lease_module.PostgresWriterLease(
        settings=type(
            "S",
            (),
            {
                "pipeline_writer_lease_ttl_seconds": 900,
                "pipeline_writer_lease_heartbeat_seconds": 60,
            },
        )()
    )

    with pytest.raises(lease_module.WriterLeaseLostError):
        lease.renew("owner-a")

    (statement,) = _RecordingConnector.statements
    assert statement.startswith("UPDATE bronze.pipeline_writer_lease")
    assert "AND expires_at > clock_timestamp()" in statement


class _FlakyLease:
    """Renew follows a script: None succeeds, an exception is raised."""

    settings = type(
        "S",
        (),
        {
            "pipeline_writer_lease_ttl_seconds": 900,
            "pipeline_writer_lease_heartbeat_seconds": 60,
        },
    )()

    def __init__(self, *outcomes):
        self.outcomes = list(outcomes)

    def renew(self, owner_id):
        outcome = self.outcomes.pop(0)
        if outcome is not None:
            raise outcome


def _heartbeat(lease, now):
    from src.shared.ingestion.postgres_writer_lease import WriterLeaseHeartbeat

    return WriterLeaseHeartbeat(lease, "owner-a", clock=lambda: now[0])


def test_heartbeat_keeps_the_lease_through_a_short_outage():
    now = [0.0]
    heartbeat = _heartbeat(_FlakyLease(ConnectionError("db down"), None), now)

    now[0] = 60
    heartbeat._renew()  # one failed beat, well inside the TTL
    now[0] = 120
    heartbeat.assert_owned()  # the next renew works again


def test_heartbeat_gives_up_when_the_outage_outlasts_the_ttl():
    from src.shared.ingestion.postgres_writer_lease import WriterLeaseLostError

    now = [0.0]
    heartbeat = _heartbeat(_FlakyLease(ConnectionError("db down")), now)

    now[0] = 900
    with pytest.raises(WriterLeaseLostError, match="db down"):
        heartbeat.assert_owned()


def test_heartbeat_stops_at_once_when_another_owner_holds_the_lease():
    from src.shared.ingestion.postgres_writer_lease import WriterLeaseLostError

    lost = WriterLeaseLostError("owned by owner-b")
    heartbeat = _heartbeat(_FlakyLease(lost), [0.0])

    with pytest.raises(WriterLeaseLostError, match="owner-b"):
        heartbeat.assert_owned()
    with pytest.raises(WriterLeaseLostError):
        heartbeat.assert_owned()  # stays lost; no second renew is tried
