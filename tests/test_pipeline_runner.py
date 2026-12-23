import json

import pytest

import src.app.pipeline_runner as pipeline_runner_module
from src.app.pipeline_runner import PipelineRunner
from src.shared.ingestion.postgres_writer_lease import WriterLeaseConflictError


class _FakeHeartbeat:
    def __init__(self, events):
        self.events = events

    def start(self):
        self.events.append("heartbeat_started")

    def assert_owned(self):
        self.events.append("lease_checked")

    def stop(self):
        self.events.append("heartbeat_stopped")


class _FakeWriterLease:
    def __init__(self, settings=None):
        self.events = []

    def acquire(self, owner_id):
        self.events.append(("acquire", owner_id))

    def renew(self, owner_id):
        self.events.append(("renew", owner_id))

    def release(self, owner_id):
        self.events.append(("release", owner_id))
        return True

    def start_heartbeat(self, owner_id):
        self.events.append(("start_heartbeat", owner_id))
        return _FakeHeartbeat(self.events)


@pytest.fixture(autouse=True)
def use_fake_writer_lease(monkeypatch):
    monkeypatch.setattr(pipeline_runner_module, "PostgresWriterLease", _FakeWriterLease)


class _Health:
    def __init__(self, status="ok"):
        self.status = status
        self.called = False

    def check_all(self):
        self.called = True
        return {"status": self.status}


class _Bootstrap:
    def __init__(self, status="ok"):
        self.status = status
        self.called = False

    def run(self):
        self.called = True
        return {"status": self.status}


class _Stage:
    def __init__(self, status="SUCCESS"):
        self.status = status
        self.called = False
        self.pipeline_run_id = None
        self.lease_guard = None

    def run(self, mode="full", pipeline_run_id=None, lease_guard=None):
        self.called = True
        self.pipeline_run_id = pipeline_run_id
        self.lease_guard = lease_guard
        return {"status": self.status, "bronze": {}, "silver": {}}


class _OrderedHealth:
    def __init__(self, events):
        self.events = events

    def check_all(self):
        self.events.append("health")
        return {"status": "ok"}


class _OrderedBootstrap:
    def __init__(self, events):
        self.events = events

    def run(self):
        self.events.append("bootstrap")
        return {"status": "ok"}


class _OrderedPipeline:
    def __init__(self, events, status="SUCCESS"):
        self.events = events
        self.status = status

    def run(self, mode="full"):
        self.events.append("bronze_silver")
        return {
            "status": self.status,
            "snapshot_id": "snapshot-1",
            "bronze": {"customer": {"status": "SUCCESS", "rows_written": 3}},
            "silver": {"customer": {"status": "SUCCESS", "rows_written": 2}},
        }


class _BronzeGateFailurePipeline:
    def run(self, mode="full"):
        return {
            "status": "FAILED",
            "snapshot_id": "snapshot-1",
            "bronze": {"customer": {"status": "SUCCESS", "rows_written": 3}},
            "bronze_gate": {"status": "FAILED", "reason": "missing target"},
            "silver": None,
        }


class _OrderedGold:
    def __init__(self, events, status="SUCCESS"):
        self.events = events
        self.status = status

    def run(self, **kwargs):
        self.events.append("gold")
        return {
            "status": self.status,
            "pipeline_snapshot_id": kwargs["pipeline_snapshot_id"],
            "source_snapshot_id": "snapshot-1",
            "gold_run_id": "gold-run-1",
            "gold_load_id": "gold-load-1",
            "gold_version": "v001",
            "current_pointer": {
                "gold_version": "v001",
                "candidate_schema": "gold_v001",
            },
            "kpi_passed": True,
            "constraints_verified": True,
            "published": True,
            "rows_written": 4,
        }


def test_runner_success_keeps_gold_registered_but_not_requested():
    health = _Health()
    bootstrap = _Bootstrap()
    stage = _Stage()
    runner = PipelineRunner(health, bootstrap, stage)

    result = runner.run()

    assert result["status"] == "SUCCESS"
    assert result["requested_stages"] == ["bronze", "silver"]
    assert result["gold"]["status"] == "NOT_REQUESTED"
    assert result["failed_stage"] is None
    assert result["duration_ms"] >= 0
    assert stage.pipeline_run_id == result["run_id"]
    assert callable(stage.lease_guard)


def test_runner_reuses_external_lease_without_releasing_it():
    writer_lease = _FakeWriterLease()
    runner = PipelineRunner(
        _Health(),
        _Bootstrap(),
        _Stage(),
        writer_lease=writer_lease,
    )

    result = runner.run(lease_owner_id="airflow/dag-run-1")

    assert result["status"] == "SUCCESS"
    assert ("renew", "airflow/dag-run-1") in writer_lease.events
    assert ("acquire", "airflow/dag-run-1") not in writer_lease.events
    assert ("release", "airflow/dag-run-1") not in writer_lease.events


def test_runner_passes_recovery_snapshot_and_lease_owner_to_silver_stage():
    class _RecoveryPipeline:
        def __init__(self):
            self.arguments = None

        def run(
            self,
            mode="full",
            stage="full",
            recovery_snapshot_id=None,
            lease_owner_id=None,
            pipeline_run_id=None,
            lease_guard=None,
        ):
            self.arguments = (
                stage,
                recovery_snapshot_id,
                lease_owner_id,
                callable(lease_guard),
            )
            return {"status": "SUCCESS", "snapshot_id": recovery_snapshot_id}

    pipeline = _RecoveryPipeline()
    result = PipelineRunner(
        _Health(),
        _Bootstrap(),
        pipeline,
    ).run(
        stage="silver",
        recovery_snapshot_id="snapshot-1",
        lease_owner_id="airflow/dag-run-1",
    )

    assert result["status"] == "SUCCESS"
    assert pipeline.arguments == (
        "silver",
        "snapshot-1",
        "airflow/dag-run-1",
        True,
    )


def test_runner_fails_fast_when_writer_lease_conflicts():
    class _ConflictingLease(_FakeWriterLease):
        def acquire(self, owner_id):
            raise WriterLeaseConflictError("lease held")

    health = _Health()
    result = PipelineRunner(
        health,
        _Bootstrap(),
        _Stage(),
        writer_lease=_ConflictingLease(),
    ).run()

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "lock"
    assert result["error"] == "lease held"
    assert health.called is False


def test_runner_reports_lock_failure_when_lease_store_is_unreachable():
    class _UnreachableLease(_FakeWriterLease):
        def acquire(self, owner_id):
            raise RuntimeError("Not connected to PostgreSQL")

    health = _Health()
    bootstrap = _Bootstrap()
    result = PipelineRunner(
        health,
        bootstrap,
        _Stage(),
        writer_lease=_UnreachableLease(),
    ).run()

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "lock"
    assert "Not connected" in result["error"]
    assert health.called is False
    assert bootstrap.called is False


def test_runner_uses_documented_error_message_field():
    result = PipelineRunner(_Health(), _Bootstrap(), _Stage()).run(mode="unsupported")

    assert result["status"] == "FAILED"
    assert result["error_message"] == result["error"]
    assert result["error_type"] == "ConfigurationError"


def test_runner_health_failure_stops_before_bootstrap_and_data():
    health = _Health("degraded")
    bootstrap = _Bootstrap()
    stage = _Stage()
    result = PipelineRunner(health, bootstrap, stage).run()

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "health"
    assert bootstrap.called is False
    assert stage.called is False


def test_runner_bootstrap_failure_stops_before_data():
    health = _Health()
    bootstrap = _Bootstrap("failed")
    stage = _Stage()
    result = PipelineRunner(health, bootstrap, stage).run()

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "bootstrap"
    assert stage.called is False


def test_runner_stage_failure_records_silver_failure():
    stage = _Stage("FAILED")
    result = PipelineRunner(_Health(), _Bootstrap(), stage).run()

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "silver"
    assert result["gold"]["status"] == "NOT_REQUESTED"


def test_runner_attributes_bronze_gate_failure_to_bronze_only(caplog):
    result = PipelineRunner(
        _Health(),
        _Bootstrap(),
        _BronzeGateFailurePipeline(),
        gold_pipeline=_OrderedGold([]),
    ).run()

    bronze_stage, silver_stage = result["stages"][-2:]
    assert result["failed_stage"] == "bronze"
    assert bronze_stage["status"] == "FAILED"
    assert bronze_stage["failed"] is True
    assert silver_stage["status"] == "NOT_REQUESTED"
    assert silver_stage["failed"] is False
    assert result["gold"]["status"] == "NOT_REQUESTED"
    pipeline_events = [
        json.loads(record.getMessage())
        for record in caplog.records
        if record.name == "src.app.pipeline_runner"
    ]
    failed_events = [
        event for event in pipeline_events if event.get("event") == "stage.failed"
    ]
    assert [event["stage"] for event in failed_events] == ["bronze"]


def test_cleanup_error_is_reported_without_failing_a_published_run():
    class BrokenCleanup:
        def run(self):
            raise RuntimeError("disk error")

    result = PipelineRunner(
        _OrderedHealth([]),
        _OrderedBootstrap([]),
        _OrderedPipeline([]),
        gold_pipeline=_OrderedGold([]),
        version_cleanup=BrokenCleanup(),
    ).run()

    assert result["status"] == "SUCCESS"
    assert result["cleanup"] == {
        "status": "FAILED",
        "error": "RuntimeError: disk error",
    }


def test_runner_full_stage_order_and_structured_stage_results():
    events = []
    result = PipelineRunner(
        _OrderedHealth(events),
        _OrderedBootstrap(events),
        _OrderedPipeline(events),
        gold_pipeline=_OrderedGold(events),
    ).run()

    assert events == ["health", "bootstrap", "bronze_silver", "gold"]
    assert result["status"] == "SUCCESS"
    assert [item["stage"] for item in result["stages"]] == [
        "health",
        "bootstrap",
        "bronze",
        "silver",
        "gold",
    ]
    assert {
        layer: counts["rows_written"] for layer, counts in result["counts"].items()
    } == {"bronze": 3, "silver": 2, "gold": 4}
    assert result["gold"]["current_pointer"]["gold_version"] == "v001"
    assert result["gold"]["pipeline_snapshot_id"] == result["run_id"]
    assert PipelineRunner.stage_order == (
        "settings",
        "health",
        "bootstrap",
        "bronze",
        "silver",
        "gold",
    )


def test_partial_stage_result_blocks_gold_and_preserves_context():
    events = []
    result = PipelineRunner(
        _OrderedHealth(events),
        _OrderedBootstrap(events),
        _OrderedPipeline(events, status="PARTIAL_SUCCESS"),
        gold_pipeline=_OrderedGold(events),
    ).run()

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "silver"
    assert events == ["health", "bootstrap", "bronze_silver"]
    assert result["stages"][-1]["stage"] == "silver"
    assert result["stages"][-1]["failed"] is True


def test_gold_failure_is_failed_and_keeps_upstream_results():
    events = []
    result = PipelineRunner(
        _OrderedHealth(events),
        _OrderedBootstrap(events),
        _OrderedPipeline(events),
        gold_pipeline=_OrderedGold(events, status="FAILED"),
    ).run()

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "gold"
    assert result["gold"]["status"] == "FAILED"
    assert result["error_message"] is None
    assert result["silver"] is not None
    assert events == ["health", "bootstrap", "bronze_silver", "gold"]


class _RunAudit:
    def __init__(self, fail=False):
        self.runs = []
        self.fail = fail

    def record_run(self, audit):
        if self.fail:
            raise ConnectionError("audit store down")
        self.runs.append(audit)


def test_every_run_leaves_one_audit_row_with_the_failed_stage():
    audit = _RunAudit()
    ok = PipelineRunner(_Health(), _Bootstrap(), _Stage(), run_audit=audit).run()
    failed = PipelineRunner(
        _Health(), _Bootstrap(), _Stage("FAILED"), run_audit=audit
    ).run()
    unhealthy = PipelineRunner(
        _Health("degraded"), _Bootstrap(), _Stage(), run_audit=audit
    ).run()

    assert [(run.run_id, run.status.value) for run in audit.runs] == [
        (ok["run_id"], "SUCCESS"),
        (failed["run_id"], "FAILED"),
        (unhealthy["run_id"], "FAILED"),
    ]
    assert audit.runs[0].error_message is None
    assert audit.runs[1].error_message.startswith("silver: ")
    assert audit.runs[2].error_message.startswith("health: ")
    assert all(run.pipeline_name == "adventureworks" for run in audit.runs)


def test_a_broken_audit_store_does_not_change_the_run_result():
    result = PipelineRunner(
        _Health(), _Bootstrap(), _Stage(), run_audit=_RunAudit(fail=True)
    ).run()

    assert result["status"] == "SUCCESS"


def test_a_crashed_run_is_audited_and_still_raised():
    class _CrashingStage(_Stage):
        def run(self, *args, **kwargs):
            raise RuntimeError("boom")

    audit = _RunAudit()
    with pytest.raises(RuntimeError, match="boom"):
        PipelineRunner(_Health(), _Bootstrap(), _CrashingStage(), run_audit=audit).run()

    (run,) = audit.runs
    assert (run.status.value, run.error_type) == ("FAILED", "RuntimeError")
    assert run.error_message == "runner: boom"


def test_only_layers_that_read_the_source_check_sql_server():
    class _SplitHealth(_Health):
        def check_warehouse(self):
            return {"status": "ok"}

    def run(stage, **options):
        # SQL Server is off: check_all fails, check_warehouse passes.
        runner = PipelineRunner(
            _SplitHealth("degraded"), _Bootstrap(), _Stage(), _OrderedGold([])
        )
        return runner.run(stage=stage, **options)["failed_stage"]

    assert run("full") == run("bronze") == "health"
    assert run("silver", recovery_snapshot_id="s", lease_owner_id="o") is None
    assert run("gold", source_snapshot_id="s") is None


def test_audit_names_the_layer_of_a_separate_run():
    audit = _RunAudit()
    PipelineRunner(_Health(), _Bootstrap(), _Stage(), run_audit=audit).run(
        stage="bronze"
    )
    assert audit.runs[0].pipeline_name == "adventureworks.bronze"
