import json
import logging

import pytest

from src.app.pipeline_runner import PipelineRunner
from src.shared.observability.structured_logging import emit_event


def test_structured_event_uses_shared_fields(caplog):
    logger = logging.getLogger("tests.structured_logging")
    with caplog.at_level(logging.INFO, logger=logger.name):
        emit_event(
            logger,
            logging.INFO,
            "batch.completed",
            run_id="run-1",
            load_id="load-1",
            batch_id="batch-1",
            stage="silver",
            target_table="silver.customer_clean",
            status="SUCCESS",
            rows_read=10,
            rows_written=9,
            rows_rejected=1,
        )

    event = json.loads(caplog.records[-1].getMessage())
    assert event["event"] == "batch.completed"
    assert event["run_id"] == "run-1"
    assert event["stage"] == "silver"
    assert event["rows_read"] == 10
    assert event["timestamp"]
    assert event["level"] == "INFO"


def test_structured_event_redacts_credential_values(caplog):
    logger = logging.getLogger("tests.structured_logging.redaction")
    with caplog.at_level(logging.INFO, logger=logger.name):
        emit_event(
            logger,
            logging.INFO,
            "adapter.failed",
            adapter="postgresql",
            operation="connect password=warehouse-secret",
            status="FAILED",
        )

    event = json.loads(caplog.records[-1].getMessage())
    assert "warehouse-secret" not in caplog.records[-1].getMessage()
    assert event["operation"] == "connect password=[REDACTED]"


def test_structured_event_rejects_unapproved_payload_fields():
    logger = logging.getLogger("tests.structured_logging.contract")

    with pytest.raises(ValueError, match="Unsupported structured log fields"):
        emit_event(
            logger,
            logging.INFO,
            "batch.completed",
            customer_payload="must not be logged",
        )


def test_pipeline_runner_emits_correlated_lifecycle_events(caplog):
    class Health:
        def check_all(self):
            return {"status": "ok"}

    class Bootstrap:
        def run(self):
            return {"status": "ok", "readiness": {"status": "ready"}}

    class BronzeSilver:
        def run(self, **kwargs):
            assert kwargs["mode"] == "full"
            assert kwargs["stage"] == "bronze"
            return {
                "status": "SUCCESS",
                "snapshot_id": "snapshot-1",
                "bronze": {},
                "bronze_gate": {"status": "SUCCESS"},
                "silver": None,
            }

    logger = logging.getLogger("src.app.pipeline_runner")
    with caplog.at_level(logging.INFO, logger=logger.name):
        result = PipelineRunner(
            health_service=Health(),
            bootstrap_job=Bootstrap(),
            bronze_to_silver_pipeline=BronzeSilver(),
        ).run(stage="bronze")

    events = [json.loads(record.getMessage()) for record in caplog.records]
    assert result["status"] == "SUCCESS"
    assert any(event["event"] == "pipeline.started" for event in events)
    assert any(
        event["event"] == "stage.started" and event["stage"] == "bronze"
        for event in events
    )
    completed = next(
        event for event in events if event["event"] == "pipeline.completed"
    )
    assert completed["run_id"] == result["run_id"]
    assert completed["status"] == "SUCCESS"
