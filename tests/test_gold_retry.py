import pytest

from src.features.Sales_Performance.jobs.sales_gold_job import (
    GoldConstraintManager,
    GoldPublishService,
    UnknownCommitError,
)
from src.shared.ingestion.retry_policy import RetryPolicy


def test_transient_batch_retry_keeps_batch_identity():
    service = GoldPublishService(GoldConstraintManager())
    attempts = []

    def operation():
        attempts.append("write")
        if len(attempts) == 1:
            raise TimeoutError("transient database timeout")
        return {"batch_id": "batch-1", "gold_load_id": "load-1"}

    result, attempt_count, status = service.execute_with_reconciliation(
        operation,
        reconciliation=type(
            "Reconcile", (), {"resolve": lambda self, staging, batch, content: "RETRY"}
        )(),
        staging_name="candidate",
        batch_id="batch-1",
        content_hash="hash-1",
        policy=RetryPolicy(
            max_attempts=2, initial_delay_seconds=0.01, max_delay_seconds=0.01
        ),
        sleeper=lambda _: None,
    )

    assert result == {"batch_id": "batch-1", "gold_load_id": "load-1"}
    assert attempt_count == 2
    assert status == "SUCCESS"
    assert attempts == ["write", "write"]


def test_deterministic_batch_failure_is_not_retried():
    service = GoldPublishService(GoldConstraintManager())
    attempts = []

    def operation():
        attempts.append("write")
        raise ValueError("invalid deterministic batch")

    with pytest.raises(ValueError, match="invalid deterministic batch"):
        service.execute_with_reconciliation(
            operation,
            reconciliation=None,
            staging_name="candidate",
            batch_id="batch-1",
            content_hash="hash-1",
            policy=RetryPolicy(
                max_attempts=3, initial_delay_seconds=0.01, max_delay_seconds=0.01
            ),
            sleeper=lambda _: None,
        )

    assert attempts == ["write"]


def test_unknown_commit_skip_does_not_write_again():
    service = GoldPublishService(GoldConstraintManager())
    attempts = []

    def operation():
        attempts.append("write")
        raise UnknownCommitError("commit outcome unknown")

    reconciliation = type(
        "Reconcile", (), {"resolve": lambda self, staging, batch, content: "SKIP"}
    )()
    result, attempt_count, status = service.execute_with_reconciliation(
        operation,
        reconciliation=reconciliation,
        staging_name="candidate",
        batch_id="batch-1",
        content_hash="hash-1",
        policy=RetryPolicy(
            max_attempts=3, initial_delay_seconds=0.01, max_delay_seconds=0.01
        ),
        sleeper=lambda _: None,
    )

    assert result == {"reconciled": True, "batch_id": "batch-1"}
    assert attempt_count == 1
    assert status == "SUCCESS"
    assert attempts == ["write"]
