from datetime import timedelta

import pytest

from src.features.Sales_Performance.jobs.sales_gold_job import (
    GOLD_TABLE_SPECS,
    GoldConstraintManager,
    GoldExecutionIdentity,
    GoldPublicationError,
    GoldPublishService,
    GoldRunAlreadyActive,
    UnknownCommitError,
)
from src.shared.ingestion.retry_policy import RetryPolicy
from tests.test_gold_validation import _frames


def _identity(run_id="pipeline-1"):
    identity = GoldExecutionIdentity.create(run_id, "silver-1")
    return identity


def test_publish_promotes_complete_candidate_and_preserves_previous_pointer():
    service = GoldPublishService(GoldConstraintManager())
    first_identity = _identity()
    first = service.prepare(_frames(), first_identity, GOLD_TABLE_SPECS)
    first_result = service.publish(first, first_identity)

    second_identity = _identity("pipeline-2")
    second = service.prepare(_frames(), second_identity, GOLD_TABLE_SPECS)
    second_result = service.publish(second, second_identity)

    assert first_result["previous_version"] is None
    assert second_result["previous_version"] == first_result["gold_version"]
    assert service.current_version == second_result["gold_version"]


def test_failed_candidate_does_not_change_current_pointer():
    service = GoldPublishService(GoldConstraintManager())
    old_identity = _identity()
    old = service.prepare(_frames(), old_identity, GOLD_TABLE_SPECS)
    service.publish(old, old_identity)
    old_pointer = service.current_version

    failed = service.prepare(_frames(), _identity("pipeline-2"), GOLD_TABLE_SPECS)
    service.mark_failed(failed)

    assert service.current_version == old_pointer
    assert failed["candidate"]["lifecycle"] == "FAILED"


def test_publish_rejects_identity_mismatch_without_changing_pointer():
    service = GoldPublishService(GoldConstraintManager())
    prepared = service.prepare(_frames(), _identity(), GOLD_TABLE_SPECS)

    with pytest.raises(GoldPublicationError, match="identity"):
        service.publish(prepared, _identity("other-pipeline"))

    assert service.current_version is None


def test_only_one_gold_run_can_be_active():
    service = GoldPublishService(GoldConstraintManager())

    service.start_run("run-1")
    with pytest.raises(GoldRunAlreadyActive):
        service.start_run("run-2")
    service.finish_run("run-1")
    service.start_run("run-2")
    service.finish_run("run-2")


def test_unknown_commit_is_reconciled_before_retry_and_keeps_identity():
    service = GoldPublishService(GoldConstraintManager())
    calls = []

    class Reconciliation:
        def resolve(self, staging_name, batch_id, content_hash):
            calls.append(("reconcile", staging_name, batch_id, content_hash))
            return "RETRY"

    def operation():
        calls.append("write")
        if calls.count("write") == 1:
            raise UnknownCommitError("client timeout")
        return {"batch_id": "batch-1"}

    result, attempts, status = service.execute_with_reconciliation(
        operation,
        reconciliation=Reconciliation(),
        staging_name="fact_sales_candidate",
        batch_id="batch-1",
        content_hash="hash-1",
        policy=RetryPolicy(
            max_attempts=2, initial_delay_seconds=0.01, max_delay_seconds=0.01
        ),
        sleeper=lambda _: None,
    )

    assert result == {"batch_id": "batch-1"}
    assert attempts == 2
    assert status == "SUCCESS"
    assert calls[0] == "write"
    assert calls[1][0] == "reconcile"


def test_deterministic_publish_error_is_not_retried():
    service = GoldPublishService(GoldConstraintManager())
    calls = []

    def operation():
        calls.append("write")
        raise ValueError("invalid candidate")

    with pytest.raises(ValueError, match="invalid candidate"):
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

    assert calls == ["write"]


def test_failed_candidate_cleanup_is_idempotent_and_keeps_previous_version():
    service = GoldPublishService(
        GoldConstraintManager(), retention=timedelta(seconds=0)
    )
    old_identity = _identity()
    old = service.prepare(_frames(), old_identity, GOLD_TABLE_SPECS)
    service.publish(old, old_identity)
    failed = service.prepare(_frames(), _identity("pipeline-2"), GOLD_TABLE_SPECS)
    service.mark_failed(failed)

    removed = service.cleanup()
    assert failed["gold_version"] in removed
    assert service.current_version == old["gold_version"]
    assert service.cleanup() == ()
