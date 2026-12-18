import pytest
from pydantic import ValidationError

from src.core.settings import Settings
from src.shared.ingestion.postgres_writer_lease import WriterLeaseConflictError
from src.shared.ingestion.retry_policy import (
    ErrorClass,
    RetryPolicy,
    classify_error,
    execute_with_retry,
)


def test_writer_lease_defaults_use_approved_ttl_and_heartbeat():
    settings = Settings(_env_file=None)

    assert settings.pipeline_writer_lease_ttl_seconds == 900
    assert settings.pipeline_writer_lease_heartbeat_seconds == 60


def test_writer_lease_heartbeat_must_be_shorter_than_ttl():
    with pytest.raises(ValidationError, match="must be less than"):
        Settings(
            _env_file=None,
            pipeline_writer_lease_ttl_seconds=60,
            pipeline_writer_lease_heartbeat_seconds=60,
        )


def test_writer_lease_conflicts_are_not_retried():
    attempts = []

    def operation():
        attempts.append(1)
        raise WriterLeaseConflictError("connection reset while checking lease")

    assert classify_error(WriterLeaseConflictError("lock held")) == (
        ErrorClass.DETERMINISTIC
    )
    with pytest.raises(WriterLeaseConflictError):
        execute_with_retry(
            operation,
            RetryPolicy(max_attempts=3),
            sleeper=lambda delay: None,
        )

    assert len(attempts) == 1
