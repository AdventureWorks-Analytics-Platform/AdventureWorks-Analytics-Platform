import pytest

from src.shared.ingestion.postgres_dbt_validation_registry import (
    summarize_dbt_run_results,
)


def _run_results(test_statuses=("pass", "pass"), model_statuses=("success",)):
    results = [
        {"unique_id": f"model.aw.m{i}", "status": status}
        for i, status in enumerate(model_statuses)
    ]
    results.extend(
        {"unique_id": f"test.aw.t{i}", "status": status}
        for i, status in enumerate(test_statuses)
    )
    return {
        "metadata": {"invocation_id": "dbt-invocation-1"},
        "results": results,
    }


def test_dbt_run_results_pass_only_when_models_and_tests_succeed():
    summary = summarize_dbt_run_results(_run_results())

    assert summary == {
        "invocation_id": "dbt-invocation-1",
        "status": "PASSED",
        "models_total": 1,
        "models_succeeded": 1,
        "tests_total": 2,
        "tests_passed": 2,
        "tests_failed": 0,
        "failure_reason": None,
    }


def test_dbt_run_results_fail_closed_on_warn_or_missing_tests():
    warned = summarize_dbt_run_results(_run_results(test_statuses=("pass", "warn")))
    no_tests = summarize_dbt_run_results(_run_results(test_statuses=()))

    assert warned["status"] == "FAILED"
    assert warned["tests_failed"] == 1
    assert no_tests["status"] == "FAILED"
    assert no_tests["tests_total"] == 0
    assert "no test results" in no_tests["failure_reason"]


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"metadata": {}, "results": []},
        {"metadata": {"invocation_id": "run-1"}, "results": None},
    ],
)
def test_dbt_run_results_reject_invalid_contract(payload):
    with pytest.raises(ValueError):
        summarize_dbt_run_results(payload)


def test_dbt_run_results_classify_real_artifact_entries_by_unique_id():
    # Shape of dbt 1.11 run_results.json: no resource_type, only unique_id.
    payload = {
        "metadata": {"invocation_id": "dbt-invocation-2"},
        "results": [
            {"unique_id": "seed.aw.calendar", "status": "success"},
            {"unique_id": "snapshot.aw.customer", "status": "error"},
            {"unique_id": "model.aw.silver_orders", "status": "success"},
            {"unique_id": "test.aw.not_null_silver_orders_id.abc", "status": "pass"},
            {"unique_id": "unit_test.aw.silver_orders.t1", "status": "fail"},
        ],
    }

    summary = summarize_dbt_run_results(payload)

    assert summary["models_total"] == 2
    assert summary["models_succeeded"] == 1
    assert summary["tests_total"] == 2
    assert summary["tests_failed"] == 1
    assert summary["status"] == "FAILED"
