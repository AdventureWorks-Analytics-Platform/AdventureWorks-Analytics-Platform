"""The Airflow DAG loads and keeps its schedule and task order.

Runs where Airflow is installed (inside the Airflow container); skipped elsewhere.
"""

import importlib.util
from datetime import timedelta
from pathlib import Path

import pytest

# The repo has its own airflow/ folder, so probe a module only real Airflow has.
pytest.importorskip("airflow.sdk")

DAG_FILE = (
    Path(__file__).resolve().parents[1] / "airflow" / "dags" / "adventureworks_daily.py"
)


def _load_dag():
    spec = importlib.util.spec_from_file_location("adventureworks_daily", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.dag


def test_dag_loads_with_schedule_and_order():
    dag = _load_dag()
    assert dag.schedule == "0 9 * * *"
    assert dag.timetable.timezone.name == "Asia/Ho_Chi_Minh"
    assert dag.catchup is False and dag.max_active_runs == 1
    assert dag.task_dict["run_pipeline"].downstream_task_ids == {
        "validate_silver",
        "validate_sales_kpis",
    }


def test_report_name_does_not_need_a_logical_date():
    # Manual runs in Airflow 3 have no logical date, so templates like ts_nodash fail.
    command = _load_dag().task_dict["run_pipeline"].bash_command
    assert "{{" not in command and "$(date" in command


def test_every_task_retries_once_and_has_a_time_limit():
    for task in _load_dag().tasks:
        assert task.retries == 1
        # A killed run leaves its writer lease for up to the 15-minute TTL.
        assert task.retry_delay > timedelta(minutes=15)
        assert task.execution_timeout is not None
