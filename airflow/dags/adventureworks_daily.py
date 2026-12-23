"""Daily AdventureWorks run: the pipeline, then the Silver and KPI checks.

The pipeline keeps its own writer lease, audit and safe Gold swap; Airflow only
schedules it and keeps the history of runs and logs.
"""

import logging
import os
import urllib.request
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT = "/opt/aw"
PYTHON = "/opt/airflow/aw-venv/bin/python"


def _ping_healthchecks(suffix=""):
    """Tell Healthchecks.io how the run ended; it emails on /fail or a missing ping."""
    url = os.environ.get("HEALTHCHECKS_PING_URL", "").strip().rstrip("/")
    if not url:
        return
    for _ in range(2):
        try:
            with urllib.request.urlopen(url + suffix, timeout=10):
                return
        except Exception as error:
            # Never log the error itself: its text can contain the secret address.
            reason = getattr(error, "code", None) or type(error).__name__
            logging.getLogger(__name__).warning("Healthchecks ping failed: %s", reason)


def ping_success(context):
    _ping_healthchecks()


def ping_failure(context):
    _ping_healthchecks("/fail")


with DAG(
    dag_id="adventureworks_daily",
    schedule="0 9 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    # Starts paused: turn it on in the UI once a manual run has passed.
    is_paused_upon_creation=True,
    tags=["adventureworks"],
    # Called once the run has its final state (after retries), so a ping cannot change it.
    on_success_callback=ping_success,
    on_failure_callback=ping_failure,
    # One retry is safe: the pipeline resumes from its checkpoints and only swaps
    # Gold after its tests pass. The timeouts stop a hung run from holding the lease.
    # The delay outlasts the 15-minute writer lease a killed run can leave behind.
    default_args={"retries": 1, "retry_delay": timedelta(minutes=20)},
) as dag:
    run_pipeline = BashOperator(
        task_id="run_pipeline",
        cwd=PROJECT,
        # Bronze -> Silver -> Gold; a non-zero exit fails the task.
        bash_command=f"{PYTHON} main.py --report logs/airflow/run_$(date +%Y%m%dT%H%M%S).json",
        execution_timeout=timedelta(hours=2),
    )
    validate_silver = BashOperator(
        task_id="validate_silver",
        cwd=PROJECT,
        bash_command=f"{PYTHON} -m scripts.transformation.silver.validate_silver",
        execution_timeout=timedelta(minutes=15),
    )
    validate_sales_kpis = BashOperator(
        task_id="validate_sales_kpis",
        cwd=PROJECT,
        bash_command=f"{PYTHON} -m scripts.warehouse.postgres.gold.validate_sales_kpis",
        execution_timeout=timedelta(minutes=15),
    )

    run_pipeline >> [validate_silver, validate_sales_kpis]
