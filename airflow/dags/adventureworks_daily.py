"""Daily AdventureWorks run: bronze -> silver -> gold, then two checks in parallel.

Each layer is one CLI call that takes the warehouse writer lease, renews it while it
works and releases it at the end, so nothing holds the lease during a retry delay.
The snapshot id passed on through XCom ties the layers together: Silver refuses a
snapshot that is no longer the newest Bronze load, and Gold refuses a Silver built
from another snapshot. So a failed layer can be retried without the ones before it.
"""

import json
import logging
import os
import urllib.request
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT = "/opt/aw"
PYTHON = "/opt/airflow/aw-venv/bin/python"
# Clock time, because a manual run in Airflow 3 has no logical date.
STAMP = "$(date +%Y%m%dT%H%M%S)"
SNAPSHOT_ID = "{{ ti.xcom_pull(task_ids='bronze')['snapshot_id'] }}"
LEASE_OWNER_ID = "{{ ti.xcom_pull(task_ids='bronze')['lease_owner_id'] }}"
PRINT_IDS = (
    "import json, sys; report = json.load(open(sys.argv[1])); "
    'print(json.dumps({k: report[k] for k in ("snapshot_id", "lease_owner_id")}))'
)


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
    # One retry is safe: each layer starts over from the snapshot it was given, and
    # Gold is swapped only after its tests pass. The timeouts stop a hung task.
    # The delay outlasts the 15-minute writer lease a killed run can leave behind.
    default_args={"retries": 1, "retry_delay": timedelta(minutes=20)},
) as dag:
    bronze = BashOperator(
        task_id="bronze",
        cwd=PROJECT,
        # The last line printed, the two ids, becomes the XCom that silver and gold read.
        bash_command=(
            f"report=logs/airflow/bronze_{STAMP}.json && "
            f'{PYTHON} main.py --stage bronze --report "$report" && '
            f"{PYTHON} -c '{PRINT_IDS}' \"$report\""
        ),
        output_processor=json.loads,
        execution_timeout=timedelta(hours=1, minutes=30),
    )
    silver = BashOperator(
        task_id="silver",
        cwd=PROJECT,
        bash_command=(
            f"{PYTHON} main.py --stage silver"
            f" --recovery-snapshot-id {SNAPSHOT_ID} --lease-owner-id {LEASE_OWNER_ID}"
            f" --report logs/airflow/silver_{STAMP}.json"
        ),
        # Longer than the pipeline's own 30-minute limit on one dbt build.
        execution_timeout=timedelta(minutes=40),
    )
    gold = BashOperator(
        task_id="gold",
        cwd=PROJECT,
        bash_command=(
            f"{PYTHON} main.py --stage gold --source-snapshot-id {SNAPSHOT_ID}"
            f" --report logs/airflow/gold_{STAMP}.json"
        ),
        execution_timeout=timedelta(minutes=40),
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

    bronze >> silver >> gold >> [validate_silver, validate_sales_kpis]
