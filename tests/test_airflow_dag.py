"""The Airflow DAG loads and keeps its schedule and task order.

Runs where Airflow is installed (inside the Airflow container); skipped elsewhere.
"""

import importlib.util
import json
import shlex
import subprocess
import sys
import threading
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

# The repo has its own airflow/ folder, so probe a module only real Airflow has.
pytest.importorskip("airflow.sdk")

DAG_FILE = (
    Path(__file__).resolve().parents[1] / "airflow" / "dags" / "adventureworks_daily.py"
)


def _load_module():
    spec = importlib.util.spec_from_file_location("adventureworks_daily", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_dag():
    return _load_module().dag


def test_dag_loads_with_schedule_and_order():
    dag = _load_dag()
    assert dag.schedule == "0 9 * * *"
    assert dag.timetable.timezone.name == "Asia/Ho_Chi_Minh"
    assert dag.catchup is False and dag.max_active_runs == 1
    order = {task.task_id: task.downstream_task_ids for task in dag.tasks}
    assert order == {
        "bronze": {"silver"},
        "silver": {"gold"},
        "gold": {"validate_silver", "validate_sales_kpis"},
        "validate_silver": set(),
        "validate_sales_kpis": set(),
    }


def test_report_names_do_not_need_a_logical_date():
    # Manual runs in Airflow 3 have no logical date, so templates like ts_nodash fail.
    for layer in ("bronze", "silver", "gold"):
        command = _load_dag().task_dict[layer].bash_command
        assert f"logs/airflow/{layer}_$(date" in command and "ts_nodash" not in command


def test_layers_share_the_ids_that_bronze_reports(tmp_path):
    tasks = _load_dag().task_dict
    ids = {"snapshot_id": "snap-1", "lease_owner_id": "owner-1"}

    # Run the end of the bronze command on a report, as bash would.
    report = tmp_path / "bronze report.json"
    report.write_text(json.dumps({**ids, "status": "SUCCESS"}), encoding="utf-8")
    script = tasks["bronze"].bash_command.split(" && ")[-1]
    script = script.replace(_load_module().PYTHON, shlex.quote(sys.executable))
    printed = subprocess.run(
        ["bash", "-c", f"report={shlex.quote(str(report))}; {script}"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    assert tasks["bronze"].output_processor(printed) == ids

    ti = SimpleNamespace(xcom_pull=lambda task_ids: {"bronze": ids}[task_ids])
    silver = tasks["silver"].render_template(tasks["silver"].bash_command, {"ti": ti})
    assert "--recovery-snapshot-id snap-1 --lease-owner-id owner-1 " in silver
    gold = tasks["gold"].render_template(tasks["gold"].bash_command, {"ti": ti})
    assert "--source-snapshot-id snap-1 " in gold


def test_every_task_retries_once_and_has_a_time_limit():
    for task in _load_dag().tasks:
        assert task.retries == 1
        # A killed run leaves its writer lease for up to the 15-minute TTL.
        assert task.retry_delay > timedelta(minutes=15)
        assert task.execution_timeout is not None


@pytest.fixture
def ping_server(monkeypatch):
    """A fake Healthchecks.io: records request paths and answers with `status`."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            server.paths.append(self.path)
            self.send_response(server.status)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    server.paths, server.status = [], 200
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv(
        "HEALTHCHECKS_PING_URL", f"http://127.0.0.1:{server.server_port}/secret-id"
    )
    yield server
    server.shutdown()
    server.server_close()


def test_run_result_is_pinged(ping_server):
    dag = _load_dag()
    dag.on_success_callback({})
    dag.on_failure_callback({})
    assert ping_server.paths == ["/secret-id", "/secret-id/fail"]
    # Only the final result of the run counts, not a task that will be retried.
    assert not any(task.on_failure_callback for task in dag.tasks)


def test_no_ping_without_an_address(monkeypatch):
    module = _load_module()
    monkeypatch.setattr(
        module.urllib.request, "urlopen", lambda *a, **k: pytest.fail("pinged")
    )
    for value in (None, "", " "):
        if value is None:
            monkeypatch.delenv("HEALTHCHECKS_PING_URL", raising=False)
        else:
            monkeypatch.setenv("HEALTHCHECKS_PING_URL", value)
        module.ping_success({})


def test_http_error_is_logged_without_the_address(ping_server, caplog):
    ping_server.status = 500
    _load_module().ping_failure({})
    assert len(ping_server.paths) == 2
    assert "500" in caplog.text and "secret-id" not in caplog.text


@pytest.mark.parametrize(
    "address",
    ["http://127.0.0.1:1/secret-id", "secret-id", "http://bad host/secret-id"],
)
def test_unusable_address_never_raises_or_leaks(monkeypatch, caplog, address):
    monkeypatch.setenv("HEALTHCHECKS_PING_URL", address)
    _load_module().ping_success({})
    assert "Healthchecks ping failed" in caplog.text
    assert "secret-id" not in caplog.text


def test_timeout_is_short_and_does_not_raise(monkeypatch, caplog):
    module, timeouts = _load_module(), []

    def slow(url, timeout):
        timeouts.append(timeout)
        raise TimeoutError(url)

    monkeypatch.setenv("HEALTHCHECKS_PING_URL", "http://127.0.0.1/secret-id")
    monkeypatch.setattr(module.urllib.request, "urlopen", slow)
    module.ping_success({})
    # Airflow kills a callback process after 50 seconds.
    assert timeouts and sum(timeouts) < 50
    assert "secret-id" not in caplog.text
