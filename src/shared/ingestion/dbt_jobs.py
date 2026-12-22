"""Silver and Gold pipeline stages that run dbt."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from typing import Any, Callable
from uuid import uuid4

from src.core.settings import Settings
from src.shared.ingestion.postgres_dbt_gold import next_gold_build, publish_gold_build
from src.shared.ingestion.postgres_dbt_validation_registry import (
    PostgresDbtValidationRegistry,
)
from src.shared.ingestion.postgres_publish_service import PostgresSilverPublishService

REPO = Path(__file__).resolve().parents[3]
DBT_TIMEOUT_SECONDS = 1800


class DbtBuildError(RuntimeError):
    """Raised when a dbt build fails or one of its tests does not pass."""


def dbt_executable() -> Path | None:
    """Return dbt from its own environment (see README), or None.

    DBT_EXECUTABLE overrides it, e.g. in the Airflow container."""
    configured = os.environ.get("DBT_EXECUTABLE")
    if configured:
        return Path(configured)
    return next(REPO.glob(".venv-dbt/*/dbt*"), None)


def run_dbt(
    settings: Settings, *command: str, variables: dict[str, str] | None = None
) -> tuple[subprocess.CompletedProcess[str], dict[str, Any] | None]:
    """Run dbt on the configured warehouse; also return its run_results.json."""
    executable = dbt_executable()
    if executable is None:
        raise DbtBuildError("dbt is not installed in .venv-dbt; see README")
    with TemporaryDirectory() as work:
        shutil.copy(REPO / "dbt/profiles.yml.example", Path(work, "profiles.yml"))
        paths = {
            "--project-dir": str(REPO / "dbt"),
            "--profiles-dir": work,
            "--target-path": work,
            "--log-path": work,
            "--vars": json.dumps(variables or {}),
        }
        process = subprocess.run(
            [
                str(executable),
                *command,
                *(part for pair in paths.items() for part in pair),
            ],
            env={
                **os.environ,
                "POSTGRES_HOST": settings.postgres_host,
                "POSTGRES_PORT": str(settings.postgres_port),
                "POSTGRES_USERNAME": settings.postgres_username,
                "POSTGRES_PASSWORD": settings.postgres_password.get_secret_value(),
                "POSTGRES_DATABASE": settings.postgres_database,
                "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            },
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=DBT_TIMEOUT_SECONDS,
        )
        results = Path(work, "run_results.json")
        report = json.loads(results.read_text("utf-8")) if results.exists() else None
    return process, report


class _DbtJob:
    layer = ""

    def __init__(self, settings: Settings):
        self.settings = settings

    def _build(self, snapshot_id: str, schema: str, **variables: str) -> dict[str, Any]:
        """Build and test the layer; every run is recorded, passed or not."""
        process, report = run_dbt(
            self.settings,
            "build",
            "--selector",
            self.layer,
            variables={"source_snapshot_id": snapshot_id, **variables},
        )
        if report is None:
            raise DbtBuildError(f"dbt did not run: {process.stdout[-2000:]}")
        registry = PostgresDbtValidationRegistry(self.settings)
        summary = registry.record_run_results(self.layer, snapshot_id, schema, report)
        failures = [
            f"{item['unique_id']}: {item['message']}"
            for item in report["results"]
            if item["status"] not in {"success", "pass", "skipped"}
        ]
        if process.returncode or failures:
            raise DbtBuildError("; ".join(failures) or process.stdout[-2000:])
        evidence = registry.require_success(
            self.layer, snapshot_id, schema, str(summary["invocation_id"])
        )
        tables = {
            item["unique_id"].rsplit(".", 1)[1]: {
                "rows_written": item["adapter_response"].get("rows_affected", 0)
            }
            for item in report["results"]
            if item["unique_id"].startswith("model.")
        }
        return {"dbt": evidence, "tables": tables}


class DbtSilverJob(_DbtJob):
    """Record Bronze history and rebuild Silver in place."""

    layer = "silver"

    def run(
        self,
        run_id: str,
        load_id: str,
        source_snapshot_id: str,
        lease_guard: Callable[[], None] | None = None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = {
            "run_id": run_id,
            "load_id": load_id,
            "source_snapshot_id": source_snapshot_id,
        }
        try:
            result.update(self._build(source_snapshot_id, "silver"))
            if lease_guard is not None:
                lease_guard()
            # Gold and the validation scripts find the tested Silver here.
            PostgresSilverPublishService(self.settings).finalize_snapshot(
                "silver", source_snapshot_id
            )
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            return {**result, "status": "FAILED", "error_message": error}
        return {**result, "status": "SUCCESS"}


class DbtGoldJob(_DbtJob):
    """Build Gold beside the version in use and swap it in once tested."""

    layer = "gold"

    def run(
        self,
        silver_result: dict[str, Any] | None = None,
        source_snapshot_id: str | None = None,
        lease_guard: Callable[[], None] | None = None,
        lease_owner_id: str | None = None,
    ) -> dict[str, Any]:
        snapshot_id = str(source_snapshot_id or (silver_result or {})["snapshot_id"])
        result: dict[str, Any] = {
            "gold_run_id": str(uuid4()),
            "source_snapshot_id": snapshot_id,
            "published": False,
        }
        try:
            # Raises unless the tested Silver is the one of this snapshot.
            PostgresSilverPublishService(self.settings).load_published_snapshot(
                snapshot_id
            )
            build = next_gold_build(self.settings)
            result.update(build)
            result.update(self._build(snapshot_id, build["gold_schema"], **build))
            if lease_guard is not None:
                lease_guard()
            publish_gold_build(
                self.settings,
                build,
                gold_run_id=result["gold_run_id"],
                source_snapshot_id=snapshot_id,
                validation_report={**result["dbt"], "validation_passed": True},
                lease_owner_id=lease_owner_id,
            )
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            return {**result, "status": "FAILED", "error_message": error}
        return {**result, "status": "SUCCESS", "published": True}
