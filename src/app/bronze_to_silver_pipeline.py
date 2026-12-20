from __future__ import annotations

import inspect
from collections.abc import Callable
from datetime import datetime
from typing import Any
from uuid import uuid4

from src.app.bronze_snapshot_gate import BronzeSnapshotGate
from src.core.settings import Settings, get_settings
from src.features.Person.jobs.person_bronze_job import PersonBronzeJob
from src.features.Production.jobs.production_bronze_job import ProductionBronzeJob
from src.features.Sales_Performance.jobs.sales_bronze_ingestion_job import (
    SalesBronzeIngestionJob,
)
from src.features.Sales_Performance.jobs.sales_silver_job import SalesSilverJob
from src.shared.ingestion.postgres_publish_service import (
    PostgresSilverPublishService,
    PostgresSilverStagingWriter,
    build_silver_sql_dedup_kwargs,
)
from src.shared.ingestion.postgres_snapshot_manifest import (
    PostgresSnapshotManifestStore,
    SnapshotRecoveryError,
)


class BronzeToSilverPipeline:
    """Run the complete Bronze dependency set, then Silver on one snapshot."""

    allowed_silver_statuses = {"SUCCESS", "SUCCESS_WITH_REJECTIONS"}

    def __init__(
        self,
        bronze_jobs: tuple[Any, ...] | None = None,
        silver_job: Any | None = None,
        snapshot_gate: BronzeSnapshotGate | None = None,
        settings: Settings | None = None,
        snapshot_manifest: Any | None = None,
    ):
        self.settings = settings or get_settings()
        self.bronze_jobs = bronze_jobs or (
            SalesBronzeIngestionJob(self.settings),
            PersonBronzeJob(self.settings),
            ProductionBronzeJob(self.settings),
        )
        self.silver_job = silver_job or SalesSilverJob(
            settings=self.settings,
            staging_writer=PostgresSilverStagingWriter(self.settings),
            publish_service=PostgresSilverPublishService(self.settings),
            **build_silver_sql_dedup_kwargs(self.settings),
        )
        self.snapshot_gate = snapshot_gate or BronzeSnapshotGate()
        self.snapshot_manifest = (
            snapshot_manifest
            if snapshot_manifest is not None
            else PostgresSnapshotManifestStore(self.settings)
        )

    def run(
        self,
        mode: str = "full",
        stage: str = "full",
        load_date: datetime | None = None,
        resume_load_ids: dict[str, str] | None = None,
        recovery_snapshot: dict[str, object] | None = None,
        recovery_snapshot_id: str | None = None,
        pipeline_run_id: str | None = None,
        lease_owner_id: str | None = None,
        lease_guard: Callable[[], None] | None = None,
    ) -> dict[str, object]:
        if lease_guard is not None:
            lease_guard()
        snapshot_id = str(uuid4())
        recovery = recovery_snapshot is not None or recovery_snapshot_id is not None
        if recovery:
            legacy_snapshot_id = (
                str(recovery_snapshot.get("snapshot_id", ""))
                if recovery_snapshot is not None
                else None
            )
            if (
                recovery_snapshot_id
                and legacy_snapshot_id
                and recovery_snapshot_id != legacy_snapshot_id
            ):
                return self._failed_result(
                    recovery_snapshot_id,
                    "Recovery snapshot ID does not match the supplied snapshot report",
                )
            snapshot_id = recovery_snapshot_id or legacy_snapshot_id or ""
            if not snapshot_id or not lease_owner_id:
                return self._failed_result(
                    snapshot_id,
                    "Snapshot recovery requires a snapshot ID and writer lease owner",
                )
            try:
                bronze_result = self.snapshot_manifest.load_ready_snapshot(
                    snapshot_id,
                    lease_owner_id,
                    self.snapshot_gate.required_targets,
                )
            except SnapshotRecoveryError as exc:
                return self._failed_result(snapshot_id, str(exc))
            bronze_result = self._annotate_snapshot(bronze_result, snapshot_id)
            gate_result = self.snapshot_gate.validate(bronze_result, snapshot_id)
        else:
            required_targets = self.snapshot_gate.required_targets
            self.snapshot_manifest.create_snapshot(
                snapshot_id,
                pipeline_run_id,
                mode,
                required_targets,
                lease_owner_id,
            )
            try:
                self.snapshot_manifest.mark_targets_running(
                    snapshot_id, len(required_targets)
                )
                bronze_result = self._run_bronze_jobs(
                    mode,
                    load_date,
                    resume_load_ids,
                    result_callback=lambda results: self.snapshot_manifest.record_target_results(
                        snapshot_id, results, required_targets
                    ),
                    lease_guard=lease_guard,
                )
                bronze_result = self._annotate_snapshot(bronze_result, snapshot_id)
                gate_result = self.snapshot_gate.validate(bronze_result, snapshot_id)
            except Exception as exc:
                failure_reason = f"{type(exc).__name__}: {exc}"
                try:
                    self.snapshot_manifest.complete_snapshot(
                        snapshot_id,
                        "FAILED",
                        len(required_targets),
                        failure_reason,
                    )
                except Exception as manifest_exc:
                    raise RuntimeError(
                        f"Bronze execution failed ({failure_reason}) and its "
                        f"snapshot manifest could not be marked FAILED: {manifest_exc}"
                    ) from manifest_exc
                raise

            if gate_result["status"] == "SUCCESS":
                if lease_guard is not None:
                    lease_guard()
                self.snapshot_manifest.complete_snapshot(
                    snapshot_id, "BRONZE_READY", len(required_targets)
                )
            else:
                gate_failures_value = gate_result.get("failures")
                if not isinstance(gate_failures_value, list):
                    raise TypeError(
                        "Bronze snapshot gate returned invalid failure details"
                    )
                gate_failures = []
                for failure in gate_failures_value:
                    if not isinstance(failure, str):
                        raise TypeError(
                            "Bronze snapshot gate returned invalid failure details"
                        )
                    gate_failures.append(failure)
                self.snapshot_manifest.complete_snapshot(
                    snapshot_id,
                    "FAILED",
                    len(required_targets),
                    "; ".join(gate_failures),
                )

        if gate_result["status"] != "SUCCESS":
            return {
                "status": "FAILED",
                "snapshot_id": snapshot_id,
                "recovery": recovery,
                "bronze": bronze_result,
                "bronze_gate": gate_result,
                "silver": None,
            }

        if stage == "bronze":
            return {
                "status": self._bronze_status(bronze_result),
                "snapshot_id": snapshot_id,
                "recovery": recovery,
                "bronze": bronze_result,
                "bronze_gate": gate_result,
                "silver": None,
            }

        if lease_guard is not None:
            lease_guard()
        silver_result, expected_ids = self._run_silver(snapshot_id, lease_guard)
        silver_identity = self._validate_silver_identity(
            silver_result, snapshot_id, expected_ids
        )
        silver_ok = (
            self._silver_succeeded(silver_result)
            and silver_identity["status"] == "SUCCESS"
        )
        return {
            "status": self._silver_status(silver_result) if silver_ok else "FAILED",
            "snapshot_id": snapshot_id,
            "recovery": recovery,
            "bronze": bronze_result,
            "bronze_gate": gate_result,
            "silver_identity": silver_identity,
            "silver": silver_result,
        }

    @staticmethod
    def _bronze_status(bronze_result):
        statuses = [
            result.get("status")
            for result in bronze_result.values()
            if isinstance(result, dict)
        ]
        if any(
            status not in {"SUCCESS", "SUCCESS_WITH_REJECTIONS"} for status in statuses
        ):
            return "FAILED"
        return (
            "SUCCESS_WITH_REJECTIONS"
            if "SUCCESS_WITH_REJECTIONS" in statuses
            else "SUCCESS"
        )

    @staticmethod
    def _silver_status(silver_result):
        results = (
            [silver_result]
            if "status" in silver_result
            else [item for item in silver_result.values() if isinstance(item, dict)]
        )
        return (
            "SUCCESS_WITH_REJECTIONS"
            if any(item.get("status") == "SUCCESS_WITH_REJECTIONS" for item in results)
            else "SUCCESS"
        )

    def _run_bronze_jobs(
        self,
        mode,
        load_date,
        resume_load_ids,
        result_callback=None,
        lease_guard=None,
    ):
        combined: dict[str, dict] = {}
        for job in self.bronze_jobs:
            if lease_guard is not None:
                lease_guard()
            result = self._invoke_bronze(
                job, mode, load_date, resume_load_ids, lease_guard
            )
            if isinstance(result, dict):
                combined.update(result)
                if result_callback is not None:
                    result_callback(result)
        return combined

    @staticmethod
    def _invoke_bronze(job, mode, load_date, resume_load_ids, lease_guard=None):
        if resume_load_ids and hasattr(job, "resume"):
            run = (
                job.resume_with_lease_guard
                if lease_guard is not None and hasattr(job, "resume_with_lease_guard")
                else job.resume
            )
            args = (resume_load_ids,)
        else:
            run = (
                job.run_with_lease_guard
                if lease_guard is not None and hasattr(job, "run_with_lease_guard")
                else job.run
            )
            args = ()
        parameters = inspect.signature(run).parameters
        kwargs = {"mode": mode, "load_date": load_date}
        if not args and "resume_load_ids" in parameters:
            kwargs["resume_load_ids"] = resume_load_ids
        if "lease_guard" in parameters:
            kwargs["lease_guard"] = lease_guard
        return run(*args, **kwargs)

    def _run_silver(self, snapshot_id, lease_guard=None):
        """Run Silver for one Bronze snapshot.

        Returns ``(silver_result, expected_ids)``. When the Silver job accepts
        ``source_snapshot_id`` it gets a fresh run/load identity per attempt,
        so a rerun of an already published snapshot never reuses the live
        Silver candidate schema. Older jobs keep run_id = load_id = snapshot.
        """
        run = self.silver_job.run
        parameters = inspect.signature(run).parameters
        if "run_id" in parameters and "load_id" in parameters:
            if "source_snapshot_id" in parameters:
                expected_ids = {"run_id": str(uuid4()), "load_id": str(uuid4())}
                kwargs = {**expected_ids, "source_snapshot_id": snapshot_id}
            else:
                expected_ids = {"run_id": snapshot_id, "load_id": snapshot_id}
                kwargs = dict(expected_ids)
            if "lease_guard" in parameters:
                kwargs["lease_guard"] = lease_guard
            return run(**kwargs), expected_ids
        return run(), {"run_id": snapshot_id, "load_id": snapshot_id}

    @staticmethod
    def _annotate_snapshot(bronze_result, snapshot_id):
        annotated = {}
        for target, result in bronze_result.items():
            if isinstance(result, dict):
                annotated[target] = {
                    **result,
                    "snapshot_id": result.get("snapshot_id", snapshot_id),
                    "source_run_id": result.get("run_id"),
                    "source_load_id": result.get("load_id"),
                }
            else:
                annotated[target] = result
        return annotated

    @staticmethod
    def _validate_silver_identity(silver_result, snapshot_id, expected_ids=None):
        expected_ids = expected_ids or {"run_id": snapshot_id, "load_id": snapshot_id}
        failures = []
        if not isinstance(silver_result, dict):
            failures.append("Silver result is not a mapping")
            return {
                "status": "FAILED",
                "snapshot_id": snapshot_id,
                "failures": failures,
            }
        results = (
            [silver_result]
            if "status" in silver_result
            else [item for item in silver_result.values() if isinstance(item, dict)]
        )
        if not results:
            failures.append("Silver returned no table results")
        for result in results:
            if result.get("run_id") != expected_ids["run_id"]:
                failures.append(
                    f"Silver run_id mismatch: expected={expected_ids['run_id']}, "
                    f"found={result.get('run_id')}"
                )
            if result.get("load_id") != expected_ids["load_id"]:
                failures.append(
                    f"Silver load_id mismatch: expected={expected_ids['load_id']}, "
                    f"found={result.get('load_id')}"
                )
            if (
                "source_snapshot_id" in result
                and result.get("source_snapshot_id") != snapshot_id
            ):
                failures.append(
                    f"Silver source_snapshot_id mismatch: expected={snapshot_id}, "
                    f"found={result.get('source_snapshot_id')}"
                )
        return {
            "status": "SUCCESS" if not failures else "FAILED",
            "snapshot_id": snapshot_id,
            "failures": failures,
            "table_count": len(results),
        }

    def _silver_succeeded(self, silver_result) -> bool:
        if not isinstance(silver_result, dict):
            return False
        results = (
            [silver_result]
            if "status" in silver_result
            else [item for item in silver_result.values() if isinstance(item, dict)]
        )
        return bool(results) and all(
            item.get("status") in self.allowed_silver_statuses for item in results
        )

    @staticmethod
    def _failed_result(snapshot_id: str, message: str) -> dict[str, object]:
        return {
            "status": "FAILED",
            "snapshot_id": snapshot_id,
            "recovery": True,
            "bronze": {},
            "bronze_gate": {"status": "FAILED", "failures": [message]},
            "silver_identity": None,
            "silver": None,
        }
