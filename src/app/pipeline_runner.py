from __future__ import annotations

from datetime import datetime, timezone
import logging
import inspect
from collections.abc import Callable
from time import perf_counter
from typing import Any
from uuid import uuid4

from src.shared.connectors.postgres_connector import reuse_connections
from src.shared.ingestion.ingestion_models import IngestionStatus, RunAudit
from src.shared.observability.structured_logging import emit_event
from src.shared.ingestion.postgres_writer_lease import (
    PostgresWriterLease,
    WriterLeaseError,
    WriterLeaseLostError,
)


class PipelineRunner:
    """Coordinate the canonical Bronze-to-Gold pipeline stages and gates."""

    stage_order = ("settings", "health", "bootstrap", "bronze", "silver", "gold")

    def __init__(
        self,
        health_service: Any,
        bootstrap_job: Any,
        bronze_to_silver_pipeline: Any,
        gold_pipeline: Any | None = None,
        settings: Any | None = None,
        reporter: Any | None = None,
        clock=perf_counter,
        writer_lease: PostgresWriterLease | None = None,
        version_cleanup: Any | None = None,
        run_audit: Any | None = None,
    ):
        self.health_service = health_service
        self.bootstrap_job = bootstrap_job
        self.bronze_to_silver_pipeline = bronze_to_silver_pipeline
        self.gold_pipeline = gold_pipeline
        self.settings = settings
        self.reporter = reporter
        self.clock = clock
        self.version_cleanup = version_cleanup
        self.run_audit = run_audit
        self.writer_lease = (
            writer_lease
            if writer_lease is not None
            else PostgresWriterLease(settings=settings)
        )

    valid_modes = {"full"}
    valid_stages = {"full", "bronze", "silver", "gold"}
    success_statuses = {"SUCCESS", "SUCCESS_WITH_REJECTIONS"}

    def run(self, *args, **kwargs) -> dict[str, object]:
        """Run the pipeline and leave one row per run in the run audit."""
        with reuse_connections():
            return self._run_audited(*args, **kwargs)

    def _run_audited(self, *args, **kwargs) -> dict[str, object]:
        started_at = datetime.now(timezone.utc)
        stage = str(kwargs.get("stage", args[1] if len(args) > 1 else "full"))
        try:
            result = self._run(*args, **kwargs)
        except Exception as exc:
            self._record_run(
                {
                    "run_id": str(uuid4()),
                    "mode": kwargs.get("mode", args[0] if args else "full"),
                    "status": "FAILED",
                    "started_at": started_at.isoformat(),
                    "failed_stage": "runner",
                    "error_type": type(exc).__name__,
                    "error_message": str(exc),
                },
                stage,
            )
            raise
        self._record_run(result, stage)
        return result

    def _record_run(self, result: dict[str, Any], stage: str) -> None:
        """Best effort: an audit write must never change the run's outcome."""
        if self.run_audit is None:
            return
        failed_stage = result.get("failed_stage")
        message = result.get("error_message")
        if failed_stage and not message:
            stage_result = result.get(failed_stage)
            if isinstance(stage_result, dict):
                message = stage_result.get("error_message") or stage_result.get("error")
        if failed_stage:
            message = f"{failed_stage}: {message or 'failed'}"
        try:
            self.run_audit.record_run(
                RunAudit(
                    run_id=str(result["run_id"]),
                    # Airflow runs one stage per task: say which one this row is.
                    pipeline_name=(
                        "adventureworks"
                        if stage == "full"
                        else f"adventureworks.{stage}"
                    ),
                    mode=str(result.get("mode") or "full"),
                    status=IngestionStatus(result["status"]),
                    started_at=datetime.fromisoformat(str(result["started_at"])),
                    finished_at=datetime.now(timezone.utc),
                    error_count=1 if failed_stage else 0,
                    error_type=result.get("error_type")
                    or (f"{str(failed_stage).title()}Error" if failed_stage else None),
                    error_message=message,
                )
            )
        except Exception as exc:
            emit_event(
                logging.getLogger(__name__),
                logging.WARNING,
                "run_audit.failed",
                run_id=result.get("run_id"),
                stage="audit",
                status="FAILED",
                error_type=type(exc).__name__,
            )

    def _run(
        self,
        mode: str = "full",
        stage: str = "full",
        recovery_snapshot: dict[str, object] | None = None,
        recovery_snapshot_id: str | None = None,
        source_snapshot_id: str | None = None,
        lease_owner_id: str | None = None,
    ) -> dict[str, object]:
        started_at = datetime.now(timezone.utc)
        started_clock = self.clock()
        owner_id = str(uuid4()) if lease_owner_id is None else lease_owner_id
        recovery = recovery_snapshot is not None or recovery_snapshot_id is not None
        requested_stages = ["bronze", "silver"] if stage == "full" else [stage]
        if stage == "full" and self.gold_pipeline is not None:
            requested_stages.append("gold")
        if recovery and lease_owner_id is None:
            # The snapshot manifest is bound to the writer that built Bronze;
            # a fresh owner id can never match it.
            return self._with_lease_owner(
                self._result(
                    str(uuid4()),
                    mode,
                    requested_stages,
                    started_at,
                    started_clock,
                    health={"status": "not_checked"},
                    bootstrap=None,
                    pipeline=None,
                    gold=None,
                    failed_stage="configuration",
                    status="FAILED",
                    error=(
                        "snapshot recovery requires --lease-owner-id: use the "
                        "lease_owner_id reported by the failed run (or "
                        "bronze.pipeline_snapshot_manifest.lease_owner_id)"
                    ),
                ),
                None,
            )
        try:
            release_on_exit = self._take_lease(owner_id, lease_owner_id, recovery)
        except Exception as exc:
            # Lease conflicts and an unreachable lease store (for example
            # PostgreSQL down) must both produce a structured FAILED result
            # instead of crashing the runner before any report is written.
            return self._with_lease_owner(
                self._result(
                    str(uuid4()),
                    mode,
                    requested_stages,
                    started_at,
                    started_clock,
                    health={"status": "not_checked"},
                    bootstrap=None,
                    pipeline=None,
                    gold=None,
                    failed_stage="lock",
                    status="FAILED",
                    error=str(exc),
                ),
                owner_id,
            )

        heartbeat = self.writer_lease.start_heartbeat(owner_id)
        heartbeat.start()
        try:
            heartbeat.assert_owned()
            result = self._run_pipeline(
                mode,
                stage,
                recovery_snapshot,
                recovery_snapshot_id,
                source_snapshot_id,
                owner_id,
                heartbeat.assert_owned,
            )
            self._with_lease_owner(result, owner_id)
            heartbeat.stop()
            heartbeat.assert_owned()
        except Exception as run_error:
            heartbeat.stop()
            if release_on_exit:
                try:
                    self.writer_lease.release(owner_id)
                except Exception as release_error:
                    raise RuntimeError(
                        f"pipeline failed ({run_error}) and its writer lease "
                        f"{owner_id!r} could not be released: {release_error}"
                    ) from release_error
            raise

        if release_on_exit and not self.writer_lease.release(owner_id):
            raise WriterLeaseError(
                f"pipeline writer lease for {owner_id!r} disappeared before release"
            )
        return result

    def _take_lease(
        self, owner_id: str, external_owner_id: str | None, recovery: bool
    ) -> bool:
        """Acquire or reuse the writer lease; return True if this run owns its
        release.

        - No external owner: acquire a fresh lease, release it at the end.
        - External owner (orchestrator): renew it, never release it.
        - Recovery run whose lease was released or has expired (including an
          expired row still held by the same owner, e.g. after a crash):
          renewing fails, so take the lease over with the same owner id
          (acquire only succeeds when no other live owner holds it) and
          release it at the end.
        """
        if external_owner_id is None:
            self.writer_lease.acquire(owner_id)
            return True
        try:
            self.writer_lease.renew(owner_id)
            return False
        except WriterLeaseLostError:
            if not recovery:
                raise
        self.writer_lease.acquire(owner_id)
        emit_event(
            logging.getLogger(__name__),
            logging.WARNING,
            "lease.taken_over",
            stage="lock",
            lease_owner_id=owner_id,
        )
        return True

    @staticmethod
    def _with_lease_owner(result, owner_id):
        """Report the writer-lease owner so a recovery run can reuse it."""
        if isinstance(result, dict):
            result["lease_owner_id"] = owner_id
            emit_event(
                logging.getLogger(__name__),
                logging.INFO,
                "pipeline.lease",
                run_id=result.get("run_id"),
                stage="lock",
                lease_owner_id=owner_id,
                snapshot_id=result.get("snapshot_id"),
                status=result.get("status"),
            )
        return result

    def _run_pipeline(
        self,
        mode: str,
        stage: str,
        recovery_snapshot: dict[str, object] | None,
        recovery_snapshot_id: str | None,
        source_snapshot_id: str | None,
        lease_owner_id: str,
        lease_guard: Callable[[], None],
    ) -> dict[str, object]:
        logger = logging.getLogger(__name__)
        started_at = datetime.now(timezone.utc)
        started_clock = self.clock()
        run_id = str(uuid4())
        requested_stages = ["bronze", "silver"] if stage == "full" else [stage]
        if stage == "full" and self.gold_pipeline is not None:
            requested_stages.append("gold")
        emit_event(
            logger,
            logging.INFO,
            "pipeline.started",
            run_id=run_id,
            pipeline_name="adventureworks",
            mode=mode,
            stage="pipeline",
        )
        if mode not in self.valid_modes or stage not in self.valid_stages:
            return self._result(
                run_id,
                mode,
                requested_stages,
                started_at,
                started_clock,
                health={"status": "ok"},
                bootstrap=None,
                pipeline=None,
                gold=None,
                failed_stage="configuration",
                status="FAILED",
                error=f"unsupported mode/stage: mode={mode}, stage={stage}",
            )
        if stage == "silver" and not recovery_snapshot and not recovery_snapshot_id:
            return self._result(
                run_id,
                mode,
                requested_stages,
                started_at,
                started_clock,
                health={"status": "ok"},
                bootstrap=None,
                pipeline=None,
                gold=None,
                failed_stage="configuration",
                status="FAILED",
                error="standalone silver requires recovery_snapshot",
            )
        if stage == "gold" and not source_snapshot_id:
            return self._result(
                run_id,
                mode,
                requested_stages,
                started_at,
                started_clock,
                health={"status": "ok"},
                bootstrap=None,
                pipeline=None,
                gold=None,
                failed_stage="configuration",
                status="FAILED",
                error="standalone gold requires source_snapshot_id",
            )
        if stage == "gold" and self.gold_pipeline is None:
            return self._result(
                run_id,
                mode,
                requested_stages,
                started_at,
                started_clock,
                health={"status": "ok"},
                bootstrap=None,
                pipeline=None,
                gold=None,
                failed_stage="configuration",
                status="FAILED",
                error="gold stage is not configured",
            )
        settings_check = None
        validate_settings = getattr(self.health_service, "validate_settings", None)
        if callable(validate_settings):
            emit_event(
                logger, logging.INFO, "stage.started", run_id=run_id, stage="settings"
            )
            settings_check = validate_settings()
            if settings_check.get("status") != "ok":
                return self._result(
                    run_id,
                    mode,
                    requested_stages,
                    started_at,
                    started_clock,
                    health={"status": "not_checked", "phase": "pre_bootstrap"},
                    bootstrap=None,
                    pipeline=None,
                    gold=None,
                    failed_stage="settings",
                    status="FAILED",
                    error=self._readiness_error(settings_check),
                    settings=settings_check,
                )
        emit_event(logger, logging.INFO, "stage.started", run_id=run_id, stage="health")
        check_health = self.health_service.check_all
        if stage in {"silver", "gold"}:
            # These read only the warehouse, so they can run with SQL Server off.
            check_health = getattr(self.health_service, "check_warehouse", check_health)
        health = check_health()
        if health.get("status") != "ok":
            return self._result(
                run_id,
                mode,
                requested_stages,
                started_at,
                started_clock,
                health=health,
                bootstrap=None,
                pipeline=None,
                gold=None,
                failed_stage="health",
                status="FAILED",
                settings=settings_check,
            )

        emit_event(
            logger, logging.INFO, "stage.started", run_id=run_id, stage="bootstrap"
        )
        bootstrap = self.bootstrap_job.run()
        readiness = bootstrap.get("readiness")
        post_bootstrap_failed = (
            isinstance(readiness, dict) and readiness.get("status") != "ready"
        )
        if bootstrap.get("status") != "ok" or post_bootstrap_failed:
            return self._result(
                run_id,
                mode,
                requested_stages,
                started_at,
                started_clock,
                health=health,
                bootstrap=bootstrap,
                pipeline=None,
                gold=None,
                failed_stage="bootstrap",
                status="FAILED",
                settings=settings_check,
            )

        pipeline = None
        if stage in {"full", "bronze", "silver"}:
            for pipeline_stage in requested_stages:
                if pipeline_stage in {"bronze", "silver"}:
                    emit_event(
                        logger,
                        logging.INFO,
                        "stage.started",
                        run_id=run_id,
                        stage=pipeline_stage,
                    )
            pipeline = self._run_stage(
                mode,
                stage,
                recovery_snapshot,
                recovery_snapshot_id,
                lease_owner_id,
                self.bronze_to_silver_pipeline,
                run_id,
                lease_guard,
            )
        if pipeline is not None and pipeline.get("status") not in self.success_statuses:
            return self._result(
                run_id,
                mode,
                requested_stages,
                started_at,
                started_clock,
                health=health,
                bootstrap=bootstrap,
                pipeline=pipeline,
                gold=None,
                failed_stage=self._failed_pipeline_stage(pipeline, stage),
                status="FAILED",
                settings=settings_check,
            )

        gold = None
        if stage in {"full", "gold"} and self.gold_pipeline is not None:
            emit_event(
                logger, logging.INFO, "stage.started", run_id=run_id, stage="gold"
            )
            gold = self._run_gold(
                self.gold_pipeline,
                source_snapshot_id or run_id,
                pipeline,
                lease_guard,
                source_snapshot_id=source_snapshot_id,
                lease_owner_id=lease_owner_id,
            )
            if gold.get("status") not in self.success_statuses:
                return self._result(
                    run_id,
                    mode,
                    requested_stages,
                    started_at,
                    started_clock,
                    health=health,
                    bootstrap=bootstrap,
                    pipeline=pipeline,
                    gold=gold,
                    failed_stage="gold",
                    status="FAILED",
                    settings=settings_check,
                )

        cleanup = None
        if stage in {"full", "gold"}:  # once per pipeline, after its last stage
            cleanup = self._clean_old_versions(run_id, lease_guard)
        result = self._result(
            run_id,
            mode,
            requested_stages,
            started_at,
            started_clock,
            health=health,
            bootstrap=bootstrap,
            pipeline=pipeline,
            gold=gold,
            failed_stage=None,
            status=self._overall_status(pipeline, gold),
            settings=settings_check,
        )
        result["cleanup"] = cleanup
        return result

    def _clean_old_versions(self, run_id, lease_guard):
        """Drop superseded versions; the data is already published, so a cleanup
        error is reported but never fails the run."""
        if self.version_cleanup is None:
            return None
        try:
            lease_guard()
            report = {"status": "SUCCESS", **self.version_cleanup.run()}
        except Exception as exc:
            report = {"status": "FAILED", "error": f"{type(exc).__name__}: {exc}"}
        succeeded = report["status"] == "SUCCESS"
        emit_event(
            logging.getLogger(__name__),
            logging.INFO if succeeded else logging.WARNING,
            "cleanup.completed" if succeeded else "cleanup.failed",
            run_id=run_id,
            stage="cleanup",
            status=report["status"],
        )
        return report

    @staticmethod
    def _readiness_error(report):
        failures = [
            check.get("reason", check.get("name", "readiness check failed"))
            for check in report.get("checks", [])
            if check.get("status") != "ok"
        ]
        return "; ".join(failures) or report.get("reason", "readiness check failed")

    @staticmethod
    def _run_stage(
        mode,
        stage,
        recovery_snapshot,
        recovery_snapshot_id,
        lease_owner_id,
        pipeline,
        pipeline_run_id=None,
        lease_guard=None,
    ):
        parameters = inspect.signature(pipeline.run).parameters
        accepts_any = any(
            parameter.kind == inspect.Parameter.VAR_KEYWORD
            for parameter in parameters.values()
        )
        kwargs = {"mode": mode}
        if "stage" in parameters or accepts_any:
            kwargs["stage"] = stage
        if "recovery_snapshot" in parameters or accepts_any:
            kwargs["recovery_snapshot"] = recovery_snapshot
        if "recovery_snapshot_id" in parameters or accepts_any:
            kwargs["recovery_snapshot_id"] = recovery_snapshot_id
        if "lease_owner_id" in parameters or accepts_any:
            kwargs["lease_owner_id"] = lease_owner_id
        if "pipeline_run_id" in parameters or accepts_any:
            kwargs["pipeline_run_id"] = pipeline_run_id
        if "lease_guard" in parameters or accepts_any:
            kwargs["lease_guard"] = lease_guard
        return pipeline.run(**kwargs)

    @classmethod
    def _overall_status(cls, pipeline, gold):
        statuses = []
        for result in (pipeline, gold):
            if isinstance(result, dict):
                statuses.append(result.get("status"))
        return (
            "SUCCESS_WITH_REJECTIONS"
            if "SUCCESS_WITH_REJECTIONS" in statuses
            else "SUCCESS"
        )

    @classmethod
    def _failed_pipeline_stage(cls, pipeline, requested_stage):
        bronze_gate = pipeline.get("bronze_gate")
        if isinstance(bronze_gate, dict) and bronze_gate.get("status") != "SUCCESS":
            return "bronze"

        silver_identity = pipeline.get("silver_identity")
        if (
            isinstance(silver_identity, dict)
            and silver_identity.get("status") != "SUCCESS"
        ):
            return "silver"

        silver_result = pipeline.get("silver")
        if (
            isinstance(silver_result, dict)
            and silver_result.get("status") not in cls.success_statuses
        ):
            return "silver"

        if requested_stage in {"bronze", "silver"}:
            return requested_stage
        return "silver"

    @staticmethod
    def _run_gold(
        gold_pipeline,
        pipeline_snapshot_id,
        pipeline,
        lease_guard=None,
        source_snapshot_id=None,
        lease_owner_id=None,
    ):
        """Invoke Gold with the in-run Silver result, or for a standalone rerun
        with the requested source snapshot so the job loads the published
        Silver metadata itself (and audits any failure)."""
        run = gold_pipeline.run
        parameters = inspect.signature(run).parameters
        kwargs = {}
        accepts_any = any(
            parameter.kind == inspect.Parameter.VAR_KEYWORD
            for parameter in parameters.values()
        )
        standalone = pipeline is None
        if "pipeline_snapshot_id" in parameters or accepts_any:
            kwargs["pipeline_snapshot_id"] = pipeline_snapshot_id
        if standalone and ("source_snapshot_id" in parameters or accepts_any):
            kwargs["source_snapshot_id"] = source_snapshot_id
        elif "silver_result" in parameters or accepts_any:
            pipeline = pipeline or {"snapshot_id": source_snapshot_id}
            kwargs["silver_result"] = {
                "snapshot_id": pipeline.get("snapshot_id"),
                "silver": pipeline.get("silver", {}),
            }
        if "lease_guard" in parameters or accepts_any:
            kwargs["lease_guard"] = lease_guard
        if lease_owner_id is not None and (
            "lease_owner_id" in parameters or accepts_any
        ):
            kwargs["lease_owner_id"] = lease_owner_id
        return run(**kwargs) if kwargs else run()

    def _result(
        self,
        run_id,
        mode,
        requested_stages,
        started_at,
        started_clock,
        *,
        health,
        bootstrap,
        pipeline,
        gold,
        failed_stage,
        status=None,
        error=None,
        settings=None,
    ) -> dict[str, object]:
        finished_at = datetime.now(timezone.utc)
        pipeline = pipeline or {}
        status = status or ("SUCCESS" if failed_stage is None else "FAILED")
        result = {
            "run_id": run_id,
            "pipeline_name": "adventureworks",
            "mode": mode,
            "requested_stages": requested_stages,
            "status": status,
            "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat(),
            "duration_ms": max(0, int((self.clock() - started_clock) * 1000)),
            "failed_stage": failed_stage,
            "error": error,
            "error_message": error,
            "error_type": self._error_type(error, failed_stage),
            "settings": settings,
            "health": health,
            "bootstrap": bootstrap,
            "bronze": pipeline.get("bronze"),
            "bronze_gate": pipeline.get("bronze_gate"),
            "snapshot_id": pipeline.get("snapshot_id"),
            "silver": pipeline.get("silver"),
            "gold": gold if gold is not None else {"status": "NOT_REQUESTED"},
            "stages": self._stage_results(
                settings, health, bootstrap, pipeline, gold, failed_stage
            ),
            "counts": self._layer_counts(pipeline, gold),
            "report_paths": [],
        }
        if self.reporter is not None and hasattr(self.reporter, "attach"):
            self.reporter.attach(result)
        logger = logging.getLogger(__name__)
        for stage_result in result["stages"]:
            stage_status = stage_result["status"]
            if stage_status in {None, "NOT_REQUESTED"}:
                continue
            succeeded = stage_status in self.success_statuses
            stage_detail = stage_result["result"]
            stage_counts = result["counts"].get(stage_result["stage"], {})
            emit_event(
                logger,
                logging.INFO if succeeded else logging.ERROR,
                "stage.completed" if succeeded else "stage.failed",
                run_id=run_id,
                stage=stage_result["stage"],
                status=stage_status,
                duration_ms=(
                    stage_detail.get("duration_ms")
                    if isinstance(stage_detail, dict)
                    and isinstance(stage_detail.get("duration_ms"), int)
                    else None
                ),
                rows_read=stage_counts.get("rows_read"),
                rows_written=stage_counts.get("rows_written"),
                rows_rejected=stage_counts.get("rows_rejected"),
                error_type=(
                    self._error_type(error, failed_stage)
                    if stage_result["failed"]
                    else None
                ),
            )
        emit_event(
            logger,
            logging.INFO if status in self.success_statuses else logging.ERROR,
            (
                "pipeline.completed"
                if status in self.success_statuses
                else "pipeline.failed"
            ),
            run_id=run_id,
            pipeline_name="adventureworks",
            mode=mode,
            stage="pipeline",
            status=status,
            failed_stage=failed_stage,
            error_type=self._error_type(error, failed_stage),
            duration_ms=result["duration_ms"],
        )
        return result

    @classmethod
    def _stage_results(cls, settings, health, bootstrap, pipeline, gold, failed_stage):
        results = []
        for stage, value in (
            ("settings", settings),
            ("health", health),
            ("bootstrap", bootstrap),
        ):
            if value is None:
                continue
            status = value.get("status") if isinstance(value, dict) else None
            if stage == "settings" and status == "ok":
                status = "SUCCESS"
            elif stage in {"health", "bootstrap"} and status == "ok":
                status = "SUCCESS"
            results.append(cls._stage_entry(stage, status, value, failed_stage))
        if isinstance(pipeline, dict):
            bronze_gate = pipeline.get("bronze_gate")
            bronze_status = cls._nested_status(pipeline.get("bronze"))
            if isinstance(bronze_gate, dict) and bronze_gate.get("status") != "SUCCESS":
                bronze_status = "FAILED"
            results.append(
                cls._stage_entry(
                    "bronze",
                    bronze_status,
                    pipeline.get("bronze"),
                    failed_stage,
                )
            )
            silver_result = pipeline.get("silver")
            results.append(
                cls._stage_entry(
                    "silver",
                    cls._nested_status(silver_result),
                    silver_result,
                    failed_stage,
                )
            )
        if gold is not None:
            results.append(
                cls._stage_entry("gold", gold.get("status"), gold, failed_stage)
            )
        return results

    @staticmethod
    def _stage_entry(stage, status, value, failed_stage):
        if status == "ok":
            status = "SUCCESS"
        return {
            "stage": stage,
            "status": status or "NOT_REQUESTED",
            "failed": stage == failed_stage,
            "result": value,
        }

    @classmethod
    def _nested_status(cls, value):
        if not isinstance(value, dict):
            return None
        if "status" in value:
            return value["status"]
        statuses = [
            item.get("status")
            for item in value.values()
            if isinstance(item, dict) and item.get("status") is not None
        ]
        if not statuses:
            return None
        if any(status not in cls.success_statuses for status in statuses):
            return "FAILED"
        if "SUCCESS_WITH_REJECTIONS" in statuses:
            return "SUCCESS_WITH_REJECTIONS"
        return "SUCCESS"

    @classmethod
    def _layer_counts(cls, pipeline, gold):
        """Row counts per layer; a total would count each source row per layer."""
        layers = {}
        for layer, value in (
            ("bronze", pipeline.get("bronze")),
            ("silver", pipeline.get("silver")),
            ("gold", gold),
        ):
            if value:
                counts = {"rows_read": 0, "rows_written": 0, "rows_rejected": 0}
                cls._sum_counts(value, counts)
                layers[layer] = counts
        return layers

    @classmethod
    def _sum_counts(cls, value, counts):
        if isinstance(value, dict):
            for key in counts:
                numeric = value.get(key)
                if isinstance(numeric, (int, float)):
                    counts[key] += numeric
            for nested in value.values():
                if isinstance(nested, (dict, list, tuple)):
                    cls._sum_counts(nested, counts)
        elif isinstance(value, (list, tuple)):
            for nested in value:
                cls._sum_counts(nested, counts)

    @staticmethod
    def _error_type(error, failed_stage):
        if not error:
            return None
        return f"{failed_stage.title()}Error" if failed_stage else "PipelineError"
