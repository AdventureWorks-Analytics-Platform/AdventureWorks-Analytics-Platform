import logging

from src.jobs.platform_bootstrap import PlatformBootstrapJob
from src.features.Sales_Performance.jobs.sales_bronze_ingestion_job import (
    SalesBronzeIngestionJob,
)
from src.features.Person.jobs.person_bronze_job import PersonBronzeJob
from src.features.Production.jobs.production_bronze_job import ProductionBronzeJob
from src.app.bronze_to_silver_pipeline import BronzeToSilverPipeline
from src.app.pipeline_runner import PipelineRunner
from src.features.Sales_Performance.jobs.sales_silver_job import SalesSilverJob
from src.shared.ingestion.postgres_publish_service import (
    PostgresSilverPublishService,
    PostgresSilverStagingWriter,
    build_silver_sql_dedup_kwargs,
)
from scripts.warehouse.postgres.gold.sales_gold_load import _build_default_gold_job
from src.shared.services.connection_health_service import ConnectionHealthService
from src.core.settings import Settings, get_settings
from src.shared.observability.structured_logging import emit_event


class SilverGoldPipeline:
    """Run Gold only after every Silver table passes its publication gate."""

    _allowed_silver_statuses = {"SUCCESS", "SUCCESS_WITH_REJECTIONS"}

    def __init__(self, silver_job, gold_job, logger=None):
        self.silver_job = silver_job
        self.gold_job = gold_job
        self.logger = logger or logging.getLogger(__name__)

    @staticmethod
    def _table_results(silver_result):
        if not isinstance(silver_result, dict):
            return ()
        if "status" in silver_result:
            return (silver_result,)
        return tuple(
            result for result in silver_result.values() if isinstance(result, dict)
        )

    def _summary(self, silver_result, status, gold_called):
        table_results = self._table_results(silver_result)
        return {
            "event": "stage.completed",
            "stage": "silver_gate",
            "status": status,
            "table_count": len(table_results),
            "rows_read": sum(result.get("rows_read", 0) for result in table_results),
            "rows_written": sum(
                result.get("rows_written", 0) for result in table_results
            ),
            "rows_rejected": sum(
                result.get("rows_rejected", 0) for result in table_results
            ),
            "rows_deduplicated": sum(
                result.get("rows_deduplicated", 0) for result in table_results
            ),
            "gold_called": gold_called,
        }

    def run(self):
        silver_result = self.silver_job.run()
        table_results = self._table_results(silver_result)
        silver_ok = bool(table_results) and all(
            result.get("status") in self._allowed_silver_statuses
            for result in table_results
        )
        gate_status = "SUCCESS" if silver_ok else "FAILED"
        summary = self._summary(silver_result, gate_status, False)
        first_table = table_results[0] if table_results else {}
        emit_event(
            self.logger,
            logging.INFO if silver_ok else logging.ERROR,
            "stage.completed" if silver_ok else "stage.failed",
            run_id=first_table.get("run_id"),
            load_id=first_table.get("load_id"),
            stage="silver_gate",
            status=gate_status,
            table_count=summary["table_count"],
            rows_read=summary["rows_read"],
            rows_written=summary["rows_written"],
            rows_rejected=summary["rows_rejected"],
            rows_deduplicated=summary["rows_deduplicated"],
        )

        if not silver_ok:
            return {
                "status": "FAILED",
                "silver": silver_result,
                "gold": None,
                "gold_called": False,
                "summary": summary,
            }

        gold_result = self.gold_job.run()
        summary = self._summary(silver_result, "SUCCESS", True)
        return {
            "status": "SUCCESS",
            "silver": silver_result,
            "gold": gold_result,
            "gold_called": True,
            "summary": summary,
        }


class App:
    """Application bootstrap and orchestration entry point."""

    def __init__(
        self,
        bootstrap_job=None,
        health_service=None,
        bronze_job=None,
        settings: Settings | None = None,
    ):
        self.settings = settings or get_settings()
        self.bootstrap_job = bootstrap_job or PlatformBootstrapJob(self.settings)
        self.health_service = health_service or ConnectionHealthService(self.settings)
        self.bronze_job = bronze_job or SalesBronzeIngestionJob(self.settings)
        silver_staging_writer = PostgresSilverStagingWriter(self.settings)
        silver_job = SalesSilverJob(
            settings=self.settings,
            staging_writer=silver_staging_writer,
            publish_service=PostgresSilverPublishService(self.settings),
            **build_silver_sql_dedup_kwargs(self.settings),
        )
        self.bronze_to_silver_pipeline = BronzeToSilverPipeline(
            bronze_jobs=(
                self.bronze_job,
                PersonBronzeJob(self.settings),
                ProductionBronzeJob(self.settings),
            ),
            silver_job=silver_job,
            settings=self.settings,
        )
        self.gold_pipeline = _build_default_gold_job(self.settings)
        self.pipeline_runner = PipelineRunner(
            health_service=self.health_service,
            bootstrap_job=self.bootstrap_job,
            bronze_to_silver_pipeline=self.bronze_to_silver_pipeline,
            gold_pipeline=self.gold_pipeline,
            settings=self.settings,
        )
        self._running = False

    def run(self):
        """Run the application workflow using job and service classes."""
        self._running = True
        runner = getattr(self, "pipeline_runner", None)
        if runner is None:
            runner = PipelineRunner(
                health_service=self.health_service,
                bootstrap_job=self.bootstrap_job,
                bronze_to_silver_pipeline=self.bronze_to_silver_pipeline,
                gold_pipeline=getattr(self, "gold_pipeline", None),
                settings=getattr(self, "settings", None),
            )
        result = runner.run(mode="full")
        return {
            **result,
            "status": (
                "ok"
                if result["status"] in {"SUCCESS", "SUCCESS_WITH_REJECTIONS"}
                else "degraded"
            ),
        }
