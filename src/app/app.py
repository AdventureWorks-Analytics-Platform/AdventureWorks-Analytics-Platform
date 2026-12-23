from src.jobs.platform_bootstrap import PlatformBootstrapJob
from src.features.Sales_Performance.jobs.sales_bronze_ingestion_job import (
    SalesBronzeIngestionJob,
)
from src.features.Person.jobs.person_bronze_job import PersonBronzeJob
from src.features.Production.jobs.production_bronze_job import ProductionBronzeJob
from src.features.Purchasing.jobs.purchasing_bronze_job import PurchasingBronzeJob
from src.app.bronze_to_silver_pipeline import BronzeToSilverPipeline
from src.app.pipeline_runner import PipelineRunner
from src.shared.ingestion.dbt_jobs import DbtGoldJob, DbtSilverJob
from src.shared.ingestion.audit_service import PostgresAuditService
from src.shared.ingestion.postgres_run_cleanup import PostgresRunCleanup
from src.shared.services.connection_health_service import ConnectionHealthService
from src.core.settings import Settings, get_settings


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
        self.bronze_to_silver_pipeline = BronzeToSilverPipeline(
            bronze_jobs=(
                self.bronze_job,
                PersonBronzeJob(self.settings),
                ProductionBronzeJob(self.settings),
                PurchasingBronzeJob(self.settings),
            ),
            silver_job=DbtSilverJob(self.settings),
            settings=self.settings,
        )
        self.gold_pipeline = DbtGoldJob(self.settings)
        self.pipeline_runner = PipelineRunner(
            health_service=self.health_service,
            bootstrap_job=self.bootstrap_job,
            bronze_to_silver_pipeline=self.bronze_to_silver_pipeline,
            gold_pipeline=self.gold_pipeline,
            settings=self.settings,
            version_cleanup=PostgresRunCleanup(self.settings),
            run_audit=PostgresAuditService(self.settings),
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
