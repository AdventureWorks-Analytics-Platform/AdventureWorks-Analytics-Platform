from src.core.settings import Settings
from src.features.Sales_Performance.domain.bronze.bronze_loader import BronzeLoader
from src.features.Sales_Performance.domain.bronze.bronze_validator import (
    BronzeValidator,
)
from src.features.Sales_Performance.domain.bronze.sales_extractor import SalesExtractor
from src.shared.ingestion.domain_bronze_job import DomainBronzeJob
from src.shared.ingestion.ingestion_models import TableSpec
from src.shared.ingestion.audit_service import PostgresAuditService
from src.shared.ingestion.quarantine_service import PostgresQuarantineService
from src.shared.ingestion.postgres_publish_service import PostgresPublishService
from src.shared.ingestion.postgres_reconciliation_service import (
    PostgresReconciliationService,
)
from src.shared.ingestion.checkpoint_manager import PostgresCheckpointManager


PURCHASING_TABLE_SPECS = (
    TableSpec(
        "Purchasing",
        "PurchaseOrderHeader",
        "bronze",
        "purchase_order_header",
        "PurchaseOrderID",
        ("PurchaseOrderID",),
        "PurchaseOrderID",
    ),
    TableSpec(
        "Purchasing",
        "PurchaseOrderDetail",
        "bronze",
        "purchase_order_detail",
        "PurchaseOrderDetailID",
        ("PurchaseOrderDetailID",),
        "PurchaseOrderDetailID",
    ),
    TableSpec(
        "Purchasing",
        "Vendor",
        "bronze",
        "vendor",
        "BusinessEntityID",
        ("BusinessEntityID",),
        "BusinessEntityID",
    ),
)


class PurchasingBronzeJob(DomainBronzeJob):
    def __init__(self, settings: Settings | None = None):
        super().__init__(
            PURCHASING_TABLE_SPECS,
            settings=settings,
            extractor_factory=SalesExtractor,
            loader_factory=BronzeLoader,
            validator_factory=BronzeValidator,
            audit_service=PostgresAuditService(settings),
            quarantine_service=PostgresQuarantineService(settings),
            reconciliation_service=PostgresReconciliationService(settings),
            publish_service=PostgresPublishService(settings),
            checkpoint_manager=PostgresCheckpointManager(settings),
        )
