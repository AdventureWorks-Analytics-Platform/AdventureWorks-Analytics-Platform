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


PRODUCTION_TABLE_SPECS = (
    TableSpec(
        "Production",
        "Product",
        "bronze",
        "product",
        "ProductID",
        ("ProductID",),
        "ProductID",
    ),
    TableSpec(
        "Production",
        "Location",
        "bronze",
        "location",
        "LocationID",
        ("LocationID",),
        "LocationID",
    ),
    # The key is (ProductID, LocationID); rowguid is the one unique column
    # for the single-column primary key and batch ordering.
    TableSpec(
        "Production",
        "ProductInventory",
        "bronze",
        "product_inventory",
        "rowguid",
        ("rowguid",),
        "rowguid",
    ),
    TableSpec(
        "Production",
        "WorkOrder",
        "bronze",
        "work_order",
        "WorkOrderID",
        ("WorkOrderID",),
        "WorkOrderID",
    ),
    TableSpec(
        "Production",
        "ScrapReason",
        "bronze",
        "scrap_reason",
        "ScrapReasonID",
        ("ScrapReasonID",),
        "ScrapReasonID",
    ),
    TableSpec(
        "Production",
        "ProductCategory",
        "bronze",
        "product_category",
        "ProductCategoryID",
        ("ProductCategoryID",),
        "ProductCategoryID",
    ),
    TableSpec(
        "Production",
        "ProductSubcategory",
        "bronze",
        "product_subcategory",
        "ProductSubcategoryID",
        ("ProductSubcategoryID",),
        "ProductSubcategoryID",
    ),
)


class ProductionBronzeJob(DomainBronzeJob):
    def __init__(self, settings: Settings | None = None):
        super().__init__(
            PRODUCTION_TABLE_SPECS,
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
