from src.features.Sales_Performance.jobs.sales_gold_job import (
    GOLD_TABLE_SPECS,
    GoldConstraintManager,
    GoldExecutionIdentity,
    GoldPublishService,
)
from tests.test_gold_validation import _frames


def test_same_silver_snapshot_rerun_gets_new_run_and_version_without_duplicate_rows():
    service = GoldPublishService(GoldConstraintManager())

    first_identity = GoldExecutionIdentity.create("pipeline-rerun-1", "silver-same")
    first = service.prepare(_frames(), first_identity, GOLD_TABLE_SPECS)
    first_result = service.publish(first, first_identity)

    second_identity = GoldExecutionIdentity.create("pipeline-rerun-2", "silver-same")
    second = service.prepare(_frames(), second_identity, GOLD_TABLE_SPECS)
    second_result = service.publish(second, second_identity)

    assert first_result["gold_version"] != second_result["gold_version"]
    assert first_identity.gold_run_id != second_identity.gold_run_id
    assert second_identity.source_snapshot_id == "silver-same"
    assert second_result["previous_version"] == first_result["gold_version"]
    assert len(second["candidate"]["frames"]["fact_sales"]) == 1
    assert second["candidate"]["frames"]["fact_sales"][
        "sales_order_detail_id"
    ].is_unique
