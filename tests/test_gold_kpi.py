from src.features.Sales_Performance.jobs.sales_gold_job import (
    GOLD_TABLE_SPECS,
    GoldExecutionIdentity,
    GoldIntegrityValidator,
)
from tests.test_gold_validation import _fact, _frames


def test_kpi_candidate_within_two_percent_tolerance_passes():
    baseline = {
        "total_revenue": 18.0,
        "total_orders": 1.0,
        "total_line_items": 1.0,
        "total_units": 2.0,
        "discount_amount": 2.0,
        "customer_count": 1.0,
    }
    fact = _fact()
    report = GoldIntegrityValidator(silver_kpi_baseline=baseline)(
        _frames(fact),
        GOLD_TABLE_SPECS,
        GoldExecutionIdentity.create("pipeline-kpi-1", "silver-kpi-1"),
    )

    assert report["kpi_passed"] is True
    assert report["validation_passed"] is True


def test_kpi_candidate_outside_tolerance_blocks_publication():
    report = GoldIntegrityValidator(silver_kpi_baseline={"total_revenue": 100.0})(
        _frames(),
        GOLD_TABLE_SPECS,
        GoldExecutionIdentity.create("pipeline-kpi-2", "silver-kpi-2"),
    )

    assert report["kpi_passed"] is False
    assert report["validation_passed"] is False
    assert any("KPI mismatch" in issue for issue in report["issues"])
