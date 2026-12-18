from datetime import date

import pandas as pd

from src.features.Sales_Performance.jobs.sales_gold_job import (
    GOLD_TABLE_SPECS,
    GoldExecutionIdentity,
    GoldIntegrityValidator,
)


def _dimensions():
    return {
        "dim_date": pd.DataFrame(
            {
                "date_id": [20200101],
                "full_date": [date(2020, 1, 1)],
                "year_number": [2020],
                "quarter_number": [1],
                "month_number": [1],
                "month_name": ["January"],
                "day_number": [1],
                "is_weekend": [False],
            }
        ),
        "dim_customer": pd.DataFrame(
            {
                "customer_id": [1],
                "customer_name": ["Customer"],
                "person_id": [1],
                "customer_type": ["INDIVIDUAL"],
                "customer_name_source": ["PERSON"],
                "store_id": [1],
                "territory_id": [1],
                "account_number": ["A1"],
            }
        ),
        "dim_product": pd.DataFrame(
            {
                "product_id": [1],
                "product_name": ["Product"],
                "product_number": ["P1"],
                "product_line": ["R"],
                "product_class": ["H"],
                "product_style": ["U"],
                "list_price": [10.0],
                "standard_cost": [5.0],
                "is_discontinued": [False],
            }
        ),
        "dim_territory": pd.DataFrame(
            {
                "territory_id": [1],
                "territory_name": ["West"],
                "country_region_code": ["US"],
                "territory_group": ["NA"],
            }
        ),
        "dim_salesperson": pd.DataFrame(
            {
                "salesperson_id": [1],
                "business_entity_id": [1],
                "territory_id": [1],
                "sales_quota": [100.0],
                "bonus": [10.0],
                "commission_pct": [0.1],
                "salesperson_name": ["Seller"],
            }
        ),
    }


def _fact(**overrides):
    row = {
        "sales_order_detail_id": 10,
        "sales_order_id": 1,
        "order_date_id": 20200101,
        "customer_id": 1,
        "product_id": 1,
        "territory_id": 1,
        "salesperson_id": None,
        "order_qty": 2,
        "unit_price": 10.0,
        "discount_amount": 2.0,
        "line_total": 18.0,
        "net_sales": 18.0,
    }
    row.update(overrides)
    return pd.DataFrame([row])


def _identity():
    return GoldExecutionIdentity.create("pipeline-1", "silver-1")


def _frames(fact=None):
    frames = _dimensions()
    frames["fact_sales"] = fact if fact is not None else _fact()
    return frames


def test_integrity_validator_passes_valid_candidate_and_zero_baseline():
    report = GoldIntegrityValidator(
        silver_kpi_baseline={
            "total_revenue": 18,
            "total_orders": 1,
            "total_line_items": 1,
            "total_units": 2,
            "discount_amount": 2,
            "customer_count": 1,
        }
    )(_frames(), GOLD_TABLE_SPECS, _identity())

    assert report["validation_passed"] is True
    assert report["kpi_passed"] is True
    assert report["orphan_counts"] == {}


def test_integrity_validator_rejects_duplicate_orphan_and_required_nulls():
    fact = pd.concat([_fact(), _fact(sales_order_detail_id=10)], ignore_index=True)
    fact.loc[0, "customer_id"] = 999
    fact.loc[1, "order_date_id"] = None

    report = GoldIntegrityValidator()(_frames(fact), GOLD_TABLE_SPECS, _identity())

    assert report["validation_passed"] is False
    assert report["duplicate_counts"]["fact_sales"] == 1
    assert report["orphan_counts"]["customer_id"] == 1
    assert any("required NULL" in issue for issue in report["issues"])


def test_integrity_validator_rejects_measure_and_kpi_mismatch():
    report = GoldIntegrityValidator(silver_kpi_baseline={"total_revenue": 100})(
        _frames(_fact(discount_amount=1.0, net_sales=19.0)),
        GOLD_TABLE_SPECS,
        _identity(),
    )

    assert report["validation_passed"] is False
    assert report["kpi_passed"] is False
    assert any("discount_amount" in issue for issue in report["issues"])
    assert any("KPI mismatch" in issue for issue in report["issues"])


def test_zero_kpi_baseline_requires_zero_candidate():
    report = GoldIntegrityValidator(silver_kpi_baseline={"total_revenue": 0})(
        _frames(), GOLD_TABLE_SPECS, _identity()
    )

    assert report["kpi_passed"] is False
    assert report["validation_passed"] is False
