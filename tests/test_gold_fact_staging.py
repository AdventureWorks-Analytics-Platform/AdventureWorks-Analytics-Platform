import pandas as pd
import pytest

from scripts.warehouse.postgres.gold.sales_gold_load import (
    FactBuildError,
    build_fact_sales,
)
from src.features.Sales_Performance.jobs.sales_gold_job import (
    FactBatch,
    build_fact_batch,
    stable_key_batch_query,
)


def _details(ids=(10, 11)):
    return pd.DataFrame(
        {
            "sales_order_id": [1] * len(ids),
            "sales_order_detail_id": list(ids),
            "product_id": list(range(100, 100 + len(ids))),
            "order_qty": [1] * len(ids),
            "unit_price": [10.0] * len(ids),
            "unit_price_discount": [0.0] * len(ids),
            "line_total": [10.0] * len(ids),
        }
    )


def _headers():
    return pd.DataFrame(
        {
            "sales_order_id": [1],
            "order_date": ["2020-01-01"],
            "customer_id": [1],
            "territory_id": [1],
            "salesperson_id": [None],
        }
    )


def test_stable_key_query_uses_inclusive_upper_exclusive_lower_bounds():
    query = stable_key_batch_query(
        "silver.sales_order_detail_clean",
        "sales_order_detail_id",
        10,
        20,
    )

    assert '"sales_order_detail_id" > 10' in query
    assert '"sales_order_detail_id" <= 20' in query
    assert "OFFSET" not in query.upper()


def test_build_fact_batch_preserves_order_and_deterministic_identity():
    first = build_fact_batch(
        _details((11, 10)),
        _headers(),
        batch_number=1,
        lower_bound=0,
        upper_bound=11,
        source_snapshot_id="snapshot-1",
    )
    second = build_fact_batch(
        _details((10, 11)),
        _headers(),
        batch_number=1,
        lower_bound=0,
        upper_bound=11,
        source_snapshot_id="snapshot-1",
    )

    assert first.batch_id == second.batch_id
    assert first.content_hash != second.content_hash
    assert first.dataframe["sales_order_detail_id"].tolist() == [10, 11]


def test_fact_builder_rejects_duplicate_detail_keys_and_missing_headers():
    duplicate_details = _details((10, 10))
    with pytest.raises(FactBuildError, match="not unique"):
        build_fact_sales(duplicate_details, _headers())

    with pytest.raises(FactBuildError, match="Missing required headers"):
        build_fact_sales(_details((10,)), _headers().assign(sales_order_id=[99]))


def test_fact_batch_rejects_keys_outside_stable_bounds():
    with pytest.raises(ValueError, match="outside its upper bound"):
        build_fact_batch(
            _details((10, 11)),
            _headers(),
            batch_number=1,
            lower_bound=0,
            upper_bound=10,
            source_snapshot_id="snapshot-1",
        )


def test_fact_batch_contract_requires_identity_and_ordered_bounds():
    frame = _details((10,))
    with pytest.raises(ValueError, match="identity"):
        FactBatch(frame, 1, 0, 1, "", "hash")
    with pytest.raises(ValueError, match="increasing"):
        FactBatch(frame, 1, 10, 10, "batch", "hash")
