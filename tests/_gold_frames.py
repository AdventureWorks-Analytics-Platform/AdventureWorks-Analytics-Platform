"""One valid row per Gold table, shared by the Gold tests."""

from datetime import date

import pandas as pd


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


def _frames(fact=None):
    frames = _dimensions()
    frames["fact_sales"] = fact if fact is not None else _fact()
    return frames
