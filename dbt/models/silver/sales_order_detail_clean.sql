-- One row per key: the newest load wins, as in the Python Silver.
select distinct on ("SalesOrderDetailID")
    "SalesOrderID" as sales_order_id,
    "SalesOrderDetailID" as sales_order_detail_id,
    "ProductID" as product_id,
    "OrderQty" as order_qty,
    "UnitPrice"::numeric as unit_price,
    "UnitPriceDiscount"::numeric as unit_price_discount,
    "LineTotal"::numeric as line_total,
    _source_system,
    _load_date,
    _record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from {{ source("bronze", "sales_order_detail") }}
order by "SalesOrderDetailID", _load_date desc nulls last, _record_hash desc nulls last
