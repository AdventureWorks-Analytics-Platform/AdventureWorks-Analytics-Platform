-- One row per key: the newest load wins.
select distinct on ("PurchaseOrderDetailID")
    "PurchaseOrderDetailID"::integer as purchase_order_detail_id,
    "PurchaseOrderID"::integer as purchase_order_id,
    "ProductID"::integer as product_id,
    "DueDate"::date as due_date,
    "OrderQty"::integer as order_qty,
    "ReceivedQty"::numeric as received_qty,
    "RejectedQty"::numeric as rejected_qty,
    "StockedQty"::numeric as stocked_qty,
    "UnitPrice"::numeric as unit_price,
    "LineTotal"::numeric as line_total,
    _source_system,
    _load_date,
    _record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from {{ source("bronze", "purchase_order_detail") }}
order by "PurchaseOrderDetailID", _load_date desc nulls last, _record_hash desc nulls last
