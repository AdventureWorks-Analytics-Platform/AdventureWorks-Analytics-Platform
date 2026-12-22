-- One row per key: the newest load wins.
select distinct on ("WorkOrderID")
    "WorkOrderID"::integer as work_order_id,
    "ProductID"::integer as product_id,
    "OrderQty"::integer as order_qty,
    "StockedQty"::integer as stocked_qty,
    "ScrappedQty"::integer as scrapped_qty,
    "StartDate"::date as start_date,
    "EndDate"::date as end_date,
    "DueDate"::date as due_date,
    "ScrapReasonID"::integer as scrap_reason_id,
    _source_system,
    _load_date,
    _record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from {{ source("bronze", "work_order") }}
order by "WorkOrderID", _load_date desc nulls last, _record_hash desc nulls last
