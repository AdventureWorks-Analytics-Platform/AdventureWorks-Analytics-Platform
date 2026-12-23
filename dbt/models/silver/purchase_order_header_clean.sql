-- One row per key: the newest load wins.
select distinct on ("PurchaseOrderID")
    "PurchaseOrderID"::integer as purchase_order_id,
    "VendorID"::integer as vendor_id,
    "Status"::integer as status_code,
    "OrderDate"::date as order_date,
    "ShipDate"::date as ship_date,
    "SubTotal"::numeric as subtotal,
    "TaxAmt"::numeric as tax_amt,
    "Freight"::numeric as freight,
    "TotalDue"::numeric as total_due,
    _source_system,
    _load_date,
    _record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from {{ source("bronze", "purchase_order_header") }}
order by "PurchaseOrderID", _load_date desc nulls last, _record_hash desc nulls last
