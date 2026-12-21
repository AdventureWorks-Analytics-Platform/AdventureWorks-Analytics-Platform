-- One row per key: the newest load wins, as in the Python Silver.
select distinct on ("SalesOrderID")
    "SalesOrderID" as sales_order_id,
    "OrderDate"::date as order_date,
    "DueDate"::date as due_date,
    "ShipDate"::date as ship_date,
    "CustomerID"::numeric::bigint as customer_id,
    "SalesPersonID"::numeric::bigint as salesperson_id,
    "TerritoryID"::numeric::bigint as territory_id,
    "SubTotal"::numeric as subtotal,
    "TaxAmt"::numeric as tax_amt,
    "Freight"::numeric as freight,
    "TotalDue"::numeric as total_due,
    "OnlineOrderFlag" as is_online_order,
    "Status" as status_code,
    _source_system,
    _load_date,
    _record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from {{ source("bronze", "sales_order_header") }}
order by "SalesOrderID", _load_date desc nulls last, _record_hash desc nulls last
