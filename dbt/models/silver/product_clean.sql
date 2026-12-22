-- One row per key: the newest load wins, as in the Python Silver.
select distinct on ("ProductID")
    "ProductID" as product_id,
    trim("Name") as product_name,
    "ProductNumber" as product_number,
    "ProductLine" as product_line,
    "Class" as class,
    "Style" as style,
    "ListPrice"::numeric as list_price,
    "StandardCost"::numeric as standard_cost,
    "SafetyStockLevel"::integer as safety_stock_level,
    "ReorderPoint"::integer as reorder_point,
    "DiscontinuedDate" is not null as is_discontinued,
    _source_system,
    _load_date,
    _record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from {{ source("bronze", "product") }}
order by "ProductID", _load_date desc nulls last, _record_hash desc nulls last
