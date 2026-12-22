-- One row per (product, location): the newest load wins.
select distinct on ("ProductID", "LocationID")
    "ProductID"::integer as product_id,
    "LocationID"::integer as location_id,
    trim("Shelf") as shelf,
    "Bin"::integer as bin,
    "Quantity"::integer as quantity,
    _source_system,
    _load_date,
    _record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from {{ source("bronze", "product_inventory") }}
order by "ProductID", "LocationID", _load_date desc nulls last, _record_hash desc nulls last
