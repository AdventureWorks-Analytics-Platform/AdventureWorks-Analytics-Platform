-- One row per key: the newest load wins.
select distinct on ("LocationID")
    "LocationID"::integer as location_id,
    trim("Name") as location_name,
    "CostRate"::numeric as cost_rate,
    "Availability"::numeric as availability,
    _source_system,
    _load_date,
    _record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from {{ source("bronze", "location") }}
order by "LocationID", _load_date desc nulls last, _record_hash desc nulls last
