-- One row per key: the newest load wins, as in the Python Silver.
select distinct on ("TerritoryID")
    "TerritoryID" as territory_id,
    trim("Name") as territory_name,
    "CountryRegionCode" as country_region_code,
    "Group" as territory_group,
    _source_system,
    _load_date,
    _record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from {{ source("bronze", "sales_territory") }}
order by "TerritoryID", _load_date desc nulls last, _record_hash desc nulls last
