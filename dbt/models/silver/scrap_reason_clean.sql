-- One row per key: the newest load wins.
select distinct on ("ScrapReasonID")
    "ScrapReasonID"::integer as scrap_reason_id,
    trim("Name") as scrap_reason,
    _source_system,
    _load_date,
    _record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from {{ source("bronze", "scrap_reason") }}
order by "ScrapReasonID", _load_date desc nulls last, _record_hash desc nulls last
