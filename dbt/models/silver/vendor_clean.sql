-- One row per key: the newest load wins.
select distinct on ("BusinessEntityID")
    "BusinessEntityID"::integer as vendor_id,
    trim("AccountNumber") as account_number,
    trim("Name") as vendor_name,
    "CreditRating"::integer as credit_rating,
    "PreferredVendorStatus"::boolean as is_preferred,
    "ActiveFlag"::boolean as is_active,
    _source_system,
    _load_date,
    _record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from {{ source("bronze", "vendor") }}
order by "BusinessEntityID", _load_date desc nulls last, _record_hash desc nulls last
