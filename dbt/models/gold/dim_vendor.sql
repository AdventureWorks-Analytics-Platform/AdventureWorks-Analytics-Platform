{{ config(post_hook="alter table {{ this }} add primary key (vendor_id)") }}
select
    vendor_id,
    vendor_name,
    account_number,
    credit_rating,
    is_preferred,
    is_active,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    source_snapshot_id
from {{ ref("vendor_clean") }}
