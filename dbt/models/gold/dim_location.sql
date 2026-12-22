{{ config(post_hook="alter table {{ this }} add primary key (location_id)") }}
select
    location_id,
    location_name,
    cost_rate::numeric(19, 4) as cost_rate,
    availability::numeric(8, 2) as availability,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    source_snapshot_id
from {{ ref("location_clean") }}
