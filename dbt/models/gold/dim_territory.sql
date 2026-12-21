{{ config(post_hook="alter table {{ this }} add primary key (territory_id)") }}
select
    territory_id::integer as territory_id,
    territory_name,
    country_region_code,
    territory_group,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    source_snapshot_id
from {{ ref("sales_territory_clean") }}
