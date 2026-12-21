{{ config(post_hook="alter table {{ this }} add primary key (salesperson_id)") }}
select
    salesperson_id::integer as salesperson_id,
    business_entity_id::integer as business_entity_id,
    territory_id::integer as territory_id,
    sales_quota::numeric(19, 4) as sales_quota,
    bonus::numeric(19, 4) as bonus,
    commission_pct::numeric(19, 4) as commission_pct,
    salesperson_name,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    source_snapshot_id
from {{ ref("sales_person_clean") }}
