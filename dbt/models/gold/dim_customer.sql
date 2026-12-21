{{ config(post_hook="alter table {{ this }} add primary key (customer_id)") }}
select
    customer_id::integer as customer_id,
    customer_name,
    customer_type,
    customer_name_source,
    person_id::integer as person_id,
    store_id::integer as store_id,
    territory_id::integer as territory_id,
    account_number,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    source_snapshot_id
from {{ ref("customer_clean") }}
