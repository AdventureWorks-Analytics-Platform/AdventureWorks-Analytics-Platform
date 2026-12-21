{{ config(post_hook="alter table {{ this }} add primary key (date_id)") }}
-- Every day from the first to the last order, days without orders included.
with bounds as (
    select
        min(order_date) as first_day,
        max(order_date) as last_day,
        max(source_snapshot_id) as source_snapshot_id
    from {{ ref("sales_order_header_clean") }}
)

select
    to_char(day, 'YYYYMMDD')::integer as date_id,
    day::date as full_date,
    extract(year from day)::smallint as year_number,
    extract(quarter from day)::smallint as quarter_number,
    extract(month from day)::smallint as month_number,
    to_char(day, 'FMMonth') as month_name,
    extract(day from day)::smallint as day_number,
    extract(isodow from day) >= 6 as is_weekend,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    source_snapshot_id
from bounds
cross join generate_series(first_day::timestamp, last_day::timestamp, interval '1 day') as day
