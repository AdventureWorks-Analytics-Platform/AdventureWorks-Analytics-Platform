-- One row per customer who bought something: RFM scores, segment and historical CLV.
-- Recency is measured from the last order date in the data, not today: the source is historical.
{{ config(post_hook=[
    "alter table {{ this }}
        add primary key (customer_id),
        add foreign key (customer_id) references {{ ref('dim_customer') }}"
]) }}
with orders as (
    select
        customer_id,
        sales_order_id,
        to_date(min(order_date_id)::text, 'YYYYMMDD') as order_date,
        sum(net_sales) as order_value,
        max(source_snapshot_id) as source_snapshot_id
    from {{ ref("fact_sales") }}
    group by customer_id, sales_order_id
),

customers as (
    select
        customer_id,
        min(order_date) as first_order_date,
        max(order_date) as last_order_date,
        count(*) as frequency,
        sum(order_value) as monetary,
        max(source_snapshot_id) as source_snapshot_id
    from orders
    group by customer_id
),

scored as (
    select
        customers.*,
        (select max(order_date) from orders) - last_order_date as recency_days,
        -- Higher is better for all three scores; ties are split by the next measure.
        ntile(5) over (order by last_order_date, frequency, monetary) as r_score,
        ntile(5) over (order by frequency, monetary) as f_score,
        ntile(5) over (order by monetary, frequency) as m_score
    from customers
)

select
    customer_id::integer as customer_id,
    first_order_date,
    last_order_date,
    recency_days::integer as recency_days,
    frequency::integer as frequency,
    monetary::numeric(19, 4) as monetary,
    r_score::smallint as r_score,
    f_score::smallint as f_score,
    m_score::smallint as m_score,
    concat(r_score, f_score, m_score) as rfm_code,
    case
        when r_score >= 4 and f_score >= 4 then 'Champions'
        when f_score >= 4 then 'Loyal'
        when r_score >= 4 and f_score <= 2 then 'New'
        when r_score <= 2 and f_score >= 3 then 'At risk'
        when r_score <= 2 then 'Lost'
        else 'Need attention'
    end as segment,
    (monetary / frequency)::numeric(19, 4) as avg_order_value,
    (last_order_date - first_order_date)::integer as lifetime_days,
    -- Historical CLV: revenue per active year, with at least one year so a one-day customer is not inflated.
    (monetary / greatest(1.0, (last_order_date - first_order_date) / 365.25))::numeric(19, 4)
        as annual_value,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    source_snapshot_id
from scored
