-- Customers grouped by the month of their first order, then followed month by month.
-- A month without orders has 0 active customers; months after the last order in the data have no row.
{{ config(post_hook=[
    "alter table {{ this }} add primary key (customer_type, cohort_month, months_since_first)"
]) }}
with monthly as (
    select
        customer_id,
        customer.customer_type,
        date_trunc('month', to_date(sales.order_date_id::text, 'YYYYMMDD'))::date as activity_month,
        sum(sales.net_sales) as revenue
    from {{ ref("fact_sales") }} as sales
    inner join {{ ref("dim_customer") }} as customer using (customer_id)
    group by 1, 2, 3
),

customer_months as (
    select
        monthly.*,
        min(activity_month) over (partition by customer_id) as cohort_month
    from monthly
),

cohorts as (
    select
        customer_type,
        cohort_month,
        count(distinct customer_id) as cohort_size
    from customer_months
    group by 1, 2
),

cohort_months as (
    select
        cohorts.*,
        activity_month::date as activity_month
    from cohorts
    cross join generate_series(
        cohort_month::timestamp,
        (select max(activity_month) from monthly)::timestamp,
        interval '1 month'
    ) as activity_month
)

select
    customer_type,
    cohort_month,
    (
        extract(year from age(activity_month, cohort_month)) * 12
        + extract(month from age(activity_month, cohort_month))
    )::integer as months_since_first,
    activity_month,
    cohort_size::integer as cohort_size,
    count(customer_months.customer_id)::integer as active_customers,
    coalesce(sum(customer_months.revenue), 0)::numeric(19, 4) as revenue,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    (select max(source_snapshot_id) from {{ ref("fact_sales") }}) as source_snapshot_id
from cohort_months
left join customer_months using (customer_type, cohort_month, activity_month)
group by customer_type, cohort_month, activity_month, cohort_size
