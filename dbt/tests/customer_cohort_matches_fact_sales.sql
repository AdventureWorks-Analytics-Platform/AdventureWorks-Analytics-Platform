-- Revenue adds up to fact_sales, month 0 holds exactly the new customers of that month,
-- and no month has more active customers than the cohort has.
with totals as (
    select sum(revenue) as cohort_revenue
    from {{ ref("customer_cohort") }}
),

sales as (
    select sum(net_sales) as sales_revenue
    from {{ ref("fact_sales") }}
),

new_customers as (
    select
        customer_type,
        date_trunc('month', first_order_date)::date as cohort_month,
        count(*) as customers
    from {{ ref("customer_rfm") }}
    inner join {{ ref("dim_customer") }} using (customer_id)
    group by 1, 2
),

month_0 as (
    select customer_type, cohort_month, cohort_size, active_customers
    from {{ ref("customer_cohort") }}
    where months_since_first = 0
)

select 'revenue' as problem
from totals
cross join sales
where cohort_revenue is distinct from sales_revenue
union all
select 'new customers'
from new_customers
full join month_0 using (customer_type, cohort_month)
where customers is distinct from cohort_size
    or customers is distinct from active_customers
union all
select 'more active than the cohort size'
from {{ ref("customer_cohort") }}
where active_customers > cohort_size
