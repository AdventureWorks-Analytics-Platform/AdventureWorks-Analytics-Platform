-- Every buying customer appears once, revenue adds up, and scores stay in 1..5.
with rfm as (
    select count(*) as customers, sum(monetary) as revenue, sum(frequency) as orders
    from {{ ref("customer_rfm") }}
),

sales as (
    select
        count(distinct customer_id) as customers,
        sum(net_sales) as revenue,
        count(distinct sales_order_id) as orders
    from {{ ref("fact_sales") }}
)

select 'totals' as problem
from rfm cross join sales
where (rfm.customers, rfm.orders) is distinct from (sales.customers, sales.orders)
    or rfm.revenue is distinct from sales.revenue
union all
select 'score out of range'
from {{ ref("customer_rfm") }}
where least(r_score, f_score, m_score) < 1 or greatest(r_score, f_score, m_score) > 5
