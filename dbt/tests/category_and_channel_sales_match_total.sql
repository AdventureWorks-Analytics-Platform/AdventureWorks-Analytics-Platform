-- Revenue by category and by channel each add up to exactly the total.
with total as (
    select sum(net_sales) as revenue from {{ ref("fact_sales") }}
),

by_category as (
    select sum(sales.net_sales) as revenue
    from {{ ref("fact_sales") }} as sales
    inner join {{ ref("dim_product") }} as product using (product_id)
    where product.product_category is not null
),

by_channel as (
    select sum(net_sales) filter (where is_online_order)
        + sum(net_sales) filter (where not is_online_order) as revenue
    from {{ ref("fact_sales") }}
)

select
    total.revenue as total_revenue,
    by_category.revenue as category_revenue,
    by_channel.revenue as channel_revenue
from total
cross join by_category
cross join by_channel
where total.revenue is distinct from by_category.revenue
    or total.revenue is distinct from by_channel.revenue
