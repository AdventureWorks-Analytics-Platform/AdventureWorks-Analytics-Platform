-- Same lines, orders, units and customers as Silver; money within 2 percent.
with gold as (
    select
        count(*) as lines,
        count(distinct sales_order_id) as orders,
        sum(order_qty) as units,
        count(distinct customer_id) as customers,
        sum(net_sales) as revenue,
        sum(discount_amount) as discount
    from {{ ref("fact_sales") }}
),

silver as (
    select
        count(*) as lines,
        count(distinct detail.sales_order_id) as orders,
        sum(detail.order_qty) as units,
        count(distinct header.customer_id) as customers,
        sum(detail.line_total) as revenue,
        sum(detail.order_qty * detail.unit_price - detail.line_total) as discount
    from {{ ref("sales_order_detail_clean") }} as detail
    inner join {{ ref("sales_order_header_clean") }} as header using (sales_order_id)
)

select *
from gold
cross join silver
where
    (gold.lines, gold.orders, gold.units, gold.customers)
    is distinct from (silver.lines, silver.orders, silver.units, silver.customers)
    or gold.lines = 0
    or abs(gold.revenue - silver.revenue) > 0.02 * abs(silver.revenue)
    or abs(gold.discount - silver.discount) > 0.02 * abs(silver.discount)
