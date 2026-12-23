-- Same lines, orders, quantities and amount as Silver; order subtotals agree too.
with gold as (
    select
        count(*) as lines,
        count(distinct purchase_order_id) as orders,
        sum(order_qty) as ordered,
        sum(received_qty) as received,
        sum(rejected_qty) as rejected,
        sum(stocked_qty) as stocked,
        sum(line_total) as amount
    from {{ ref("fact_purchasing") }}
),

silver as (
    select
        count(*) as lines,
        (select count(*) from {{ ref("purchase_order_header_clean") }}) as orders,
        sum(order_qty) as ordered,
        sum(received_qty) as received,
        sum(rejected_qty) as rejected,
        sum(stocked_qty) as stocked,
        sum(line_total) as amount,
        (select sum(subtotal) from {{ ref("purchase_order_header_clean") }}) as subtotal
    from {{ ref("purchase_order_detail_clean") }}
)

select *
from gold
cross join silver
where
    (gold.lines, gold.orders, gold.ordered, gold.received, gold.rejected, gold.stocked, gold.amount)
    is distinct from (
        silver.lines, silver.orders, silver.ordered, silver.received, silver.rejected,
        silver.stocked, silver.amount
    )
    or gold.lines = 0
    or gold.amount is distinct from silver.subtotal
