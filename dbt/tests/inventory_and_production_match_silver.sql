-- Gold keeps every inventory row, unit and work order that Silver has.
with gold as (
    select
        (select count(*) from {{ ref("fact_inventory") }}) as inventory_rows,
        (select sum(quantity) from {{ ref("fact_inventory") }}) as units,
        (select count(*) from {{ ref("fact_production") }}) as work_orders,
        (select sum(order_qty) from {{ ref("fact_production") }}) as produced
),

silver as (
    select
        (select count(*) from {{ ref("product_inventory_clean") }}) as inventory_rows,
        (select sum(quantity) from {{ ref("product_inventory_clean") }}) as units,
        (select count(*) from {{ ref("work_order_clean") }}) as work_orders,
        (select sum(order_qty) from {{ ref("work_order_clean") }}) as produced
)

select *
from gold
cross join silver
where (gold.inventory_rows, gold.units, gold.work_orders, gold.produced)
    is distinct from (silver.inventory_rows, silver.units, silver.work_orders, silver.produced)
