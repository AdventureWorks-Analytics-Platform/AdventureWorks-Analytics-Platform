-- Stock on hand per product and location, as of this run (a snapshot, not daily history).
{{ config(post_hook=[
    "alter table {{ this }}
        add primary key (product_id, location_id),
        add foreign key (product_id) references {{ ref('dim_product') }},
        add foreign key (location_id) references {{ ref('dim_location') }}"
]) }}
with stock as (
    select
        inventory.*,
        sum(inventory.quantity) over (partition by inventory.product_id) as product_quantity
    from {{ ref("product_inventory_clean") }} as inventory
)

select
    stock.product_id,
    stock.location_id,
    stock.shelf,
    stock.bin,
    stock.quantity,
    (stock.quantity * product.standard_cost)::numeric(19, 4) as inventory_value,
    stock.product_quantity::integer as product_quantity,
    -- Product-level flags, repeated on each of the product's locations.
    stock.product_quantity = 0 as is_stockout,
    stock.product_quantity < product.reorder_point as is_below_reorder,
    -- shortcut: overstock threshold is a fixed 3 x safety stock; make it a var if the business sets one.
    stock.product_quantity > 3 * product.safety_stock_level as is_overstock,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    stock.source_snapshot_id
from stock
left join {{ ref("product_clean") }} as product using (product_id)
