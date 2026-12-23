{{ config(post_hook="alter table {{ this }} add primary key (product_id)") }}
select
    product_id::integer as product_id,
    product_name,
    product_number,
    product_line,
    class as product_class,
    style as product_style,
    product_subcategory,
    product_category,
    list_price::numeric(19, 4) as list_price,
    standard_cost::numeric(19, 4) as standard_cost,
    safety_stock_level,
    reorder_point,
    is_discontinued,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    source_snapshot_id
from {{ ref("product_clean") }}
