-- One row per key: the newest load wins, as in the Python Silver.
with product as (
    select distinct on ("ProductID")
        *,
        "ProductSubcategoryID"::numeric::integer as product_subcategory_id
    from {{ source("bronze", "product") }}
    order by "ProductID", _load_date desc nulls last, _record_hash desc nulls last
)

select
    product."ProductID" as product_id,
    trim(product."Name") as product_name,
    product."ProductNumber" as product_number,
    product."ProductLine" as product_line,
    product."Class" as class,
    product."Style" as style,
    -- NULL when the source ID has no match: the test then fails.
    case
        when product.product_subcategory_id is null then 'Uncategorized'
        else trim(subcategory."Name")
    end as product_subcategory,
    case
        when product.product_subcategory_id is null then 'Uncategorized'
        else trim(category."Name")
    end as product_category,
    product."ListPrice"::numeric as list_price,
    product."StandardCost"::numeric as standard_cost,
    product."SafetyStockLevel"::integer as safety_stock_level,
    product."ReorderPoint"::integer as reorder_point,
    product."DiscontinuedDate" is not null as is_discontinued,
    product._source_system,
    product._load_date,
    product._record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from product
left join {{ source("bronze", "product_subcategory") }} as subcategory
    on subcategory."ProductSubcategoryID" = product.product_subcategory_id
left join {{ source("bronze", "product_category") }} as category
    on category."ProductCategoryID" = subcategory."ProductCategoryID"
