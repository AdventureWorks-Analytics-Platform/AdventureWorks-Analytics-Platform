-- depends_on: {{ ref("dim_date") }}, {{ ref("dim_customer") }}, {{ ref("dim_product") }}, {{ ref("dim_territory") }}, {{ ref("dim_salesperson") }}
{{ config(post_hook=[
    "alter table {{ this }}
        add primary key (sales_order_detail_id),
        add foreign key (order_date_id) references {{ ref('dim_date') }},
        add foreign key (customer_id) references {{ ref('dim_customer') }},
        add foreign key (product_id) references {{ ref('dim_product') }},
        add foreign key (territory_id) references {{ ref('dim_territory') }},
        add foreign key (salesperson_id) references {{ ref('dim_salesperson') }}"
]) }}
select
    detail.sales_order_detail_id::integer as sales_order_detail_id,
    detail.sales_order_id::integer as sales_order_id,
    to_char(header.order_date, 'YYYYMMDD')::integer as order_date_id,
    header.customer_id::integer as customer_id,
    detail.product_id::integer as product_id,
    header.territory_id::integer as territory_id,
    header.salesperson_id::integer as salesperson_id,
    header.is_online_order::boolean as is_online_order,
    detail.order_qty::integer as order_qty,
    detail.unit_price::numeric(19, 4) as unit_price,
    (detail.order_qty * detail.unit_price - detail.line_total)::numeric(19, 4) as discount_amount,
    detail.line_total::numeric(19, 4) as line_total,
    detail.line_total::numeric(19, 4) as net_sales,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    detail.source_snapshot_id
from {{ ref("sales_order_detail_clean") }} as detail
-- Left join: a line without a header must fail the not_null tests, not vanish.
left join {{ ref("sales_order_header_clean") }} as header using (sales_order_id)
