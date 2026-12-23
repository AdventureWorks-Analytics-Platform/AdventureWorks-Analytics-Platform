-- One row per purchase order line. Tax and freight belong to the whole order, so
-- they stay in Silver: repeated on each line they would be counted several times.
-- depends_on: {{ ref("dim_date") }}, {{ ref("dim_vendor") }}, {{ ref("dim_product") }}
{{ config(post_hook=[
    "alter table {{ this }}
        add primary key (purchase_order_detail_id),
        add foreign key (order_date_id) references {{ ref('dim_date') }},
        add foreign key (ship_date_id) references {{ ref('dim_date') }},
        add foreign key (due_date_id) references {{ ref('dim_date') }},
        add foreign key (vendor_id) references {{ ref('dim_vendor') }},
        add foreign key (product_id) references {{ ref('dim_product') }}"
]) }}
select
    detail.purchase_order_detail_id,
    detail.purchase_order_id,
    to_char(header.order_date, 'YYYYMMDD')::integer as order_date_id,
    to_char(header.ship_date, 'YYYYMMDD')::integer as ship_date_id,
    to_char(detail.due_date, 'YYYYMMDD')::integer as due_date_id,
    header.vendor_id,
    detail.product_id,
    -- NULL for an unknown code: the test then fails.
    case header.status_code
        when 1 then 'Pending'
        when 2 then 'Approved'
        when 3 then 'Rejected'
        when 4 then 'Complete'
    end as order_status,
    detail.order_qty,
    detail.received_qty::numeric(10, 2) as received_qty,
    detail.rejected_qty::numeric(10, 2) as rejected_qty,
    detail.stocked_qty::numeric(10, 2) as stocked_qty,
    detail.unit_price::numeric(19, 4) as unit_price,
    detail.line_total::numeric(19, 4) as line_total,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    detail.source_snapshot_id
from {{ ref("purchase_order_detail_clean") }} as detail
-- Left join: a line without a header must fail the not_null tests, not vanish.
left join {{ ref("purchase_order_header_clean") }} as header using (purchase_order_id)
