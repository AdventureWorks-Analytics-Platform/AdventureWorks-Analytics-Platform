-- One row per work order.
{{ config(post_hook=[
    "alter table {{ this }}
        add primary key (work_order_id),
        add foreign key (product_id) references {{ ref('dim_product') }}"
]) }}
select
    work_order.work_order_id,
    work_order.product_id,
    work_order.order_qty,
    work_order.stocked_qty,
    work_order.scrapped_qty,
    round(work_order.scrapped_qty::numeric / nullif(work_order.order_qty, 0), 4) as scrap_rate,
    scrap.scrap_reason,
    work_order.start_date,
    work_order.end_date,
    work_order.due_date,
    work_order.end_date - work_order.start_date as production_days,
    work_order.end_date > work_order.due_date as is_late,
    now() as created_at,
    '{{ var("gold_version", "v000") }}' as gold_version,
    work_order.source_snapshot_id
from {{ ref("work_order_clean") }} as work_order
left join {{ ref("scrap_reason_clean") }} as scrap using (scrap_reason_id)
