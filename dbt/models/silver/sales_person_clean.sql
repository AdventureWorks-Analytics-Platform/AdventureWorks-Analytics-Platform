-- One row per key: the newest load wins, as in the Python Silver.
with sales_person as (
    select distinct on ("BusinessEntityID") *
    from {{ source("bronze", "sales_person") }}
    order by "BusinessEntityID", _load_date desc nulls last, _record_hash desc nulls last
)

select
    sales_person."BusinessEntityID" as salesperson_id,
    sales_person."BusinessEntityID" as business_entity_id,
    sales_person."TerritoryID"::numeric::bigint as territory_id,
    sales_person."SalesQuota"::numeric as sales_quota,
    sales_person."Bonus"::numeric as bonus,
    sales_person."CommissionPct"::numeric as commission_pct,
    trim(concat_ws(' ', person."FirstName", person."LastName")) as salesperson_name,
    sales_person._source_system,
    sales_person._load_date,
    sales_person._record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from sales_person
left join {{ source("bronze", "person") }} as person using ("BusinessEntityID")
