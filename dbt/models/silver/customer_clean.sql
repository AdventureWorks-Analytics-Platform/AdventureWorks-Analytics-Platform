-- One row per key: the newest load wins, as in the Python Silver.
with customer as (
    select distinct on ("CustomerID")
        *,
        "PersonID"::numeric::bigint as person_id,
        "StoreID"::numeric::bigint as store_id,
        -- A store can also have a PersonID: its contact person.
        "PersonID" is not null and "StoreID" is null as is_individual
    from {{ source("bronze", "customer") }}
    order by "CustomerID", _load_date desc nulls last, _record_hash desc nulls last
)

select
    customer."CustomerID" as customer_id,
    customer.person_id,
    customer.store_id,
    customer."TerritoryID"::numeric::bigint as territory_id,
    customer."AccountNumber" as account_number,
    -- NULL when the person is missing or has no full name: the test then fails.
    case
        when customer.is_individual then trim(person."FirstName" || ' ' || person."LastName")
        else trim(customer."AccountNumber")
    end as customer_name,
    case when customer.is_individual then 'INDIVIDUAL' else 'STORE' end as customer_type,
    case when customer.is_individual then 'PERSON' else 'ACCOUNT' end as customer_name_source,
    customer._source_system,
    customer._load_date,
    customer._record_hash,
    '{{ var("source_snapshot_id", "manual") }}' as source_snapshot_id
from customer
left join {{ source("bronze", "person") }} as person
    on person."BusinessEntityID" = customer.person_id
