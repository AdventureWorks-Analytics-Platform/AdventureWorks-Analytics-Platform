-- Two stores must never show the same name: Power BI would add them together.
-- Reads customer_clean only: the silver selector skips tests that also read Bronze.
select lower(customer_name) as shown_name
from {{ ref("customer_clean") }}
where customer_type = 'STORE'
group by 1
having count(distinct store_id) > 1
