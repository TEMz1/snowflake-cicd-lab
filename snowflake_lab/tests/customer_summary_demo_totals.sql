with totals as (
    select
        count(*) as customers,
        coalesce(sum(total_orders), 0) as orders,
        coalesce(sum(total_amount), 0) as amount
    from {{ ref('customer_summary') }}
)
select *
from totals
where customers <> 3
   or orders <> 4
   or amount <> 800000
