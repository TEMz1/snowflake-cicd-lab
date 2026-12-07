{{ config(materialized='view') }}

select
    customer_name,
    count(*) as total_orders,
    sum(amount) as total_amount,
    round(avg(amount), 2) as avg_order_value
from {{ source('demo', 'raw_orders') }}
group by customer_name
