-- One row per order. Calculate the local trading date before joining the lines.
select
    o.order_id,
    o.ordered_at,
    {{ store_date('o.ordered_at', 's.time_zone') }} as sale_date,
    o.customer_id,
    o.store_id,
    o.sales_channel,
    o.payment_method,
    o.order_status,
    o.order_status = 'completed' as is_completed
from {{ ref('stg_orders') }} o
left join {{ ref('stg_stores') }} s on o.store_id = s.store_id
