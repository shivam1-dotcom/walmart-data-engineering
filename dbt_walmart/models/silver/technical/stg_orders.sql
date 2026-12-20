{{ config(unique_key='order_id') }}

{{ changed_rows('orders', 'order_id') }}

select
    order_id,
    customer_id,
    store_id,
    ordered_at,
    lower(trim(sales_channel)) as sales_channel,
    lower(trim(payment_method)) as payment_method,
    lower(trim(status)) as order_status,
    {{ audit_columns() }}
from changed
