{{ config(unique_key='order_item_id') }}

{{ changed_rows('order_items', 'order_item_id') }}

select
    order_item_id,
    order_id,
    line_number,
    product_id,
    cast(quantity as int) as quantity,
    cast(unit_price as decimal(10, 2)) as unit_price,
    cast(unit_cost as decimal(10, 2)) as unit_cost,
    cast(discount_amount as decimal(13, 2)) as discount_amount,
    cast(line_total as decimal(13, 2)) as line_total,
    {{ audit_columns() }}
from changed
