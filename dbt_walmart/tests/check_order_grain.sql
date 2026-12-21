select o.order_id
from {{ ref('stg_orders') }} o
left join {{ ref('stg_order_items') }} i on o.order_id = i.order_id
group by o.order_id
having count(i.order_item_id) = 0
    or min(i.line_number) <> 1 or max(i.line_number) <> count(i.order_item_id)
    or count(distinct i.line_number) <> count(i.order_item_id)
    or count(distinct i.product_id) <> count(i.order_item_id)
