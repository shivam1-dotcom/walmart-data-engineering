-- An existing dimension key can still point at the wrong version.
select f.order_item_id
from {{ ref('fct_sales') }} f
left join {{ ref('stg_order_items') }} i on f.order_item_id = i.order_item_id
left join {{ ref('stg_orders') }} o on i.order_id = o.order_id
left join {{ ref('dim_product') }} p on p.product_key = f.product_key
left join {{ ref('dim_customer') }} c on c.customer_key = f.customer_key
where p.product_id is distinct from i.product_id
   or c.customer_id is distinct from o.customer_id
   or not ({{ valid_at('p', 'o.ordered_at') }})
   or not ({{ valid_at('c', 'o.ordered_at') }})
   or f.product_history_estimated is distinct from (o.ordered_at < p.observed_from)
   or f.customer_history_estimated is distinct from (o.ordered_at < c.observed_from)
