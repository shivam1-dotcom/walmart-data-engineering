-- Type 2 joins are half-open. Keep unmatched rows visible to relationship tests.
select
    l.order_item_id,
    l.order_id,
    l.line_number,
    l.ordered_at,
    {{ date_key('l.sale_date') }} as date_key,
    l.store_id,
    c.customer_key,
    p.product_key,
    l.ordered_at < c.observed_from as customer_history_estimated,
    l.ordered_at < p.observed_from as product_history_estimated,
    l.sales_channel,
    l.payment_method,
    l.order_status,
    l.is_completed,
    l.quantity,
    l.unit_price,
    l.unit_cost,
    l.discount_amount,
    l.line_total,
    l.units_sold,
    l.gross_sales,
    l.sales_discount,
    l.net_sales,
    l.cost_of_goods,
    cast(l.net_sales - l.cost_of_goods as decimal(15, 2)) as gross_profit
from {{ ref('int_sales_lines') }} l
left join {{ ref('dim_customer') }} c
    on l.customer_id = c.customer_id
   and {{ valid_at('c', 'l.ordered_at') }}
left join {{ ref('dim_product') }} p
    on l.product_id = p.product_id
   and {{ valid_at('p', 'l.ordered_at') }}
