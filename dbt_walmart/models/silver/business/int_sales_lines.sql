-- Keep every line for status analysis. Recognize merchandise only for completed orders.
select
    i.order_item_id,
    i.line_number,
    i.product_id,
    o.order_id,
    o.ordered_at,
    o.sale_date,
    o.customer_id,
    o.store_id,
    o.sales_channel,
    o.payment_method,
    o.order_status,
    o.is_completed,
    i.quantity,
    i.unit_price,
    i.unit_cost,
    i.discount_amount,
    i.line_total,
    case when o.is_completed then i.quantity else 0 end as units_sold,
    cast(case when o.is_completed then i.quantity * i.unit_price else 0 end
        as decimal(15, 2)) as gross_sales,
    case when o.is_completed then i.discount_amount else 0 end as sales_discount,
    case when o.is_completed then i.line_total else 0 end as net_sales,
    cast(case when o.is_completed then i.quantity * i.unit_cost else 0 end
        as decimal(15, 2)) as cost_of_goods
from {{ ref('stg_order_items') }} i
left join {{ ref('int_order_context') }} o on i.order_id = o.order_id
