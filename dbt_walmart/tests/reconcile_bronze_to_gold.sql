-- A total alone can hide two offsetting errors. Compare each authoritative line.
with expected as (
    select
        i.order_item_id,
        i.order_id,
        i.product_id,
        o.customer_id,
        o.store_id,
        lower(trim(o.status)) as order_status,
        case when lower(trim(o.status)) = 'completed'
             then i.quantity * i.unit_price - i.discount_amount else 0 end as sales
    from {{ source('bronze', 'order_items') }} i
    join {{ source('bronze', 'orders') }} o on i.order_id = o.order_id
)
select coalesce(e.order_item_id, f.order_item_id, b.order_item_id) as problem_line
from expected e
full outer join {{ ref('fct_sales') }} f on e.order_item_id = f.order_item_id
full outer join {{ ref('obt_sales') }} b on e.order_item_id = b.order_item_id
where e.order_item_id is null or f.order_item_id is null or b.order_item_id is null
   or e.sales <> f.net_sales or e.sales <> b.net_sales
   or e.order_id <> b.order_id or e.product_id <> b.product_id
   or e.customer_id <> b.customer_id or e.store_id <> b.store_id
   or e.order_status <> b.order_status
