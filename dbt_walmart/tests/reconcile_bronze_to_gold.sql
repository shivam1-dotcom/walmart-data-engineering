-- A ledger must reconcile at checkout-line grain even when differences cancel in a total.
with source_lines as (
    select
        i.order_item_id, i.order_id, i.product_id, o.customer_id, o.store_id, o.ordered_at,
        lower(trim(o.status)) as order_status,
        i.quantity,
        i.unit_price, i.unit_cost, i.discount_amount,
        i.quantity * i.unit_price - i.discount_amount as amount
    from {{ source('bronze', 'order_items') }} i
    left join {{ source('bronze', 'orders') }} o on i.order_id = o.order_id
), expected as (
    select *,
        case when order_status = 'completed' then amount else 0 end as net_sales,
        case when order_status = 'completed' then amount - quantity * unit_cost else 0 end
            as gross_profit,
        case when order_status = 'completed' then quantity else 0 end as units_sold,
        case when order_status = 'completed' then quantity * unit_cost else 0 end as cost_of_goods,
        case when order_status = 'completed' then quantity * unit_price else 0 end as gross_sales,
        case when order_status = 'completed' then discount_amount else 0 end as sales_discount
    from source_lines
)
select coalesce(e.order_item_id, f.order_item_id, b.order_item_id) as problem_line
from expected e
full outer join {{ ref('fct_sales') }} f on e.order_item_id = f.order_item_id
full outer join {{ ref('obt_sales') }} b on e.order_item_id = b.order_item_id
where e.order_item_id is null or f.order_item_id is null or b.order_item_id is null
   or e.order_status is null
   or e.product_id is distinct from b.product_id or e.customer_id is distinct from b.customer_id
{% for t in ['f','b'] %}
    {% for field in ['order_id','store_id','ordered_at','order_status','quantity','unit_price',
                     'unit_cost','discount_amount','net_sales','gross_profit','units_sold',
                     'cost_of_goods','gross_sales','sales_discount'] %}
   or e.{{ field }} is distinct from {{ t }}.{{ field }}
    {% endfor %}
   or e.amount is distinct from {{ t }}.line_total
   or (e.order_status = 'completed') is distinct from {{ t }}.is_completed
{% endfor %}
