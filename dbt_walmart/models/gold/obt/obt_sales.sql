{% if target.type == 'databricks' %}
    {{ config(file_format='delta', liquid_clustered_by=['sale_date', 'store_id'], skip_optimize=true) }}
{% endif %}

-- A physical table for BI. Keep calendar and store columns available for pruning.
select
    f.order_item_id,
    f.order_id,
    f.line_number,
    f.ordered_at,
    d.sale_date,
    d.month_start,
    d.sale_month,
    d.sale_quarter,
    d.sale_year,
    f.sales_channel,
    f.payment_method,
    f.order_status,
    f.is_completed,
    f.store_id,
    s.store_number,
    s.store_type,
    s.city as store_city,
    s.state_code as store_state,
    s.region,
    c.customer_id,
    c.is_member,
    f.customer_history_estimated,
    p.product_id,
    p.sku,
    p.product_name,
    p.brand,
    p.category_name,
    p.department,
    p.list_price,
    f.product_history_estimated,
    f.quantity,
    f.unit_price,
    f.unit_cost,
    f.discount_amount,
    f.line_total,
    f.units_sold,
    f.gross_sales,
    f.sales_discount,
    f.net_sales,
    f.cost_of_goods,
    f.gross_profit
from {{ ref('fct_sales') }} f
left join {{ ref('dim_date') }} d on f.date_key = d.date_key
left join {{ ref('dim_store') }} s on f.store_id = s.store_id
left join {{ ref('dim_product') }} p on f.product_key = p.product_key
left join {{ ref('dim_customer') }} c on f.customer_key = c.customer_key
