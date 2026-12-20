-- Run the compiled query in a SQL warehouse. Count baskets once across all lines.
select
    month_start,
    sales_channel,
    count(distinct order_id) as completed_orders,
    sum(units_sold) as units_sold,
    sum(net_sales) as net_sales,
    sum(gross_profit) as gross_profit,
    round(sum(net_sales) / nullif(count(distinct order_id), 0), 2) as average_basket
from {{ ref('obt_sales') }}
where is_completed
group by month_start, sales_channel
order by month_start, sales_channel
