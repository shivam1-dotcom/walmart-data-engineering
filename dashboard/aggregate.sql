-- A basket has one date, channel and store. Never sum distinct order counts across categories.
select
    sale_year,
    sale_month,
    store_id,
    store_city,
    store_state,
    region,
    sales_channel,
    case when grouping(category_name) = 1 then null else category_name end as category,
    count(distinct order_id) as baskets,
    cast(sum(net_sales) * 100 as bigint) as sales_cents,
    cast(sum(gross_profit) * 100 as bigint) as profit_cents,
    sum(units_sold) as units
from walmart_dev_gold.obt_sales
where is_completed
group by sale_year, sale_month, store_id, store_city, store_state, region, sales_channel,
         rollup(category_name)
order by sale_year, sale_month, store_id, sales_channel, category nulls first
