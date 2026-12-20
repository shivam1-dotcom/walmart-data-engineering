-- Recompute the ledger from prices at checkout, including zero recognition on returns.
select order_item_id
from {{ ref('fct_sales') }}
where discount_amount < 0 or discount_amount > quantity * unit_price
   or unit_cost < 0 or unit_cost is null or discount_amount is null
   or line_total <> quantity * unit_price - discount_amount
   or gross_sales - sales_discount <> net_sales
   or gross_profit <> net_sales - cost_of_goods
   or (order_status = 'completed' and (
       units_sold <> quantity or net_sales <> line_total or sales_discount <> discount_amount
       or cost_of_goods <> quantity * unit_cost
   ))
   or (order_status <> 'completed' and (
       units_sold <> 0 or gross_sales <> 0 or sales_discount <> 0
       or net_sales <> 0 or cost_of_goods <> 0
   ))
