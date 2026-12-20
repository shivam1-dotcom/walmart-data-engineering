-- Merchandise dollars after discount, before tax. Exclude every non-completed order.
SELECT o.status,
       count(DISTINCT o.order_id) AS orders,
       count(*) AS order_items,
       sum(i.quantity) AS units,
       sum(i.unit_price * i.quantity) AS gross_usd,
       sum(i.discount_amount) AS discount_usd,
       sum(i.line_total) AS basket_value_usd,
       sum(CASE WHEN o.status = 'completed' THEN i.line_total ELSE 0 END) AS sales_usd
FROM retail.orders AS o
JOIN retail.order_items AS i ON i.order_id = o.order_id
GROUP BY o.status
ORDER BY o.status;
