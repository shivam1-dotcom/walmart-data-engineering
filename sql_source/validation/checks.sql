-- Every check returns a count. A valid snapshot has zero violations in every row.
SELECT 'empty_source_tables' AS check_name,
       (SELECT count(*) FROM (VALUES
           (NOT EXISTS (SELECT 1 FROM retail.stores)),
           (NOT EXISTS (SELECT 1 FROM retail.customers)),
           (NOT EXISTS (SELECT 1 FROM retail.products)),
           (NOT EXISTS (SELECT 1 FROM retail.orders)),
           (NOT EXISTS (SELECT 1 FROM retail.order_items))
       ) AS tables(is_empty) WHERE is_empty) AS violations
UNION ALL
SELECT 'orders_missing_valid_parents', count(*)
FROM retail.orders AS o
LEFT JOIN retail.customers AS c ON c.customer_id = o.customer_id
LEFT JOIN retail.stores AS s ON s.store_id = o.store_id
WHERE c.customer_id IS NULL OR s.store_id IS NULL
   OR o.ordered_at < c.created_at OR o.ordered_at < s.created_at
UNION ALL
SELECT 'orders_without_items', count(*)
FROM retail.orders AS o
WHERE NOT EXISTS (SELECT 1 FROM retail.order_items AS i WHERE i.order_id = o.order_id)
UNION ALL
SELECT 'invalid_item_history', count(*)
FROM retail.order_items AS i
LEFT JOIN retail.orders AS o ON o.order_id = i.order_id
LEFT JOIN retail.products AS p ON p.product_id = i.product_id
WHERE o.order_id IS NULL OR p.product_id IS NULL
   OR i.created_at < o.created_at OR i.created_at < p.created_at
UNION ALL
SELECT 'nonconsecutive_lines', count(*)
FROM (
    SELECT order_id
    FROM retail.order_items
    GROUP BY order_id
    HAVING min(line_number) <> 1 OR max(line_number) <> count(*)
) AS gaps
UNION ALL
SELECT 'invalid_money', count(*)
FROM retail.order_items
WHERE line_total <> quantity * unit_price - discount_amount OR line_total < 0
UNION ALL
SELECT 'invalid_watermarks', count(*)
FROM (
    SELECT created_at, updated_at FROM retail.stores
    UNION ALL SELECT created_at, updated_at FROM retail.customers
    UNION ALL SELECT created_at, updated_at FROM retail.products
    UNION ALL SELECT created_at, updated_at FROM retail.orders
    UNION ALL SELECT created_at, updated_at FROM retail.order_items
) AS source_rows
WHERE updated_at < created_at OR updated_at IS NULL OR created_at IS NULL;
