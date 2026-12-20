-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Check Bronze
-- MAGIC Run after the ingestion notebook completes. Use the same catalog and Bronze schema.

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

USE SCHEMA walmart_bronze;

-- COMMAND ----------

SELECT table_name, max(upper_bound) AS next_window_anchor
FROM _bronze_runs
WHERE mode = 'incremental'
GROUP BY table_name
ORDER BY table_name;

-- COMMAND ----------

SELECT run_id, completed_at, mode, source_kind,
       count(*) AS tables_processed, sum(rows_written) AS rows_changed
FROM _bronze_runs
GROUP BY run_id, completed_at, mode, source_kind
ORDER BY completed_at DESC;

-- COMMAND ----------

SELECT 'stores' AS name, count(*) AS rows_loaded, count(DISTINCT store_id) AS unique_keys FROM stores
UNION ALL SELECT 'products', count(*), count(DISTINCT product_id) FROM products
UNION ALL SELECT 'customers', count(*), count(DISTINCT customer_id) FROM customers
UNION ALL SELECT 'orders', count(*), count(DISTINCT order_id) FROM orders
UNION ALL SELECT 'order_items', count(*), count(DISTINCT order_item_id) FROM order_items
UNION ALL SELECT 'state_regions', count(*), count(DISTINCT state_code) FROM state_regions
UNION ALL SELECT 'category_map', count(*), count(DISTINCT category_code) FROM category_map;

-- COMMAND ----------

SELECT 'unmapped_products' AS check_name, count(*) AS violations
FROM products LEFT ANTI JOIN category_map USING (category_code)
UNION ALL
SELECT 'unmapped_stores', count(*) FROM stores LEFT ANTI JOIN state_regions USING (state_code)
UNION ALL
SELECT 'orphan_items', count(*) FROM order_items LEFT ANTI JOIN orders USING (order_id);

-- COMMAND ----------

SELECT count(DISTINCT order_id) AS completed_orders,
       sum(line_total) AS completed_sales_usd
FROM orders INNER JOIN order_items USING (order_id)
WHERE status = 'completed';
