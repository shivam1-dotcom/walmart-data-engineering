# Retail data dictionary

A **basket** is one order. A **line** is one distinct product in that basket. Keep basket counts distinct when grouping lines. The [registry](../databricks_notebooks/config/sources.py) defines the canonical fields. The [PostgreSQL DDL](../sql_source/ddl/001_retail.sql) is authoritative for the example database. All seven CSV inputs are required for the portable route.

## Entity relationships

```mermaid
erDiagram
    STATE_REGIONS ||--o{ STORES : groups
    STORES ||--o{ CUSTOMERS : home_store
    STORES ||--o{ ORDERS : fulfills
    CUSTOMERS ||--o{ ORDERS : places
    ORDERS ||--|{ ORDER_ITEMS : contains
    PRODUCTS ||--o{ ORDER_ITEMS : sold_as
    CATEGORY_MAP ||--o{ PRODUCTS : classifies
    STORES {
        bigint store_id PK
        string store_number UK
        string state_code FK
        string time_zone
    }
    CUSTOMERS {
        bigint customer_id PK
        bigint home_store_id FK
        string email UK
        boolean is_member
    }
    PRODUCTS {
        bigint product_id PK
        string sku UK
        string category_code FK
        decimal unit_price
        decimal unit_cost
    }
    ORDERS {
        bigint order_id PK
        bigint customer_id FK
        bigint store_id FK
        timestamp ordered_at
        string status
    }
    ORDER_ITEMS {
        bigint order_item_id PK
        bigint order_id FK
        bigint product_id FK
        int line_number
        int quantity
        decimal line_total
    }
    CATEGORY_MAP {
        string category_code PK
        string department
    }
    STATE_REGIONS {
        string state_code PK
        string region
    }
```

Mapping relationships are logical. The CSV lookup tables live outside PostgreSQL. The source diagram shows selected columns. The tables below cover the full contract.

## Input fields

All five operational tables require `created_at` and `updated_at` in addition to the listed fields. Both are timezone-aware timestamps normalized to UTC with microsecond precision. Creation time is stable. An updated version must have a strictly later `updated_at`. The initial ingestion floor is 1970-01-01 UTC.

| Table and grain | Fields and types | Meaning |
| --- | --- | --- |
| `stores`, one location | `store_id` bigint, `store_number` string | Positive identifier and unique store code. |
| | `store_type`, `city`, `state_code`, `postal_code`, `time_zone` strings, `is_active` boolean | US geography and an IANA time zone. Keep ZIP codes as text, including leading zeroes. |
| `customers`, one shopper | `customer_id` bigint, `first_name`, `last_name`, `email` strings | Contact details are sensitive even in test environments. Email should be unique and lowercase. |
| | `city` and `state_code` strings, `home_store_id` bigint, `is_member` and `is_active` booleans | The home store may differ from the fulfilling store. |
| `products`, one SKU | `product_id` bigint, `sku`, `product_name`, `brand`, `category_code` strings | SKU is unique. Map the category to its department. |
| | `unit_price` and `unit_cost` decimal(10,2), `is_active` boolean | Current catalog amounts. Prior transactions retain their checkout prices. |
| `orders`, one checkout | `order_id`, `customer_id`, `store_id` bigints, `ordered_at` timestamp with offset | Link a customer to the fulfilling store and the original checkout time. |
| | `sales_channel`, `payment_method`, `status` strings | One channel, tender and overall outcome per basket. |
| `order_items`, one basket line | `order_item_id`, `order_id`, `product_id` bigints, `line_number` smallint, `quantity` int | Lines are consecutive from 1. Product and line number are each unique within an order. Quantity 1–999. |
| | `unit_price` and `unit_cost` decimal(10,2), `discount_amount` and `line_total` decimal(13,2) | Checkout price and cost per unit. Discount is for the entire line. PostgreSQL computes `line_total`. CSV feeds must supply it for reconciliation. |
| `category_map`, one category | `category_code` key, `category_name` and `department` strings | Current display name and department. |
| `state_regions`, one state | `state_code` key, `state_name` and `region` strings | Current reporting geography of a store. |

## Values and constraints

- Use UTF-8 CSVs with one complete header, no missing cells, trimmed text and positive integer keys. Boolean strings are `true` or `false`. Use offset timestamps such as `2025-06-21T19:03:00Z`. Input money is nonnegative USD with up to two decimal places. Gross profit may be negative.
- `orders.status` accepts `pending`, `completed`, `cancelled` and `returned`. `orders.sales_channel` accepts `in_store`, `pickup` and `delivery`.
- `orders.payment_method` accepts `cash`, `debit_card`, `credit_card`, `gift_card` and `digital_wallet`. Cash is allowed in store only.
- `stores.store_type` accepts `supercenter` and `neighborhood_market`. `state_regions.region` accepts `South`, `Midwest`, `Northeast` and `West`. Lookup keys use uppercase letters and underscores. [Remap vendor values](configuration.md#retailer-profiles) before ingestion.
- Each input set has one row per primary key. Every order needs at least one line and valid parent records. Checkouts may precede their source record creation but cannot predate their shopper, product or store. The CSV adapter and PostgreSQL enforce overlapping checks. A CSV validation result does not certify every PostgreSQL constraint.

## From Bronze to BI

| Asset | Grain and contract |
| --- | --- |
| [Bronze](../databricks_notebooks/ingestion/pipeline.py) | Latest source image per primary key plus `_run_id`, `_source` and `_ingested_at`. Reference mappings are complete replacements on content change. |
| `_bronze_runs` in Delta | One row per successful batch and table, with `run_id`, `table_name`, `mode`, UTC `lower_bound` and `upper_bound`, `rows_read`, `rows_written`, `duration_ms`, `source_kind`, `completed_at` and `delta_version`. Only `incremental` entries advance a cursor. CSV demo uses a smaller DuckDB log containing IDs, counts, duration and completion time. |
| [Silver technical](../dbt_walmart/models/silver/technical/) | Five `stg_*` incremental models retain the newest key version and normalize strings. Two mapping models rebuild from current lookups. |
| [History](../dbt_walmart/snapshots/history.yml) | `snap_customers` and `snap_products` track observed changes, with `dbt_scd_id` as the version key. The exclusive end is null for the current version. |
| [Silver business](../dbt_walmart/models/silver/business/) | `int_order_context` calculates the local trading date. `int_sales_lines` derives measures. `int_customer_versions` and `int_product_versions` align snapshot history to current Silver. All four are ephemeral. |
| `dim_date` | Daily calendar keyed by integer `date_key` in YYYYMMDD format. Includes `sale_date`, year, quarter, month, month start and day of month. |
| `dim_store` | Type 1 by `store_id`. Current location, region, store attributes and status. |
| `dim_customer`, `dim_product` | Type 2 by `customer_key` or `product_key`. Keep business ID, attributes, `valid_from`, `observed_from`, `valid_to` and `is_current`. Product includes current category mapping and historical catalog `list_price`. |
| [`fct_sales`](../dbt_walmart/models/gold/facts/fct_sales.sql) | One row per `order_item_id` across all statuses. Foreign keys reference the four dimensions. Includes order attributes, original line amounts, recognized measures and history-estimate flags. |
| [`obt_sales`](../dbt_walmart/models/gold/obt/obt_sales.sql) | Same line grain with denormalized calendar, store, product and membership attributes. Contains shopper IDs. No names or emails. Apply access controls. |

A dimension version matches the checkout when `valid_from <= ordered_at` and `ordered_at < valid_to` or the end is open. The lower bound always applies. The first observed version is extended back to creation if necessary. `customer_history_estimated` and `product_history_estimated` flag checkouts before the first observed version. Changes between observations cannot be reconstructed.

## Measure definitions

For a completed order, `units_sold = quantity`, `gross_sales = quantity × unit_price`, `sales_discount = discount_amount`, `net_sales = line_total = gross_sales − sales_discount`, `cost_of_goods = quantity × unit_cost` and `gross_profit = net_sales − cost_of_goods`. Other statuses retain their original line details and contribute zero to these measures. This example excludes tax, shipping, partial refunds and exchange rates.

| KPI | Aggregation |
| --- | --- |
| Completed orders | Count distinct completed `order_id` within the slice. Never sum distinct counts across product categories. |
| Gross margin | Sum gross profit divided by sum net sales, with a zero denominator guarded. |
| Average basket | Sum net sales divided by distinct completed orders. |
| Reporting month | Local checkout date at the fulfilling store. A UTC day boundary may fall in the prior local month. |
| Dashboard sales and profit | Integer cents at year, month, store and channel grain. Category arrays carry sales cents, units and profit cents. HTML shows USD. |

See [the aggregation query](../dashboard/aggregate.sql), [line and key reconciliation](../dbt_walmart/tests/reconcile_bronze_to_gold.sql) and [BI example](../dbt_walmart/analyses/monthly_sales.sql).
