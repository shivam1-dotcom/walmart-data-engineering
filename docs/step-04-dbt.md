# Step 4 · Build Silver, history and Gold

[Source contracts](../dbt_walmart/models/sources/schema.yml) · [All models](../dbt_walmart/models) · [Quality checks](../dbt_walmart/tests) · [Airflow](step-05-airflow.md)

Use one dbt project for two targets. The Databricks target uses a SQL warehouse and Unity Catalog. The local target uses DuckDB with a transactionally refreshed copy of the seven Spark Delta tables. The SQL differs only where the execution engines need different functions or physical configuration.

## Run against the local lake

Finish [Bronze ingestion](step-03-bronze.md#run-locally) first. Run these commands in a VS Code PowerShell terminal at the repository root.

```powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m scripts.warehouse local
& $py -m scripts.report
Invoke-Item .\data\generated\retail-sales.html
```

The [runner](../scripts/warehouse.py) copies the source-controlled [profile template](../dbt_walmart/profiles.yml.example) to ignored `dbt_walmart/profiles.yml` if that file is missing. It preserves existing profiles. If `DBT_PROFILES_DIR` is set, it expects an existing `profiles.yml` there. A local run reads Delta through Arrow, replaces the seven input copies together, then executes `dbt snapshot`, `dbt run` and `dbt test`. It persists history in `.local/walmart.duckdb`. Keep one writer active at a time.

The importer pins each Delta table to its inspected version. It requires a logged initial load and rejects versions ahead of the commit log. On existing installations, compare any private profiles with the current example before using custom schemas. The CSV runner writes a separate private profile and uses the same SQL graph.

To inspect each stage independently, use the following **instead of** the combined run.

```powershell
& $py -m scripts.warehouse local --step load
& $py -m scripts.warehouse local --step snapshot
& $py -m scripts.warehouse local --step run
& $py -m scripts.warehouse local --step test
& $py -m scripts.warehouse local --step docs
```

Inspect `dbt_walmart/target/local/results-{snapshot,run,test}.json`, `manifest.json`, `catalog.json` and `compiled/`. The runner invalidates an old success before starting a new step. The report rejects missing, interrupted or out-of-order results.

## Run against Unity Catalog

1. Finish [the workspace setup](step-03-bronze.md#run-on-databricks) and run Bronze once. In the chosen catalog confirm that all seven inputs exist in `walmart_bronze`.
2. Select a SQL warehouse and copy its server hostname and HTTP path from **Connection details**. Set the following values in the ignored root `.env`. Keep the HTTPS scheme for the SDK. The dbt profile removes it.
3. Give the runner permission to use the warehouse and catalog, read Bronze and create the required schemas and tables. An administrator can precreate the output schemas and grant the runner the equivalent read and write privileges. Limit access to Bronze, history and Silver because they contain synthetic shopper details.

| Environment variable | Value |
| --- | --- |
| `DATABRICKS_HOST` | HTTPS workspace origin without a path |
| `DATABRICKS_HTTP_PATH` | SQL warehouse path starting with `/sql/1.0/warehouses/` |
| `DATABRICKS_CATALOG` | Name of the existing Unity Catalog catalog |
| `DBT_SCHEMA` | Isolated schema prefix, default `walmart_dev` |
| `DATABRICKS_TOKEN` | Leave empty for interactive OAuth. The unattended example requires a token if supported by the workspace. |

```powershell
& $py -m scripts.warehouse databricks --step debug
& $py -m scripts.warehouse databricks
```

The Databricks profile uses the [dbt Databricks adapter](https://docs.getdbt.com/docs/local/connect-data-platform/databricks-setup). With a token the wrapper passes it as `DBT_ENV_SECRET_DATABRICKS_TOKEN` for log redaction. Avoid putting credentials in command arguments, the YAML file or a notebook. The configured prefix produces `walmart_dev_silver`, `walmart_dev_history` and `walmart_dev_gold`. Set a different prefix in a shared catalog.

## How the model graph works

| Layer | Materialization | Behavior |
| --- | --- | --- |
| Bronze source | Seven managed Delta tables on Databricks | Current retail records and the active CSV release |
| History | Two [timestamp snapshots](../dbt_walmart/snapshots/history.yml) | Capture customer and product versions directly from the current Bronze image, before the model run |
| Silver technical | Five incremental merges, two small table rebuilds | Normalize fields, rank duplicates, compare each incoming key with its own stored timestamp and replace complete mappings |
| Silver business | Four ephemeral models | Compute local trading dates, recognize completed lines and combine historical attributes with the current Silver version |
| Gold | Six physical tables | Four dimensions, one line fact and one denormalized BI table |

The [incremental macro](../dbt_walmart/macros/changed_rows.sql) filters unchanged versions by key **before** ranking candidates. This reduces the number of rows sorted for update-light windows. The [measurement](testing.md#measure-incremental-selection) uses both Spark and DuckDB. An old order discovered during a backfill still loads if its key is missing. A global maximum timestamp could skip it. This approach scans the latest Bronze keys, which is appropriate for the demo. At higher volumes use a bounded change feed or a reliable batch ledger to prune scans.

### Slowly changing dimensions

[dbt snapshots](https://docs.getdbt.com/docs/build/snapshots) use `updated_at` and the source ID. The version's `dbt_scd_id` becomes the dimension key. One open version has a null end timestamp. Historical attributes come from closed snapshots. For the open row the dimension requires Silver to have the same source timestamp.

The fact uses the interval `valid_from <= ordered_at < valid_to`, with an open end for the current row. If the first observed update is later than creation, the first version covers that gap. The order flags `customer_history_estimated` and `product_history_estimated` identify that inference. Both flags are false throughout the reference year. Snapshots cannot recover changes overwritten between observations. The source uses logical inactivity for customers and products.

Store geography and category mappings use the current lookup values. A reporting reclassification can therefore affect old periods. The checkout price, cost and discount always come from the order line.

### Star schema and BI

```mermaid
erDiagram
    DIM_DATE ||--o{ FCT_SALES : date_key
    DIM_STORE ||--o{ FCT_SALES : store_id
    DIM_CUSTOMER ||--o{ FCT_SALES : customer_key
    DIM_PRODUCT ||--o{ FCT_SALES : product_key
    FCT_SALES ||--|| OBT_SALES : order_item_id
```

[The fact](../dbt_walmart/models/gold/facts/fct_sales.sql) retains all order statuses at one row per `order_item_id`. Closing, returning or cancelling an order can change the measures on all its lines. Gold rebuilds from Silver so those changes propagate even without a new item timestamp. [The OBT](../dbt_walmart/models/gold/obt/obt_sales.sql) prejoins the dimensions, omits names and email, and requests [liquid clustering](https://docs.getdbt.com/reference/resource-configs/databricks-configs) by sale date and store on Databricks. It skips automatic per-run optimization to limit compute. The local adapter uses an ordinary table.

| Measure | Definition |
| --- | --- |
| Completed orders | Distinct `order_id` where `is_completed` |
| Units sold | Sum of completed quantities |
| Net sales | Completed quantities × checkout prices less line discounts, before tax |
| Gross profit | Net sales less recognized checkout costs |
| Margin | Total gross profit divided by total net sales |
| Average basket | Total net sales divided by completed orders |

Use this query locally or on Databricks with the default schema prefix. [Monthly sales by channel](../dbt_walmart/analyses/monthly_sales.sql) provides another example.

```sql
select
    count(distinct order_id) as orders,
    sum(units_sold) as units,
    sum(net_sales) as sales_usd,
    sum(gross_profit) as profit_usd,
    round(100 * sum(gross_profit) / nullif(sum(net_sales), 0), 2) as margin_pct
from walmart_dev_gold.obt_sales
where is_completed and sale_year = 2025
```

Expected results are 18,806 orders, 110,339 units, $829,283.04 sales, $233,173.85 gross profit and 28.12% margin.

## Check serving readiness

The [generic tests](../dbt_walmart/macros/quality.sql) and [singular checks](../dbt_walmart/tests/) cover key uniqueness, allowed domains, relationships, source version agreement, contiguous histories, one current row, as-of key selection and checkout arithmetic. Bronze, the fact and the OBT are reconciled per line for recognized amounts, quantities, costs and profit. [The report](../scripts/report.py) also reconciles completed baskets and aggregate cents before writing HTML.

The runner invalidates stale results when a step starts. The report requires successful snapshot, run and test artifacts in chronological order. A failed model or test can leave materialized warehouse relations. Expose checked artifacts to readers only after success. The [portable CSV runner](../retail/runner.py) handles that gate with a separate database and an atomic release pointer.

## Verify the Databricks SQL without a workspace

```powershell
& $py -m scripts.warehouse check
& $py -m scripts.check_spark_sql
```

The first command compiles the Databricks target with an offline placeholder catalog and no introspective queries. The second recompiles, reads local Delta, supplies the actual dbt snapshot rows, replaces only relation names with local temporary views and executes the compiled SELECTs and tests in Spark. It compares the six Gold tables, including duplicate multiplicities, against DuckDB in both directions. This verifies query semantics. Unity Catalog permissions, managed Delta DDL, remote MERGE operations and warehouse connectivity still need a live workspace.

## Demonstrate a change safely

With the local PostgreSQL service running, this opt-in test creates a separate database and temporary lake, changes a membership and a price and inserts a sale. It then recovers a missing older order and retries. It verifies the new version keys resolve to the correct attributes and every previous BI row is unchanged. The test then compiles the alternate adapter against the same isolated history, runs the compiled checks in Spark and compares every Gold row.

```powershell
$env:WALMART_TEST_WAREHOUSE = "1"
try {
    & $py -m pytest -q tests/test_warehouse.py
} finally {
    Remove-Item Env:WALMART_TEST_WAREHOUSE
}
```
