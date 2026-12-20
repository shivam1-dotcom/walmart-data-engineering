# Walmart retail data engineering

**PostgreSQL → PySpark and Delta Lake → dbt → retail analytics**

This independent learning project has no affiliation with Walmart. It follows 20,000 synthetic checkouts from an operational database to a star schema and an interactive BI report. It demonstrates incremental loading, retry-safe backfills, historical pricing and customer attributes, order-level reconciliation and orchestration. All transactions, stores, products and customers are fictional.

[Quick preview](#preview-without-a-database) · [Local pipeline](#run-the-full-local-pipeline) · [Databricks](docs/step-03-bronze.md#run-on-databricks) · [dbt](docs/step-04-dbt.md) · [Airflow](docs/step-05-airflow.md) · [Interview guide](#interview-talking-points)

![2025 retail sales dashboard showing sales, margin, monthly seasonality, channel mix and store results](docs/images/sales-overview.png)

## Results from the 2025 sample

| Completed orders | Units | Gross sales | Discounts | Net sales | Gross profit | Average basket |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 18,806 | 110,339 | $851,477.70 | $22,194.66 | **$829,283.04** | $233,173.85 | $44.10 |

November led with **$122,768.11** in net sales, followed by December at **$120,113.90**. The [generator](sql_source/seed/generate.py) deliberately gives the holiday period extra weight. Electronics led sales, while grocery led unit volume. These are observations about the synthetic sample.

All 80,951 lines remain available for status analysis. Only the 76,089 lines on completed orders contribute to sales. A returned or cancelled basket contributes zero, as does a pending order. Discounts, unit prices and costs come from the transaction. The dashboard groups dates in the fulfilling store's time zone.

## Preview without a database

Use Python 3.13. Clone the repository or extract the source ZIP and open a terminal in the folder containing `pyproject.toml`. The preview uses a saved aggregate snapshot and does not run the pipeline.

**Linux or macOS**

```sh
python3.13 -m scripts.report --sample
```

Open `data/generated/retail-sales.html` in a browser. With all filters cleared for 2025, check for 18,806 completed orders and $829,283.04 in net sales.

**Windows PowerShell**

```powershell
py -3.13 -m scripts.report --sample
Invoke-Item .\data\generated\retail-sales.html
```

The sample requires only Python's standard library. Choose a month, region or fulfillment channel, then switch the category ranking between sales and units. Open **Pipeline** to inspect source counts, quality results and recognized revenue by status. [Preview that view](docs/images/pipeline.png). The report is a self-contained file with no network dependencies. Only tested aggregates are in [the sample](dashboard/sample.json).

## Architecture

```mermaid
flowchart TD
    PG[(PostgreSQL or Neon)] -->|JDBC or staged Parquet| SP
    CSV[Two curated lookup CSVs] --> S3[(Private S3 release)]
    S3 -->|Governed read or staged download| SP
    CSV -->|Offline option| SP
    SP[PySpark ingestion] -->|Key and timestamp MERGE| B[(Bronze Delta tables)]
    B -->|Successful boundaries| W[(Watermark log)]
    W -.->|Next window| SP
    B --> H[dbt customer and product snapshots]
    B --> S[Silver technical models]
    S --> E[Ephemeral business logic]
    H --> E
    E --> G[Gold dimensions and line fact]
    G --> O[Gold sales OBT]
    O --> BI[BI queries and dashboard]
    A[Airflow LocalExecutor] -.->|Trigger and wait| SP
    A -.->|Snapshot then run then test| H
```

| Component | Databricks route | Verified local route |
| --- | --- | --- |
| Source | Reachable PostgreSQL or staged extract | Project-local PostgreSQL 18.7 on loopback |
| Lookups | S3 release or managed volume | Checked-in CSVs, with S3 behavior tested using Moto |
| Lakehouse | Serverless notebook job and Unity Catalog managed Delta | Spark 4 and local Delta tables using the same ingestion code |
| Transformation | dbt-databricks and a SQL warehouse | dbt-duckdb reading a transactional copy of Delta, plus Databricks-compiled queries checked in Spark |
| Orchestration | Airflow on Docker Compose calls the Databricks Jobs API | DAG imports, dependency checks and local task commands executed independently of the scheduler |
| Consumption | SQL against the star schema or OBT | Self-contained report generated from `obt_sales` |

The local path needs no cloud credentials. Databricks Free Edition has [serverless and networking restrictions](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations). Use the staged volume route when PostgreSQL or S3 cannot be reached from the workspace. AWS storage and requests can incur [charges](https://aws.amazon.com/s3/pricing/).

## Run the full local pipeline

Start with Windows x64, Git for Windows and Python 3.13 with the Windows launcher. The first run downloads locked dependencies, a verified PostgreSQL distribution, Java 21 and Spark. Allow several GB of disk space. The [setup guide](docs/step-01-setup.md) includes prerequisite commands.

```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\run-local.ps1 -CheckSparkSql
Invoke-Item .\data\generated\retail-sales.html
```

The wrapper starts the bundled PostgreSQL server on `127.0.0.1:55432`, pins the source connection to that instance for its child processes, applies migrations, loads missing seed data, validates the source, ingests and reconciles Delta, runs dbt, and rebuilds the dashboard. Omit `-CheckSparkSql` to skip the extra cross-engine check. In VS Code **Terminal → Run Task → Retail: Run local pipeline** runs the shorter version. A repeated run preserves the seed and snapshot history.

The local runner leaves the database running for inspection. To stop it without deleting data, run `.\.venv\Scripts\python.exe scripts/local_postgres.py stop`. For Neon or another existing database, use [the manual setup](docs/step-02-postgresql.md#use-an-existing-postgresql-or-neon-database).

### Build one layer at a time

| Step | Read | What to verify |
| --- | --- | --- |
| 1 | [VS Code, Git and dependencies](docs/step-01-setup.md) | Locked Python environment and ignore rules |
| 2 | [Source and synthetic seed](docs/step-02-postgresql.md) | Five business tables, seven integrity checks, deterministic totals |
| 3 | [Spark ingestion and S3](docs/step-03-bronze.md) | Seven Delta tables, logged watermarks, backfill and interrupted-run recovery |
| 4 | [dbt and BI](docs/step-04-dbt.md) | Two snapshots, seven Silver tables, four ephemeral models, six Gold tables |
| 5 | [Airflow and Docker](docs/step-05-airflow.md) | A local replay DAG and a Databricks ingestion DAG with retries |
| 6 | [Report generator](scripts/report.py) and [aggregation SQL](dashboard/aggregate.sql) | Distinct baskets, category totals, cents and status reconciliation |

### Data contracts

| Table | Grain | Baseline rows |
| --- | --- | ---: |
| `retail.stores` | Physical store | 12 |
| `retail.customers` | Shopper | 2,000 |
| `retail.products` | SKU | 240 |
| `retail.orders` | Checkout | 20,000 |
| `retail.order_items` | Product line within an order | 80,951 |
| `category_map` and `state_regions` | Unique mapping code | 8 and 11 |
| `dim_customer` and `dim_product` | Version of a shopper or product | 2,000 and 240 initially |
| `dim_date` and `dim_store` | Trading date or store | 365 and 12 |
| `fct_sales` and `obt_sales` | One row per order item | 80,951 each |

The [DDL](sql_source/ddl/001_retail.sql) defines constraints and timestamp triggers. The [source registry](databricks_notebooks/config/sources.py) defines the data types, keys and timestamps used during ingestion. The [Gold schema](dbt_walmart/models/gold/schema.yml) documents measures and dimension references.

```mermaid
erDiagram
    STORES ||--o{ CUSTOMERS : home_store
    STORES ||--o{ ORDERS : fulfills
    CUSTOMERS ||--o{ ORDERS : places
    ORDERS ||--|{ ORDER_ITEMS : contains
    PRODUCTS ||--o{ ORDER_ITEMS : identifies
```

## Verify the project

Run after the full local setup with PostgreSQL running. Opt-in integration tests create separate databases and temporary Delta and DuckDB files. The normal `pytest` invocation skips the service-dependent tests.

```powershell
$py = ".\.venv\Scripts\python.exe"
$env:WALMART_TEST_LOCAL = "1"
$env:WALMART_TEST_SPARK = "1"
$env:WALMART_TEST_WAREHOUSE = "1"
try {
    & $py -m pytest -q
} finally {
    Remove-Item Env:WALMART_TEST_LOCAL, Env:WALMART_TEST_SPARK, Env:WALMART_TEST_WAREHOUSE
}
.\.venv\Scripts\ruff.exe check sql_source databricks_notebooks scripts tests airflow
& $py -m scripts.warehouse check
& $py -m scripts.check_spark_sql
```

The reference build passed **115 dbt tests**. Local Spark ran the same 115 compiled SQL checks and matched all six Gold tables against the DuckDB output. This includes [per-line reconciliation](dbt_walmart/tests/reconcile_bronze_to_gold.sql), [SCD intervals](dbt_walmart/macros/quality.sql), [payment and status checks](dbt_walmart/models/silver/technical/schema.yml) and [money calculations](dbt_walmart/tests/check_line_amounts.sql).

Docker Compose configuration and the Airflow DAGs were validated separately. Live AWS, Databricks, and a running container scheduler require their respective accounts or runtimes. [The orchestration guide](docs/step-05-airflow.md) covers deployment, triggers, secrets and recovery.

## Repository layout

```text
walmart-data-engineering/
├── .vscode/                        Interpreter, task and extension settings
├── airflow/
│   ├── dags/walmart_retail.py       Cloud ingestion and local replay DAGs
│   ├── include/                     Blank runtime configuration
│   ├── tests/                       Real Airflow SDK checks
│   └── Dockerfile                   Airflow image with a separate dbt environment
├── dashboard/                       SQL, aggregate sample and offline presentation
├── data/
│   ├── generated/                   Ignored local reports
│   ├── landing/                     Ignored staging batches
│   └── lookups/                     Category and state mappings
├── databricks_notebooks/
│   ├── config/                      Table contracts
│   ├── ingestion/                   Readers, validation, incremental jobs
│   ├── shared/                      Delta target, UTC windows and staging
│   ├── bronze_job.py                Notebook entry point
│   ├── setup_unity.sql              Schema and managed volume setup
│   └── check_bronze.sql             Operational checks
├── dbt_walmart/
│   ├── analyses/                    Monthly sales query
│   ├── macros/                      Incremental selection, calendar, SCD and tests
│   ├── models/
│   │   ├── sources/                 Bronze contracts
│   │   ├── silver/                  technical/ and business/
│   │   └── gold/                    dimensions/, facts/ and obt/
│   ├── snapshots/                   Customer and product history
│   ├── tests/                       Singular reconciliation tests
│   ├── dbt_project.yml
│   └── profiles.yml.example         Credential-free template
├── docs/                            Setup, operating guides and report screenshots
├── scripts/                         Setup, validation, job and reporting commands
├── sql_source/                      Migrations, Python seed and validation SQL
├── tests/                           Python and integration tests
├── .env.example
├── databricks.yml                   Serverless job bundle
├── docker-compose.yml
├── pyproject.toml
└── uv.lock
```

## Interview talking points

- **How do you avoid missing late sales?** Bronze overlaps successive time windows and merges by primary key and update timestamp. Silver compares each key to its own version. The [history test](tests/test_warehouse.py) proves that a missing older row can return even after newer orders arrive.
- **What happens if only part of a batch lands?** Delta commits individual tables. The pipeline records all new watermarks together only after the entire batch succeeds. The [failure test](tests/test_bronze_spark.py) stops a merge partway through and verifies that the retry finishes without duplicating a sale.
- **How do you keep old prices correct?** The order line stores the actual checkout price and cost. Type 2 history supplies the attributes in effect at the sale instant. Sales before the earliest observed version carry an explicit estimate flag.
- **Why keep a star and an OBT?** The star exposes conformed dimensions and a consistent line grain. The OBT removes repeated BI joins. Both retain the same 80,951 keys. A custom test checks the amounts line by line.
- **Where can totals mislead?** Summing distinct basket counts across categories double-counts mixed baskets. The dashboard aggregates baskets separately from category amounts. It computes margin from total dollars.
- **What would change at higher volume?** Capture database log changes for hard deletes and intervening versions, prune incremental scans using change batches, and publish validated Gold tables through a controlled view switch. The current timestamp approach can miss transactions that outlive its overlap.

## Keep secrets local

Only blank credential templates belong in Git. The project ignores local databases, cloud configuration, staged extracts, dbt artifacts and runtime secrets. The Docker build uses an allowlist. Use synthetic inputs for the included demo and review any replacement data before sharing an exported report.


## Contribute

See [CONTRIBUTING.md](CONTRIBUTING.md) for setup, tests and the review checklist. Read the [security policy](SECURITY.md) before sharing logs or reporting a vulnerability.

Original project code and documentation are available under the [MIT License](LICENSE). Third-party dependencies retain their own licenses.
