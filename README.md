# Walmart retail data engineering

A portfolio project that follows synthetic US retail orders from checkout to analytics. It is independent of Walmart. All stores, products, customers and transactions are fictional.

**Implemented** · [VS Code environment](docs/step-01-setup.md) · [PostgreSQL source](docs/step-02-postgresql.md) · [Spark and Delta ingestion](docs/step-03-bronze.md)

**Verified locally** · PostgreSQL 18, PySpark 4, Delta Lake, CSV lookups, safe retries, backfills and reconciliation. S3 and Databricks are configured through optional cloud paths. Live deployment requires your own credentials and workspace access.

**Next milestones** · dbt Silver and Gold models, SCD Type 2 snapshots and Airflow orchestration through Docker Compose.

## First result

In the default 2025 sample, **18,806 completed orders** account for **$829,283.04** in pre-tax merchandise sales. The [reconciliation query](sql_source/validation/sales_summary.sql) uses the price paid on each line and excludes cancelled, returned and pending orders.

| Source table | Grain | Baseline rows |
| --- | --- | ---: |
| `retail.stores` | One store | 12 |
| `retail.customers` | One customer | 2,000 |
| `retail.products` | One SKU | 240 |
| `retail.orders` | One checkout | 20,000 |
| `retail.order_items` | One product line in a checkout | 80,951 |

## Run locally in VS Code

Use Windows x64, Git and Python 3.13. Start in the repository root. The [setup guide](docs/step-01-setup.md) covers tool installation. To run on an existing PostgreSQL or Neon database instead, follow [the connection instructions](docs/step-02-postgresql.md#use-an-existing-postgresql-or-neon-database).

```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\setup.ps1
$py = ".\.venv\Scripts\python.exe"
& $py scripts/local_postgres.py start
& $py -m sql_source init
& $py -m sql_source seed
& $py -m sql_source validate
```

The first Windows startup downloads and verifies the PostgreSQL 18.7 archive from EDB. It creates a loopback-only server, a database and an application login. Check the target first if you already have `DATABASE_URL` set. No cloud account is needed for these commands.

Initialization and seeding are safe to repeat. A second seed with the same settings reports `"loaded": false`. Seven integrity checks should each report zero violations.

## Load Bronze with Spark

The optional Windows runner uses a project-local Java 21 installation. The first run downloads Spark and its dependencies. Leave the local PostgreSQL server running.

```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\setup-spark.ps1
& $py -m databricks_notebooks local
& $py -m databricks_notebooks verify
```

```mermaid
flowchart LR
    PG[(PostgreSQL)] -->|JDBC| SP[PySpark]
    PG -->|Repeatable-read Parquet| V[Unity Catalog volume]
    CSV[Two lookup CSVs] -->|Local| SP
    CSV --> S3[(Private S3)]
    S3 -->|Staged download| V
    S3 -->|Governed read| SP
    V --> SP
    SP -->|Merge by key and timestamp| D[(Five Bronze Delta tables)]
    SP -->|Validate and replace| L[(Two lookup Delta tables)]
    D --> LOG[Successful batch log]
    L --> LOG
    LOG -->|Next lower bound| SP
```

The routes are alternatives. The local test used PostgreSQL JDBC and the checked-in CSVs. The [cloud guide](docs/step-03-bronze.md) covers serverless compute, staged transfers, and direct reads through governed connections.

| Observed run | Source rows in scope | Logical changes | Cursor result |
| --- | ---: | ---: | --- |
| Baseline | 103,203 retail records and 19 lookups | 103,222 | Five initialized |
| Retry | 0 retail records and 19 lookups | 0 | Five advanced |
| November 2025 backfill | 2,914 orders and 11,940 lines | 0 | All preserved |

An independent reader compared every business column in the seven local Delta tables with PostgreSQL or its CSV source. The [failure recovery test](tests/test_bronze_spark.py) also changes two customer and product versions and inserts sales in a disposable database.

## PostgreSQL source model

```mermaid
erDiagram
    STORES ||--o{ CUSTOMERS : "home store"
    STORES ||--o{ ORDERS : fulfills
    CUSTOMERS ||--o{ ORDERS : places
    ORDERS ||--|{ ORDER_ITEMS : contains
    PRODUCTS ||--o{ ORDER_ITEMS : identifies
    STORES {
        bigint store_id PK
        string store_number UK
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
        string category_code
        decimal unit_price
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
        int quantity
        decimal unit_price
        decimal discount_amount
        decimal line_total
    }
```

The diagram shows selected fields. The [full DDL](sql_source/ddl/001_retail.sql) defines checks, foreign keys and indexes. Every table includes timezone-aware `created_at` and `updated_at` columns. The database advances `updated_at` on writes. A composite index on the timestamp and primary key supports paging when several rows share a timestamp.

## What to inspect

| Question | Where to look |
| --- | --- |
| How does a seed retry avoid duplicating sales? | [Seed loader](sql_source/seed/load.py) and [migration history](sql_source/database.py) |
| How do timezone, membership and seasonality affect sales? | [Generator](sql_source/seed/generate.py) and [catalog](sql_source/seed/catalog.py) |
| What happens if a batch fails or a SKU price changes? | [PostgreSQL integration tests](tests/test_postgres.py) |
| How are the expected dollar amounts reproduced? | [Step 2 walkthrough](docs/step-02-postgresql.md#reconcile-the-baseline) |

## Repository layout

```text
walmart-data-engineering/
├── .vscode/                       Interpreter and extension recommendations
├── airflow/
│   ├── dags/
│   ├── include/
│   └── tests/
├── data/
│   ├── generated/                 Ignored synthetic exports
│   ├── landing/                   Ignored local extracts
│   └── lookups/                   Product department and store region CSVs
├── databricks_notebooks/
│   ├── __main__.py                Local, S3 and volume commands
│   ├── bronze_job.py              Databricks notebook entry point
│   ├── setup_unity.sql            Schema and managed volume
│   ├── check_bronze.sql           Operational and reconciliation queries
│   ├── config/sources.py          Source and lookup registry
│   ├── ingestion/                 Readers, run planning and writes
│   ├── shared/                    Time windows, staging and Delta targets
│   └── verify.py                  Independent local validation
├── dbt_walmart/
│   ├── analyses/
│   ├── macros/
│   ├── models/
│   │   ├── sources/
│   │   ├── silver/
│   │   │   ├── technical/
│   │   │   └── business/
│   │   └── gold/
│   │       ├── dimensions/
│   │       ├── facts/
│   │       └── obt/
│   ├── snapshots/
│   └── tests/
├── docs/
│   ├── step-01-setup.md
│   ├── step-02-postgresql.md
│   └── step-03-bronze.md
├── scripts/
│   ├── local_postgres.py
│   ├── publish.ps1
│   ├── setup-spark.ps1
│   └── setup.ps1
├── sql_source/
│   ├── __main__.py                Command line interface
│   ├── database.py                Migrations and validation
│   ├── ddl/001_retail.sql
│   ├── seed/
│   │   ├── catalog.py
│   │   ├── generate.py
│   │   ├── load.py
│   │   └── rows.py
│   └── validation/
│       ├── checks.sql
│       └── sales_summary.sql
├── tests/
│   ├── conftest.py
│   ├── test_bronze.py
│   ├── test_bronze_spark.py
│   ├── test_generator.py
│   ├── test_postgres.py
│   └── test_setup.py
├── .env.example
├── .gitignore
├── pyproject.toml
├── uv.lock
└── README.md
```

## Test and stop

After both setup commands, keep the local server running for the integration tests. They create and remove a dedicated temporary database on that local server. Without the opt-in flag, pytest runs only the offline tests.

```powershell
$env:WALMART_TEST_LOCAL = "1"
$env:WALMART_TEST_SPARK = "1"
.\.venv\Scripts\python.exe -m pytest -q
Remove-Item Env:WALMART_TEST_LOCAL, Env:WALMART_TEST_SPARK
.\.venv\Scripts\ruff.exe check sql_source databricks_notebooks scripts tests
.\.venv\Scripts\python.exe scripts/local_postgres.py stop
```

The database persists between restarts. Keep `.env`, `.local/` and `.tools/` private. After committing reviewed files, use [the GitHub instructions](docs/step-01-setup.md#5-publish-the-initial-commit-once) to publish to your own private repository.
