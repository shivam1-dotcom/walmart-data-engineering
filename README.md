# Retail data engineering framework

[![Retail pipeline checks](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/workflows/checks.yml/badge.svg?branch=main)](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/workflows/checks.yml?query=branch%3Amain)
[![Python 3.13](https://img.shields.io/badge/Python-3.13-306998)](pyproject.toml)
[![License MIT](https://img.shields.io/badge/license-MIT-267354)](LICENSE)
[![Demo data synthetic](https://img.shields.io/badge/demo%20data-synthetic-455574)](docs/dependencies.md#data-provenance)

Turn retail transactions into a tested sales warehouse and a self-contained dashboard. Start with seven CSV files on a laptop or use PostgreSQL, Spark, Delta Lake and dbt to practice incremental ingestion, historical pricing and failure recovery. Both routes use the same retail model and financial checks.

**Independent project. No affiliation with or endorsement by Walmart.** All bundled customers, stores, products and sales are synthetic. The Walmart-themed dataset and the smaller Corner Market example demonstrate the same contracts.

[Quick start](docs/quickstart.md) · [Configuration](docs/configuration.md) · [Data dictionary and ER diagram](docs/data-dictionary.md) · [Verification](docs/verification-results.md) · [Contribute](CONTRIBUTING.md) · [Roadmap](docs/roadmap.md)

![Offline sales report with monthly sales, category ranking, channels and store performance](docs/images/sales-overview.png)

## Preview without a database

[Download the video · 3 min 9 sec](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/download/v0.2.0/retail-walkthrough.mp4) · [Get the offline tutorial](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/download/v0.2.0/retail-walkthrough.zip) · [Read the transcript](docs/walkthrough/transcript.md)

Follow November pickup sales in Seattle from a filtered sales view to its CSV export and the checks behind the figures. Extract the tutorial ZIP and open **`index.html`** to watch by chapter, open the dashboard and compare your results with the included export. [Tutorial and captions](docs/walkthrough/README.md).

[Download the v0.2.0 offline dashboard](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/download/v0.2.0/retail-dashboard.zip), extract the ZIP and open `retail-sales.html`. This standalone report contains synthetic aggregates. [Release notes and checksums](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/tag/v0.2.0) are available with the source.

### Generate the same preview from source

Use Python 3.13. The preview needs only the standard library. On Windows, `py -3.13` can replace `python`.

```sh
git clone https://github.com/shivam1-dotcom/walmart-data-engineering.git
cd walmart-data-engineering
python -m retail sample
```

Open **`data/generated/retail-sales.html`** in a browser. Select November to see $122,768.11 in synthetic sales. Filter by year, region, store or channel, compare profitability, and export the selected aggregates as CSV. The pipeline view shows the last verified run. Every asset is embedded for offline use.

[Profitability preview](docs/images/profit.png) · [Pipeline health](docs/images/pipeline.png) · [Mobile layout](docs/images/sales-overview-mobile.png)

## Build a warehouse with no cloud services

Install [Python and uv](docs/step-01-setup.md). The first sync downloads dependencies. After that the portable path runs locally without PostgreSQL, a JVM, Docker or cloud credentials.

```sh
uv sync --locked --group warehouse
uv run --no-sync python -m retail doctor
uv run --no-sync python -m retail demo
uv run --no-sync python -m retail demo
```

The [Corner Market profile](examples/corner-market/retail.toml) maps unfamiliar headers and status codes to a canonical model. Its nine baskets contain 13 lines. Six completed baskets earn **$83.50 net sales**. On the second run, expect zero source writes in all seven tables. Each successful run prints its report path and advances `.local/retail/corner-market/current.json`. A failed build leaves the previous release available.

For your own data, copy the example to an ignored directory, give it a unique ID and provide seven complete CSVs. Map names and supported values in TOML. Validate before publishing. [Follow the walkthrough](docs/quickstart.md#3-try-custom-csvs) or run `python -m retail --help`.

## Architecture

```mermaid
flowchart TB
    PG["PostgreSQL or Neon"] -->|JDBC or typed Parquet| SP["PySpark ingestion"]
    REF["Local or S3 mapping releases"] --> SP
    CSV["Retailer CSVs and TOML"] -->|stage| SP
    CSV -->|portable run| LOCAL["DuckDB Bronze"]
    SP --> DELTA["Delta Bronze and run log"]
    DELTA -->|version-checked copy| LOCAL
    DELTA -->|Unity Catalog| CLOUD["Databricks SQL"]
    LOCAL --> B["dbt sources"]
    CLOUD --> B
    B --> HIST["Customer and product snapshots"]
    B --> SIL["Incremental Silver and mappings"]
    HIST --> LOGIC["Ephemeral business models"]
    SIL --> LOGIC
    LOGIC --> STAR["Gold dimensions and sales fact"]
    STAR --> OBT["BI sales table"]
    OBT --> TEST["Tests and reconciliation"]
    TEST -->|local results| HTML["Offline HTML and filtered CSV"]
    AF["Airflow in Docker"] -.->|start job or load Delta| DELTA
    AF -.->|snapshot, run, test| B
```

| Layer | Behavior | Failure boundary |
| --- | --- | --- |
| Bronze | Strict contracts, typed batches, overlapping UTC windows, primary-key merges and versioned reference files | A single run-log append advances cursors after all writes. Individual Delta writes are separate transactions. |
| History and Silver | Two timestamp snapshots, five incremental models, two lookup models and four ephemeral joins | Equal-time payload conflicts fail. Missing older keys can still enter Silver. |
| Gold | Four dimensions, one sales fact and a denormalized BI table at line grain | Validate the correct historical keys, item coverage, status, costs, discounts, sales and gross profit. |
| Reporting | Checked aggregates, distinct baskets and integer cents | Only tested portable revisions advance the current pointer. The full warehouse requires readers to wait for successful tests. |

Timestamp-based loading can miss a commit older than its overlap. It cannot recover hard deletes or changes overwritten between snapshots. Use one writer per namespace, preserve source history where required, and [reconcile or backfill](docs/step-03-bronze.md#backfill-an-interval) when records arrive late.

## Results from the 2025 sample

| Checkouts | Completed | Units sold | Gross sales | Discounts | Net sales | Gross profit |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 20,000 | 18,806 | 110,339 | $851,477.70 | $22,194.66 | **$829,283.04** | **$233,173.85** |

The star and BI table each retain 80,951 lines across all statuses. Only 76,089 completed lines contribute revenue. The average completed basket is $44.10. Gross margin is 28.12%. These figures describe the [seeded scenario](sql_source/seed/generate.py), with illustrative holiday weighting and store-local dates. They do not describe a real retailer.

## Run the full local pipeline

On Windows x64 with Git, the Python launcher and Python 3.13, use a clean checkout with several GB free. This installs a project-local PostgreSQL server, Java 21 and Spark, loads the larger example and compares both SQL targets.

```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\run-local.ps1 -CheckSparkSql
Invoke-Item .\data\generated\retail-sales.html
```

The helper leaves its loopback PostgreSQL server running. Stop it without deleting data with `.\.venv\Scripts\python.exe -m scripts.local_postgres stop`. For Linux use the [integration recipe](docs/testing.md#linux-and-macos) or [a dedicated PostgreSQL instance](docs/step-02-postgresql.md#use-an-existing-postgresql-or-neon-database). On macOS the portable demo and replay are verified.

| Step | Guide |
| --- | --- |
| 1 | [Set up VS Code and restore the lock](docs/step-01-setup.md) |
| 2 | [Create the source, seed it and validate totals](docs/step-02-postgresql.md) |
| 3 | [Run Spark, stage Parquet, publish lookups or use a Unity Catalog volume](docs/step-03-bronze.md) |
| 4 | [Build dbt snapshots, Silver, the star and BI table](docs/step-04-dbt.md) |
| 5 | [Start Airflow and replay a local Delta lake](docs/step-05-airflow.md) |

A local run never needs paid infrastructure. [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) restricts networking and compute. The staged path avoids inbound connections to a laptop. Optional [S3 storage and requests](https://aws.amazon.com/s3/pricing/) can incur costs. Live cloud integration still requires environment-specific verification.

## Verify a fresh synthetic run

[Run the verification guide](docs/free-edition.md) to create a temporary loopback database, rebuild the complete fixture, replay Delta ingestion and compare every Gold row across SQL engines. With the Spark environment and local database ready, run the following in the activated virtual environment.

```sh
python -m deployment.local_run
python -m deployment.cloud_run plan
```

[See the measured results](docs/verification-results.md). These commands stay local. Live verification requires a signed-in Free Edition workspace and an explicit confirmation. An optional S3 step checks the AWS Free account plan before accessing S3. The repository contains no cloud credentials or live deployment receipt.

## Verify the project

```sh
uv run --no-sync ruff check .
uv run --no-sync ruff format --check .
uv run --no-sync python -m pytest -q
uv run --no-sync python -m scripts.warehouse check --quiet
```

The default suite skips integrations that need a service. [Full tests and benchmarks](docs/testing.md) cover real PostgreSQL, Spark, Delta, DuckDB, simulated S3 and SDK requests, offline Chrome and containerized Airflow. CI enforces 85% Python statement coverage. See [the audit](docs/audit.md) for observed results and scope. Local Spark executed 125 compiled Databricks SQL checks and matched all six Gold tables on the full reference build. This leaves managed permissions, remote writes and warehouse behavior to verify in a workspace.

## Repository layout

```text
.
├── .github/                 CI, dependency updates and contribution templates
├── .vscode/                 Interpreter guidance and project tasks
├── deployment/              Isolated local verification and optional cloud checks
├── retail/                  Retailer profiles, CSV validation, CLI and releases
├── sql_source/              DDL, deterministic seed and independent checks
├── data/                    Synthetic lookups and ignored local outputs
├── examples/corner-market/  Complete second retailer, including mappings
├── databricks_notebooks/    Registry, Spark ingestion, Delta, S3 and verification
├── dbt_walmart/             Sources, macros, snapshots, models, analyses and tests
├── airflow/                 Docker image, DAGs, runtime template and graph tests
├── dashboard/               Aggregate fixture, SQL, HTML, CSS and JavaScript
├── scripts/                 Setup, execution, measurement and report commands
├── tests/                   Contract, integration and browser checks
├── docs/                    Guides, diagrams, screenshots and audit
├── databricks.yml           Optional notebook job bundle
├── docker-compose.yml       Local orchestration
├── pyproject.toml           Python constraints, quality and coverage
└── uv.lock                  Reproducible dependency graph
```

## Interview talking points

- **How do you avoid missing late sales?** Bronze overlaps successive time windows and merges by primary key and update timestamp. Silver compares each key to its own version. The [history test](tests/test_warehouse.py) proves that a missing older row can return even after newer orders arrive.
- **What happens if only part of a batch lands?** Delta commits individual tables. The pipeline records all new watermarks together only after the entire batch succeeds. The [failure test](tests/test_bronze_spark.py) stops a merge partway through and verifies that the retry finishes without duplicating a sale.
- **How do you keep old prices correct?** The order line stores the actual checkout price and cost. Type 2 history supplies the attributes in effect at the sale instant. Sales before the earliest observed version carry an explicit estimate flag.
- **Why keep a star and an OBT?** The star exposes conformed dimensions and a consistent line grain. The OBT removes repeated BI joins. Both retain the same 80,951 keys. A custom test checks the amounts line by line.
- **Where can totals mislead?** Summing distinct basket counts across categories double-counts mixed baskets. The dashboard aggregates baskets separately from category amounts. It computes margin from total dollars.
- **What would change at higher volume?** Capture database log changes for hard deletes and intervening versions, prune incremental scans using change batches, and publish validated Gold tables through a controlled view switch. The current timestamp approach can miss transactions that outlive its overlap.

## Contribute and operate safely

Start with a [beginner task](CONTRIBUTING.md#good-first-contributions), [troubleshooting](docs/troubleshooting.md) or the [roadmap](docs/roadmap.md). Review the [changelog](CHANGELOG.md), [code of conduct](CODE_OF_CONDUCT.md) and [security policy](SECURITY.md). Keep real inputs and generated reports private. A filtered HTML report still contains every embedded aggregate.

Original code and documentation use the [MIT license](LICENSE). Third-party software retains its [own licensing terms](docs/dependencies.md).
