# Configuration and commands

Run from the repository root with Python 3.13. Examples assume an active project interpreter. Prefix a command with `uv run --no-sync` after [environment setup](step-01-setup.md). The [portable demo](quickstart.md) needs no service configuration.

## Retailer profiles

Copy [the complete example](../examples/corner-market/retail.toml) and its `csv` directory to an ignored location. The profile is UTF-8 TOML. The parser rejects unknown keys and ambiguous aliases. Use synthetic, authorized inputs.

```toml
id = "neighborhood"
title = "Neighborhood Market"
input = "csv"
bronze_schema = "neighborhood_raw"
schema_prefix = "neighborhood"

[files]
orders = "receipts.csv"

[columns.orders]
order_id = "receipt"
sales_channel = "fulfillment"

[values."orders.status"]
settled = "completed"
void = "cancelled"

[values."orders.sales_channel"]
counter = "in_store"
collect = "pickup"
```

| Option | Default | Meaning |
| --- | --- | --- |
| `id` | Required | Dataset and release directory. Start with a lowercase letter, use lowercase letters, digits, `_` or `-`, at most 48 characters. Windows device names are rejected. Never reuse across unrelated retailers. |
| `title` | Dataset ID | Printable label, 1–64 characters. Used in offline exports. |
| `input` | `.` | Directory resolved relative to the TOML file. The seven files must be distinct regular files directly in it. |
| `bronze_schema` | `walmart_bronze` | Dedicated DuckDB source schema for this retailer. Must differ from system and derived schemas. |
| `schema_prefix` | `walmart_dev` | Local dbt namespace for `_history`, `_silver` and `_gold`. Both schema settings start with a lowercase letter and allow lowercase letters, digits and underscores, up to 48 characters. Use a new ID for namespace changes. |
| `[files]` | `<table>.csv` | Override the basename for any canonical table. Filenames begin with a letter or number and may contain spaces, dots, hyphens and underscores. No paths or symlinks. |
| `[columns.<table>]` | Canonical names | Each left side is a canonical field. Each right side is its exact CSV header. Unmapped fields retain their names. Header order may change. Extra, repeated or missing fields fail. |
| `[values."<table>.<column>"]` | Identity | Map input strings to canonical values for order status, sales channel, payment method, store type or reporting region. See [allowed values](data-dictionary.md#values-and-constraints). |

CSV mode uses complete images and assumes a single retailer, US geography, USD and order-level completion. It does not accept arbitrary schemas or mixed currencies. Add genuinely new fields in the registry, DDL or feed adapter, typed staging, model SQL, tests and dictionary together.

## Command reference

| Command after `python -m` | Inputs and behavior |
| --- | --- |
| `retail doctor` | Print Python and adapter versions. A missing optional package appears as `null`. No connectivity check. |
| `retail sample` | Rebuild `data/generated/retail-sales.html` from the saved aggregate. Standard library only. |
| `retail demo` | Run the bundled Corner Market project. |
| `retail validate --config PATH` | Check all CSV contracts, references and amounts. No release is created. |
| `retail run --config PATH` | Validate, merge, snapshot, transform, test, reconcile and publish to `.local/retail/<id>/`. |
| `retail stage --config PATH --batch ID --end ISO` | Write a new immutable batch to `data/landing/<ID>`. A simple batch ID is 1–80 letters, numbers, underscores or hyphens. Use a past exclusive cutoff later than every update, with a UTC offset. |
| `scripts.local_postgres start`, `status` or `stop` | Optional Windows x64 server on `127.0.0.1:55432`. Local state under `.local/postgres`. |
| `sql_source init`, `seed`, `validate` | Example DDL and generator target `retail`. Seed defaults are `--customers 2000 --orders 20000 --year 2025 --seed 42`. Counts must be positive. Use a completed year from 2000. A new seed configuration needs an empty dedicated source. |
| `sql_source demo-change --batch-id ID` | Persist one sample change per ID. Accepts letters, digits, underscores and hyphens, 1–64 characters. |
| `databricks_notebooks s3-publish` | Publish two synthetic CSV mappings to an existing private bucket. Makes AWS requests. |
| `databricks_notebooks stage` | Use a repeatable-read source snapshot. Optional `--since ISO` defaults to 1970-01-01 UTC. `--s3-release HASH` downloads a specific 20-hex-digit lookup release. |
| `databricks_notebooks upload --batch ID --volume PATH` | Upload a staged batch to `/Volumes/catalog/schema/volume` with the Databricks SDK. Use ordinary SQL identifiers for all three path segments. |
| `databricks_notebooks local` | By default use loopback JDBC. `--batch ID` selects staged input. Optional `--overlap-minutes N` overrides the environment. Pair `--start ISO --end ISO` for a backfill. Repeat `--table NAME` only for backfills. |
| `databricks_notebooks verify` | Compare the local lake with the configured PostgreSQL source. Use only when they represent the same dataset. |
| `scripts.warehouse local` or `databricks` | By default execute the complete sequence. `--step` accepts `load` (local only), `snapshot`, `run`, `test`, `debug` or `docs`. `--quiet` reduces dbt output. The cloud target contacts a workspace. |
| `scripts.warehouse check` | Offline full-refresh compilation for Databricks. Allows `--quiet` and rejects `--step`. |
| `scripts.check_spark_sql` | Compile the Databricks target, supply local Delta and snapshot data, execute SQL in local Spark and check both directions of Gold row equality. |
| `scripts.report` | Use successful local warehouse results. `--sample` uses the aggregate fixture. `--save-sample` overwrites the tracked fixture and is restricted to reference totals. Review provenance and the diff first. |
| `scripts.demo` | Windows reference build. `--check-spark-sql` adds adapter parity. The PowerShell wrapper accepts `-CheckSparkSql`. |
| `scripts.benchmark` | `--engine duckdb` or `spark`, `--keys 200000` and `--repeats 9` by default. Uses synthetic keys, independent of service credentials. |
| `scripts.prepare_airflow` | Create missing ignored local Compose keys and runtime template. Reject invalid existing keys. |
| `scripts.trigger_bronze` | Submit or reattach to a Databricks job and wait for explicit success. Requires unattended settings and one input mode. |

Example staged CSV conversion from the project root, with an unused ID and the unchanged bundled inputs.

```sh
python -m retail stage --config examples/corner-market/retail.toml --batch corner_01 --end 2026-01-01T00:00:00Z
```

Use a clean dedicated checkout for `python -m databricks_notebooks local --batch corner_01`. The local Spark lake path `.local/bronze` is shared by every Spark invocation in a checkout. A profile ID isolates the portable warehouse only.

## Environment variables

[Root template](../.env.example) serves the source and ingestion CLIs. [Airflow template](../airflow/include/runtime.env.example) becomes `airflow/.env` and is mounted for the scheduler. Nonempty process values normally take precedence. The Bronze CLI imports missing entries with `setdefault`, so unset an already defined empty shell value. Direct dbt CLI invocations do not load these templates automatically. Keep templates credential-free.

| Setting | Use |
| --- | --- |
| `DATABASE_URL` | Direct PostgreSQL URI or libpq settings, with host and database. Local JDBC also needs user and password and restricts the host to `127.0.0.1` or `localhost`. Use TLS for remote staging and prefer `sslmode=verify-full` with a trusted root. |
| `RETAIL_SOURCE_SCHEMA` | Existing PostgreSQL schema, default `retail`, lowercase SQL identifier. The staged manifest supplies this setting for a staged read. |
| `RETAIL_BRONZE_SCHEMA` | Managed schema used by the notebook trigger and dbt, default `walmart_bronze`. Keep both sides consistent. The standard local Spark importer uses the fixed default. |
| `RETAIL_OVERLAP_MINUTES` | Nonnegative integer, default 5. Set to cover normal commit delay. Use wider backfills and reconciliation for older updates. |
| `AWS_PROFILE`, `AWS_REGION` | Optional SDK profile and region. Template region `us-east-1`. Use external credentials. |
| `S3_BUCKET`, `S3_LOOKUP_PREFIX` | Existing private bucket name without scheme, plus slash-separated object prefix, default `walmart/lookups/`. Only required for S3 operations. |
| `DATABRICKS_CONFIG_PROFILE` | Optional existing SDK profile for local uploads. Configure login outside the repository. |
| `DATABRICKS_HOST` | Workspace HTTPS origin, including scheme, without a path. |
| `DATABRICKS_HTTP_PATH` | SQL warehouse path `/sql/1.0/warehouses/<id>`. |
| `DATABRICKS_CATALOG` | Existing writable Unity Catalog catalog. Use an ordinary SQL identifier. |
| `DBT_SCHEMA` | Cloud dbt prefix, default `walmart_dev`. |
| `DATABRICKS_TOKEN` | Required by this unattended scheduler path. The wrapper passes the dbt value as `DBT_ENV_SECRET_DATABRICKS_TOKEN` for redaction. Use interactive OAuth for local cloud dbt when available. |
| `DATABRICKS_JOB_ID` | Positive integer identifying an existing compatible notebook job. |
| `DATABRICKS_BATCH_PATH` | Input A. Immutable `/Volumes/<catalog>/<schema>/<volume>/<batch>`. |
| `DATABRICKS_JDBC_CONNECTION` | Input B. Managed connection name, together with a lookup path. No connection strings in job parameters. |
| `WALMART_STAGE_URL` | Input C. PostgreSQL URL reachable from the scheduler. Stages a fresh snapshot under `/Volumes/<catalog>/walmart_landing/retail`. |
| `DATABRICKS_LOOKUP_PATH` | Governed S3 release prefix or volume directory, required for normal JDBC loads. Otherwise the batch supplies both CSVs. |
| `DBT_PROFILES_DIR` | Directory containing `profiles.yml`. Default wrapper copies [the template](../dbt_walmart/profiles.yml.example) only if missing. The portable CSV runner uses a private copy. |
| `RETAIL_LOCAL_SCHEMA`, `WALMART_DUCKDB_PATH` | Internal local profile prefix and database path. The wrapper supplies these from the selected mode. Direct profile defaults are `walmart_dev` and `../.local/walmart.duckdb`. |
| `DBT_LOG_PATH`, `DBT_USE_COLORS`, `DBT_SEND_ANONYMOUS_USAGE_STATS` | Wrapper places logs in the target's `logs` directory and disables colors and dbt usage reporting. |

Choose exactly one of A, B and C for the cloud DAG. The [bundle](../databricks.yml) takes `catalog` as its deployment variable. Its notebook parameters are `catalog`, `schema`, `source_schema`, `overlap_minutes`, `batch_path`, `jdbc_connection`, `lookup_path`, `backfill_start`, `backfill_end` and `backfill_tables`. Use comma-separated canonical table names for the last field. [Bronze details](step-03-bronze.md#backfill-an-interval).

## Compose and test settings

- `.local/airflow.env` stores `AIRFLOW_DB_PASSWORD`, `AIRFLOW_JWT_SECRET`, `AIRFLOW_API_SECRET` and `AIRFLOW_FERNET_KEY`. The first three use distinct URL-safe values of at least 32 characters. Fernet uses 32 random bytes encoded as URL-safe base64. Preserve these with the metadata volume.
- `AIRFLOW_UID` defaults to 50000. Compose fixes the local UI to `127.0.0.1:8080`, LocalExecutor parallelism to two, example loading off, and one active run per DAG. See the [complete service configuration](../docker-compose.yml).
- `WALMART_RUNTIME_FILE` points to the scheduler secret. `WALMART_RUN_ID` and `WALMART_TRY_NUMBER` are injected by Airflow. A standalone trigger defaults to a fresh ID and attempt one. The trigger accepts attempts 1–10.
- `WALMART_TEST_LOCAL`, `WALMART_TEST_SPARK` and `WALMART_TEST_WAREHOUSE` enable integration modules when set to `1`. `RETAIL_TEST_PG_PORT` and `RETAIL_TEST_PG_PASSWORD` select a disposable loopback test service. Never use a shared database. [Testing instructions](testing.md).
- `JAVA_HOME` selects Java 21 unless `.tools/jdk21` exists. Local Spark sets `SPARK_LOCAL_IP` to loopback and `PYSPARK_PYTHON` to the active interpreter. The optional browser checks use `CHROME_PATH`, `NODE_PATH` and `RETAIL_SCREENSHOTS` for a browser executable, dependency directory and optional screenshot destination.
