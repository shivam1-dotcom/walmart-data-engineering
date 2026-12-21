# Step 3 · Incremental Bronze ingestion

[Run locally](#run-locally) · [S3](#publish-the-lookups-to-s3) · [Databricks](#run-on-databricks) · [Backfills](#backfill-an-interval) · [Tests](#verify-recovery)

This pipeline lands the five PostgreSQL tables and two small CSVs as Delta tables. PostgreSQL keeps the raw business values. Bronze keeps the most recently observed row per source key and three lineage fields. The separate `_bronze_runs` Delta table records committed ingestion windows.

## Choose a route

| Use case | PostgreSQL input | Lookup input | Delta target |
| --- | --- | --- | --- |
| Local demo, verified on Windows | Loopback JDBC | Versioned CSVs in Git | `.local/bronze/` |
| Laptop source with Databricks Free Edition | Bounded Parquet extract in a managed Unity Catalog volume | CSV files staged from Git or S3 | Managed Unity Catalog tables |
| Workspace with governed connectivity | Unity Catalog JDBC connection to reachable PostgreSQL or Neon | Approved S3 prefix or volume | Managed Unity Catalog tables |

The tests exercise both Spark readers locally. The cloud request shapes and S3 object operations are tested with doubles. Check actual permissions, networking and quotas in your account before scheduling cloud runs.

## Validate the input contract

The five registered operational tables can live in another lowercase PostgreSQL schema. Set `RETAIL_SOURCE_SCHEMA` before ingestion. Keep canonical field names and types. [CSV profiles](configuration.md#retailer-profiles) handle other file and column names without modifying SQL. The local Spark lake belongs to one retailer per checkout.

- The staged PostgreSQL reader compares physical column names, types, precision and nullability inside the extraction transaction. A generated line total can be reported as nullable by PostgreSQL. Its actual values must still be present.
- The batch reader checks the seven file hashes, lookup release, CSV contract, typed Parquet schema, row counts, required fields and watermark bounds. Missing Parquet statistics trigger a targeted column read. A digest detects accidental corruption. Trust only access-controlled input locations because someone with write access could replace both payload and manifest.
- A direct JDBC read inspects the projected columns. An added unselected source column will only be detected by the staging catalog check. Use the staged path for strict physical drift checks.
- Each Spark data frame is checked for unique positive keys, missing values, timestamp order and applicable line arithmetic. A newer version cannot change creation time. A different payload at the same update instant is a conflict. Correct the source before retrying.
- A direct JDBC session can observe different versions on successive reads. Local Spark persists the checked frame while merging. For serverless use an immutable staged input where consistency across tables matters.

## Run locally

Complete [Step 2](step-02-postgresql.md) first. Run in the repository root in Windows PowerShell.

```powershell
$py = ".\.venv\Scripts\python.exe"
& $py scripts/local_postgres.py start
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\setup-spark.ps1
& $py -m databricks_notebooks local
& $py -m databricks_notebooks verify
```

The [setup helper](../scripts/setup-spark.ps1) downloads a pinned Windows x64 Temurin JDK 21, installs the locked Spark group and verifies all four Maven JARs. It leaves system Java unchanged. The first setup is large, including approximately 434 MB of Spark source and a 205 MB JDK. The local session uses two worker threads and 1 GB of driver heap. The Windows Hadoop startup warning about `winutils.exe` is expected with the bundled [Java filesystem implementation](https://central.sonatype.com/artifact/com.sparkutils/hadoop-bare-naked-local-fs). Use [Delta's compatibility matrix](https://docs.delta.io/releases/) when upgrading Spark.

On other systems with a full Java 21 JDK and Python 3.13, use `uv sync --locked --group spark` and an existing loopback PostgreSQL source or a staged extract. Only Windows was exercised here. The local JDBC command accepts a loopback hostname. The stage command uses the PostgreSQL connection from Step 2, including provider TLS settings for remote sources.

The independent [verification command](../databricks_notebooks/verify.py) sorts each local Delta table by primary key and compares all business columns with a read-only PostgreSQL snapshot or the tracked lookup file. It also checks mapping coverage and recomputes sales from the line totals. Pause source edits while reconciling so both snapshots describe the same source state. This comparison holds a table at a time in memory and is sized for the portfolio dataset.

### Reference run

| Test | Observed result |
| --- | --- |
| Initial load | 12 stores, 2,000 customers, 240 products, 20,000 orders, 80,951 lines, 8 categories, 11 state mappings |
| Reconciliation | 18,806 completed orders and $829,283.04 in merchandise sales |
| No-change retry | Zero changed rows across all seven tables |
| November replay | 2,914 orders and 11,940 items examined, zero changed rows, five cursors preserved |
| Interrupted run | In the isolated database the retry skipped an already merged customer and wrote one product, order and item |

The totals describe the untouched Step 2 seed. Sale #30 in Phoenix includes one pasta item and two cereals. The three lines total $9.92 before discounts and $9.39 after discounts. You can confirm it in either PostgreSQL or the Bronze schema.

```sql
SELECT i.line_number, p.sku, p.product_name, i.quantity,
       i.unit_price, i.discount_amount, i.line_total
FROM order_items AS i
JOIN products AS p USING (product_id)
WHERE i.order_id = 30
ORDER BY i.line_number;
```

In PostgreSQL, use `SET search_path TO retail;` first. In Databricks select the catalog and `walmart_bronze` schema.

## Publish the lookups to S3

Only [category_map.csv](../data/lookups/category_map.csv) and [state_regions.csv](../data/lookups/state_regions.csv) go through this command. It has no bucket-creation or ACL-changing operation. Leave the local path in use if you want no AWS usage. Storage and requests can incur charges under [S3 pricing](https://aws.amazon.com/s3/pricing/).

1. Use an existing private bucket with public access blocked. Configure a named AWS profile outside the repository. The publisher needs `s3:PutObject` and `s3:GetObject` on the selected lookup prefix. The S3-to-volume download only needs object reads.
2. Set `AWS_PROFILE`, `AWS_REGION`, `S3_BUCKET` and `S3_LOOKUP_PREFIX` in the ignored `.env` file. Use a bucket name without `s3://` and a prefix such as `walmart/lookups/`. No static keys belong in source files or Spark options.
3. Publish and retain the returned release ID and S3 URI.

```powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m databricks_notebooks s3-publish
```

The release ID depends on both CSV payloads. Each upload uses SSE-S3 encryption and a [conditional create](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html). A second publish verifies the existing bytes. A conflicting object fails the command. Changed mappings get a different release directory. Use the specific release prefix in Spark.

## Run on Databricks

[Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) is serverless and restricts outbound connectivity. A remote notebook cannot reach this PC through `localhost`. Keep the local database loopback-only. Use a staged batch first.

### 1. Prepare the workspace

Open this repository as a Databricks Git folder, or import the full `databricks_notebooks/` directory and preserve its package structure. Open [setup_unity.sql](../databricks_notebooks/setup_unity.sql) as a notebook. Set the `catalog` parameter to the name of an existing writable catalog. The setup creates schemas `walmart_landing` and `walmart_bronze` plus a managed volume named `retail`.

Use a dedicated portfolio schema. The setup identity needs permission to create the schemas and volume. The uploader needs volume write access and the job needs volume read access plus permissions to create, read and modify the Bronze tables. See [Unity Catalog volume access](https://docs.databricks.com/aws/en/volumes/volume-files). No custom Spark cluster or driver installation is required in the staged route.

### 2. Generate a consistent batch on the PC

```powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m databricks_notebooks stage
```

To use S3 instead of the tracked CSV files, run this alternative after publishing.

```powershell
$release = Read-Host "S3 release ID"
& $py -m databricks_notebooks stage --s3-release $release
```

The [extractor](../databricks_notebooks/shared/staging.py) captures one PostgreSQL repeatable-read snapshot and exports typed Parquet in 5,000-row chunks. The generated batch resides under `data/landing/<batch-id>/`. It contains the five Parquet files, two CSVs and a final JSON manifest with file hashes, counts and timestamps. Keep these source records out of Git. Use `local --batch <batch-id>` to exercise that reader locally.

The first stage includes history from 1970. For a smaller subsequent extract, supply `--since` with an offset-aware timestamp at or before the earliest of the five successful target watermarks minus the configured overlap. For example, a target watermark of `2026-01-01T01:00:00Z` and a five-minute overlap need a start no later than `2026-01-01T00:55:00Z`. The job rejects gaps. Repeating the default full extraction is also safe for this dataset.

### 3. Transfer the batch

Configure a Databricks [OAuth profile](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-u2m) and set `DATABRICKS_CONFIG_PROFILE` locally. Keep the SDK profile, workspace URL and authentication credentials out of commits. An existing authenticated SDK configuration is sufficient.

```powershell
$catalog = Read-Host "Unity Catalog catalog name"
$batch = Read-Host "Batch ID from stage"
& $py -m databricks_notebooks upload --batch $batch --volume "/Volumes/$catalog/walmart_landing/retail"
```

The SDK uploads the seven approved files and publishes `manifest.json` last. Existing files are protected from overwrite. If an upload stops midway, retry the identical batch. A known already-exists response triggers a streamed digest comparison. A conflicting object fails closed. Use a new ID for changed data. Alternatively, upload all eight files manually to a new folder in the managed volume. Use a unique batch path and keep completed files immutable.

### 4. Run Bronze and check the result

Open [bronze_job.py](../databricks_notebooks/bronze_job.py). Run the widget cell, set the values below and run the remaining cells. Use a single concurrent run for each target schema. A workflow can pass the same fields as notebook task parameters.

| Parameter | Staged example | Direct alternative |
| --- | --- | --- |
| `catalog` | Existing writable catalog | Same |
| `schema` | `walmart_bronze` | Same |
| `batch_path` | `/Volumes/<catalog>/walmart_landing/retail/<batch-id>` | Empty |
| `jdbc_connection` | Empty | Name of a managed PostgreSQL connection |
| `lookup_path` | Empty to use batch CSVs | Governed `s3://<bucket>/walmart/lookups/<release>` or a volume directory |
| `source_schema` | Supplied by manifest | `retail` or compatible source schema |
| `overlap_minutes` | `5` | `5` |
| `backfill_start`, `backfill_end`, `backfill_tables` | Empty for incremental loads | Same |

Direct JDBC needs [a Unity Catalog JDBC connection](https://docs.databricks.com/aws/en/connect/jdbc-connection), the PostgreSQL driver on that connection, permission to use it, `query` in its option allowlist and a network route to PostgreSQL. Use a read-only PostgreSQL role. Direct S3 reads require an accessible external location with appropriate read grants. Use the staged route where these capabilities are unavailable.

Run [check_bronze.sql](../databricks_notebooks/check_bronze.sql) with the same catalog. Review the latest run, counts, distinct keys, lookup coverage and completed sales. The SQL assumes the default Bronze schema. Local run evidence does not certify a cloud deployment.

## Backfill an interval

```powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m databricks_notebooks local --start 2025-11-01T00:00:00Z --end 2025-12-01T00:00:00Z --table orders --table order_items
```

For Databricks, use the same bounds in `backfill_start` and `backfill_end` and set `backfill_tables` to `orders,order_items`. Leave the table list empty to replay all five. Bounds apply to **updated_at**, so a November sale updated in December belongs to the December change window. A staged backfill must have coverage of the full requested interval.

### Design decisions for an interview

- **Source metadata.** [The registry](../databricks_notebooks/config/sources.py) defines each key, table, timestamp and type. It preserves decimal money and ZIP codes with leading zeros. SQL object names are validated.
- **Window boundaries.** Each incremental query reads `[previous successful end minus overlap, new end)`. All ties inside that time interval are eligible. The source primary key identifies the merge target. The initial lower bound is 1970 UTC.
- **Failure recovery.** Each table write is transactional. The tables do not share one atomic transaction. [The runner](../databricks_notebooks/ingestion/pipeline.py) appends all successful boundaries to the Delta log only after every write succeeds. A failed run can leave a partially updated table set. Downstream jobs must wait for the successful batch. Retrying updates only rows with strictly newer source timestamps.
- **Snapshot lookups.** Each reference file has an explicit header and string schema. Blank values, padded fields and duplicate keys fail validation. An unchanged lookup needs no replacement. A changed file replaces its entire lookup table so removed mappings disappear.
- **Limits.** This is timestamp-based incremental capture. It cannot reconstruct overwritten versions or detect hard deletes. Use status flags for logical removals. Long-running transactions can outlast the overlap, so reconcile periodically and replay wider windows as needed. Direct JDBC reads have independent statement snapshots. The staged route provides one shared source snapshot across all five tables.

## Observe and recover

`_bronze_runs` captures UTC bounds, input kind, rows read and written, per-table duration and Delta version. A no-change interval can advance the cursor after a successful load. Replaying an already committed cutoff returns an empty result. Backfills never move incremental cursors. Lookup changes require a new incremental cutoff.

```sql
select run_id, table_name, mode, upper_bound, rows_read, rows_written,
       duration_ms, delta_version, completed_at
from walmart_bronze._bronze_runs
order by completed_at desc, table_name
limit 14
```

Use one writer per namespace. If an earlier installation has a log without `delta_version`, complete a fresh incremental interval for all tables to populate versioned records before importing locally. Keep the old history. A partial write that advanced a physical table without its commit log blocks the local importer. Retry the failed input with the same scope before starting downstream work. A successful retry may write zero rows to tables already merged. See [recovery examples](troubleshooting.md).

## Verify recovery

```powershell
$env:WALMART_TEST_LOCAL = "1"
$env:WALMART_TEST_SPARK = "1"
try {
    .\.venv\Scripts\python.exe -m pytest -q
} finally {
    Remove-Item Env:WALMART_TEST_LOCAL, Env:WALMART_TEST_SPARK
}
.\.venv\Scripts\ruff.exe check sql_source scripts databricks_notebooks tests
```

The Spark test uses a disposable database and temporary Delta tables. It validates a changed customer, changed price, new sale, duplicate replay, stale product backfill and recovery from an interrupted merge. Moto simulates S3. The volume tests verify SDK calls and the completion marker without sending data to the cloud. Adapter deprecation warnings from the dbt environment can appear.

Continue to [Step 4](step-04-dbt.md) to build the star and BI tables, then [Step 5](step-05-airflow.md) for the orchestrated workflows.
