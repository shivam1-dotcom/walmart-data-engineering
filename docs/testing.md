# Testing and measurements

Use an isolated checkout. The portable path never needs a cloud token. The full suite uses local PostgreSQL, Java 21 and the Spark dependency group. No test needs access to the user's retail database. See [the workflow](../.github/workflows/checks.yml) and [the recorded results](audit.md).

## Fast checks

```sh
uv sync --locked --group warehouse
uv pip check
uv run --no-sync ruff check .
uv run --no-sync ruff format --check .
uv run --no-sync python -m pytest -q
uv run --no-sync python -m scripts.warehouse check --quiet
node --check dashboard/app.js
python -m retail sample
```

The default test suite skips service-dependent modules. Never report this subset as the full coverage run. Use `--group spark` instead of `--group warehouse` if keeping an existing Spark environment.

## Full integration suite

The fixture creates and drops randomly named databases for each opted-in module. PostgreSQL tests cover schema migration, concurrent-safe seed retries, change IDs and constraints. Spark tests exercise staged Parquet, JDBC, Delta, recovery after a partial merge and a late commit. Warehouse tests include history changes, missing older records, cross-engine SQL and row equality. The three flags below require an actual disposable PostgreSQL service.

The warehouse flag also enables the [full synthetic verification test](../tests/test_verification.py). It rebuilds a 20,000-order fixture and feeds real DuckDB rows through the Databricks report adapter. The [provider tests](../tests/test_cloud.py) use isolated files, SDK doubles and Moto. No CI job needs a cloud account. The [walkthrough checks](../tests/test_walkthrough.py) validate the offline assets, chapter and caption counts and the filtered export.

### Windows x64

From PowerShell after [setup](step-01-setup.md), run the following in the project root. The local helper preserves existing credentials. A separate test directory avoids Windows temporary-directory permission conflicts.

```powershell
.\scripts\setup-spark.ps1
$py = ".\.venv\Scripts\python.exe"
& $py -m scripts.local_postgres start
$env:WALMART_TEST_LOCAL = "1"
$env:WALMART_TEST_SPARK = "1"
$env:WALMART_TEST_WAREHOUSE = "1"
$testDir = ".local/pytest-" + [guid]::NewGuid().ToString("N")
try {
    & $py -m coverage run -m pytest -q --basetemp=$testDir
    if ($LASTEXITCODE) { throw "Tests failed" }
    & $py -m coverage xml
    & $py -m coverage report --fail-under=85
    if ($LASTEXITCODE) { throw "Coverage below threshold" }
}
finally {
    Remove-Item Env:WALMART_TEST_LOCAL, Env:WALMART_TEST_SPARK, Env:WALMART_TEST_WAREHOUSE
}
```

Stop the optional server after inspection with `python -m scripts.local_postgres stop` using the project interpreter. On managed devices follow local PowerShell execution policies.

### Linux and macOS

Use a Bash shell, Docker Engine, Java 21 available via `JAVA_HOME` or PATH, and Python 3.13. The following subshell starts a disposable PostgreSQL container with a generated password and a random port exposed only on loopback. It removes that container on exit. The Linux CI job uses the same protocol.

```bash
(
  set -euo pipefail
  uv sync --locked --group spark
  export POSTGRES_PASSWORD
  POSTGRES_PASSWORD=$(openssl rand -hex 24)
  db=$(docker run --rm -d -e POSTGRES_PASSWORD -p 127.0.0.1::5432 postgres:16-alpine@sha256:e7642ac3e515e24afb33f63eb6a21f3326e4c0ae6110129f5ef206ee48502c93)
  trap 'docker stop "$db" >/dev/null' EXIT
  for try in {1..45}; do
    if docker exec "$db" pg_isready -h 127.0.0.1 -U postgres; then break; fi
    sleep 2
  done
  docker exec "$db" pg_isready -h 127.0.0.1 -U postgres
  export RETAIL_TEST_PG_PASSWORD="$POSTGRES_PASSWORD" RETAIL_TEST_PG_PORT
  RETAIL_TEST_PG_PORT=$(docker port "$db" 5432/tcp | cut -d: -f2)
  export WALMART_TEST_LOCAL=1 WALMART_TEST_SPARK=1 WALMART_TEST_WAREHOUSE=1
  uv run --no-sync coverage run -m pytest -q
  uv run --no-sync coverage xml
  uv run --no-sync coverage report --fail-under=85
)
```

The complete Spark stack was checked on Windows and Linux. On macOS the verified scope is the separate portable demo and replay. The first local Spark start fetches checksum-pinned Maven files. dbt adapter Pydantic deprecation warnings are visible in test output.

## What coverage means

`coverage.py` counts executable Python statements in `deployment`, `retail`, `sql_source`, `databricks_notebooks`, `scripts` and `airflow/dags`. The DAG source is in the denominator even though its real SDK tests run separately inside the image. The percentage excludes JavaScript, SQL, PowerShell, test code and library internals. No branch-coverage claim is made. CI checks an 85% minimum and publishes `coverage.xml` for seven days.

## Browser and scheduler checks

After generating the sample and running `python -m retail demo`, install `playwright-core@1.62.1` in a temporary location or use the verified archive recipe in CI. Set `NODE_PATH` to the containing `node_modules` and `CHROME_PATH` to your Chrome executable.

```sh
node tests/dashboard.cjs
```

Pass the demo report path as a second argument after the script for the loss and empty-state cases. Set `RETAIL_SCREENSHOTS` to an ignored directory for comparisons. The script runs offline at eight viewport widths. It checks key values, filters, keyboard selection, layout, form labels, a negative month, empty results, CSV reconciliation and formula-like labels. It does not certify every accessibility requirement.

CI builds the pinned Airflow image, runs SDK graph and template tests, starts five services including a one-shot migration and waits for health checks. It stages the independent synthetic CSV example into real Spark Delta, triggers `walmart_local` and checks the metadata database for a successful DAG run and four successful tasks. No cloud DAG is triggered. For a manual replay, see [Step 5](step-05-airflow.md).

## Measure incremental selection

```sh
uv run --no-sync python -m scripts.benchmark --engine duckdb --keys 200000 --repeats 9
uv run --no-sync python -m scripts.benchmark --engine spark --keys 200000 --repeats 9
```

The [benchmark](../scripts/benchmark.py) compares the review branch query with the current expanded [macro](../dbt_walmart/macros/changed_rows.sql). It creates 200,000 keys and 10,000 older duplicates. Every hundredth version advances and every 997th key is absent from Silver. A separately computed ordered result must match both plans exactly. Each timed query also checks the selected count and sum of IDs. One warm-up precedes nine alternating measurements on local cached Spark tables or temporary DuckDB tables.

| Engine | Rank first | Filter unchanged first | Selected |
| --- | ---: | ---: | ---: |
| Spark 4.0.5, two local threads | 402.00 ms | 287.60 ms | 2,198 |
| DuckDB 2.0.1, two threads | 40.18 ms | 38.65 ms | 2,198 |

Medians were measured on the same Windows machine for this synthetic selection workload. Spark's median fell 28.5%. The smaller DuckDB difference overlaps run-to-run variation. These measurements exclude extraction, network, storage, compilation of the dbt project and actual Delta writes. Re-measure for different update fractions and physical layouts before changing compute capacity. Run at least three repetitions with at least 1,000 keys.

<details>
<summary>Individual timings in milliseconds</summary>

| Engine | Plan | Samples in measurement order |
| --- | --- | --- |
| Spark | Review | 403.87, 376.89, 411.79, 402.00, 337.47, 381.11, 363.80, 437.89, 487.59 |
| Spark | Current | 354.94, 351.88, 386.58, 258.38, 287.60, 254.36, 245.27, 462.30, 281.68 |
| DuckDB | Review | 36.59, 35.88, 40.14, 40.18, 40.58, 38.33, 41.59, 40.59, 41.18 |
| DuckDB | Current | 38.17, 37.19, 38.65, 38.31, 39.15, 38.35, 41.95, 39.37, 45.17 |

</details>
