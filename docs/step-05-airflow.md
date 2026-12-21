# Step 5 · Orchestrate with Airflow

[Compose stack](../docker-compose.yml) · [Image](../airflow/Dockerfile) · [DAGs](../airflow/dags/walmart_retail.py) · [Job runner](../scripts/trigger_bronze.py) · [Serverless job](../databricks.yml)

The same Airflow 3.4.1 image runs the API server, DAG processor and scheduler. LocalExecutor starts tasks in the scheduler container. A separate PostgreSQL 16 database holds only Airflow metadata. A one-time init container migrates its schema. dbt runs in its own locked virtual environment, isolated from Airflow's dependencies.

Both workflows are manual and start paused. There is one active run per DAG. No cloud operation occurs during parsing or container startup.

| DAG | First task | Remaining tasks |
| --- | --- | --- |
| `walmart_local` | Import the seven existing local Delta tables, mounted read-only | `dbt_snapshot` → `dbt_run` → `dbt_test` on DuckDB |
| `walmart_databricks` | Trigger the serverless Bronze job and require an explicit successful result | `dbt_snapshot` → `dbt_run` → `dbt_test` on Databricks SQL |

## 1. Prepare the local stack

Use Docker with Linux containers and a recent Compose v2 or newer. Check the [Airflow Compose quick start](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html) for Docker memory requirements. The services bind the API only to `127.0.0.1:8080` and share no host database ports. This stack is intended for a single developer.

From the project root after setup, run the following commands. Use [the local pipeline](../README.md#run-the-full-local-pipeline) first to populate `.local/bronze` if you want the offline DAG.

```powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m scripts.prepare_airflow
docker version
docker compose version
docker compose --env-file .local/airflow.env config -q
docker compose --env-file .local/airflow.env up --build -d
docker compose --env-file .local/airflow.env ps -a
```

[The settings helper](../scripts/prepare_airflow.py) creates two ignored files if absent. `.local/airflow.env` contains generated database, Fernet, JWT and API secrets. Preserve it with the metadata volume. `airflow/.env` stores optional runtime credentials for the scheduler as a [Compose secret](https://docs.docker.com/compose/how-tos/use-secrets/). Leave it blank for the local DAG. Use `config -q` to avoid printing interpolated settings. On Linux set `AIRFLOW_UID` to your local numeric UID if required for access to the file mount.

The init container should exit with code 0. The API, scheduler, metadata and DAG processor should become healthy. Inspect startup logs locally. Treat any generated password as private.

```powershell
docker compose --env-file .local/airflow.env logs airflow-init
docker compose --env-file .local/airflow.env exec airflow-api cat /opt/airflow/simple_auth_manager_passwords.json.generated
docker compose --env-file .local/airflow.env exec airflow-scheduler python -m unittest discover -s /opt/airflow/tests -v
docker compose --env-file .local/airflow.env exec airflow-scheduler airflow dags list-import-errors
```

Open [Airflow](http://127.0.0.1:8080) and sign in as `portfolio` with the generated password. The [Simple Auth Manager](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/auth-manager/simple/index.html) is for local learning. Recreating the API container can generate a new password. Do not expose this stack on a public interface.

The Compose services have pinned image digests and bind the API to loopback. Docker rotates service logs, task processes cannot gain privileges on exec, and the init service validates the metadata connection after migration. Check the [configuration reference](configuration.md#compose-and-test-settings) before changing key files. Do not print the expanded Compose configuration into shared logs.

## 2. Try an offline replay

Unpause `walmart_local` and trigger it in the UI, or use the CLI.

```powershell
docker compose --env-file .local/airflow.env exec airflow-scheduler airflow dags unpause walmart_local
docker compose --env-file .local/airflow.env exec airflow-scheduler airflow dags trigger walmart_local
```

Wait for all four tasks to turn green. Inspect the test log and the files in `/opt/airflow/retail/dbt_walmart/target/local` in the scheduler container. The scheduler's DuckDB history lives on a dedicated volume. The PC's own DuckDB file stays separate. Refresh the host Delta lake with Spark before triggering another replay. Avoid updating Bronze during the import.

## 3. Deploy a Databricks job when workspace access is available

First follow [Step 3](step-03-bronze.md#run-on-databricks) to prepare the catalog, schemas and volume. Install the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) or use an existing CLI on PATH. The bundle syncs the notebook package and defines one [serverless notebook task](https://docs.databricks.com/aws/en/dev-tools/bundles/examples). It has no schedule. Use a workspace where you can deploy and run jobs.

```powershell
$dbx = if (Test-Path .\.tools\databricks\databricks.exe) { ".\.tools\databricks\databricks.exe" } else { "databricks" }
$hostUrl = Read-Host "Workspace HTTPS origin"
$catalog = Read-Host "Existing catalog name"
& $dbx auth login --host $hostUrl --profile walmart
& $dbx bundle validate --profile walmart -t dev --var "catalog=$catalog"
& $dbx bundle deploy --profile walmart -t dev --var "catalog=$catalog"
& $dbx bundle summary --profile walmart -t dev --var "catalog=$catalog"
```

Alternatively, create a single-task serverless job manually from [bronze_job.py](../databricks_notebooks/bronze_job.py) in a Git folder containing this project. Set maximum concurrent runs to one and a 30-minute timeout. Copy the numeric job ID from the job page. The task accepts [job parameters](https://docs.databricks.com/aws/en/jobs/job-parameters) as notebook widgets.

## 4. Choose one input for the Databricks DAG

In `airflow/.env` set `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_CATALOG`, `DATABRICKS_JOB_ID`, `DATABRICKS_TOKEN` and `DBT_SCHEMA`. Use the [blank template](../airflow/include/runtime.env.example) as a reference. The project uses a workspace token for unattended access where supported. If the workspace permits only interactive sign-in, keep the local DAG for demonstrations and use the manual notebook and [interactive dbt route](step-04-dbt.md#run-against-unity-catalog).

| Input | Configure | Behavior |
| --- | --- | --- |
| Uploaded batch | `DATABRICKS_BATCH_PATH` | Choose the full immutable volume path returned by the upload command. Change it for a new batch. Replaying the same batch is safe. |
| Direct source | `DATABRICKS_JDBC_CONNECTION` and `DATABRICKS_LOOKUP_PATH` | A named Unity Catalog connection queries a reachable PostgreSQL source. Lookups use a permitted S3 release or volume directory. |
| Automatic staging | `WALMART_STAGE_URL` | A read-only PostgreSQL connection reachable from the container, such as Neon with TLS. Each logical run uploads a new full repeatable-read batch to the managed volume. Bronze applies its incremental window. |

Leave the other input variables empty. For an uploaded or automatically staged batch, the default lookup files travel with the extract. An optional `DATABRICKS_LOOKUP_PATH` selects a separately governed release. A remote container or notebook cannot reach the loopback-only Windows PostgreSQL database via its own `localhost`. Use manual staging for that setup. Consult [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) before selecting the direct route.

Recreate the scheduler after replacing its secret file. Unpause and trigger the cloud workflow only once the job inputs and SQL warehouse are ready.

```powershell
docker compose --env-file .local/airflow.env up -d --no-deps --force-recreate airflow-scheduler
docker compose --env-file .local/airflow.env exec airflow-scheduler airflow dags unpause walmart_databricks
docker compose --env-file .local/airflow.env exec airflow-scheduler airflow dags trigger walmart_databricks
```

For nondefault namespaces, specify `RETAIL_SOURCE_SCHEMA`, `RETAIL_BRONZE_SCHEMA` and `DBT_SCHEMA` in the scheduler runtime file. `RETAIL_OVERLAP_MINUTES` controls replay overlap. Use a matching notebook and dbt profile. The manual widget path supports explicit backfills. Scheduled job parameters here are for incremental loads.

## 5. Retry and recover

- Each task has two retries with exponential backoff starting at two minutes. Downstream steps require upstream success. The DAG has a three-hour timeout.
- The [Jobs API request](https://docs.databricks.com/api/workspace/jobs/runnow) uses an idempotency token tied to the logical run. A lost submission response reattaches to that run. Only a known terminal failure permits a fresh submission on retry. An incomplete upload never gets a completion marker.
- For a failed Bronze task, inspect the Databricks run, verify the release location and consult `_bronze_runs`. Retry the task before triggering another run. For snapshot or model failures, fix the dependency, then clear the failed task and its downstream tasks.
- A failed dbt test marks the DAG failed. Gold has already been materialized. A production release process could build into a separate schema and switch consumer views only after tests pass.
- Rebuild the image after changing DAG or dbt code. Keep the named volumes when stopping so metadata and history survive.

```powershell
docker compose --env-file .local/airflow.env down
```

## What the reference run verified

The Compose CLI accepted the five-service configuration. The Airflow SDK loaded and validated both DAGs and rendered the run context. The four local task commands ran in dependency order on the Windows interpreter. The tests exercise failure and retry paths with SDK doubles. [GitHub Actions](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/runs/50648593849) built the Linux image and verified the API, scheduler, processor and metadata database health checks. The [scheduler replay](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/runs/50711985212/job/156484329725) also exercised the full `walmart_local` DAG against Spark Delta generated from the Corner Market CSVs. All four tasks succeeded on the first attempt. The live cloud DAG requires a permitted workspace and separate verification.
