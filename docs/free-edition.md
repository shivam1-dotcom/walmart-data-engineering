# Verify the full synthetic pipeline

Start with the local run. It needs no cloud account. The optional cloud commands contact real services and can create resources. This guide covers the bundled 20,000-order fixture only. For other retailers see the [CSV guide](quickstart.md#3-try-custom-csvs).

| Command | Network and writes |
| --- | --- |
| `python -m deployment.local_run` | Uses a loopback database, local Delta tables, DuckDB, dbt and simulated S3. Missing Spark dependencies may download on first use. |
| `python -m deployment.cloud_run plan` | Inspects the last successful local batch and notebook definition offline. |
| `python -m deployment.cloud_run check-login` | Reads workspace identity, available catalogs and SQL warehouse configuration. |
| `python -m deployment.cloud_run deploy --confirmed-free-edition` | Creates an isolated lab in the selected workspace, verifies uploads, runs the job twice and builds and tests dbt models. |
| Add `--include-aws-free-plan` to `deploy` | Also writes two lookup CSVs to a private S3 bucket after verifying the AWS plan. Uses a separate lab namespace. |

The [published evidence](verification-results.md) describes local testing. The managed runs require a workspace owner to sign in and verify the plan. Running the command with a confirmation flag cannot make a paid workspace free.

## 1. Build the local reference

Use Git and Python 3.13. Run commands from the repository root. Use the virtual environment interpreter throughout. Leave the development dependencies installed because the local lookup exercise uses Moto.

### Windows x64

Use PowerShell in a clean checkout. Review the [setup guide](step-01-setup.md) before installing local dependencies.

```powershell
.\scripts\setup.ps1
.\scripts\setup-spark.ps1
$py = ".\.venv\Scripts\python.exe"
& $py -m scripts.local_postgres start
& $py -m deployment.local_run
if ($LASTEXITCODE) { throw "Local verification failed" }
& $py -m deployment.cloud_run plan
```

The service uses loopback only. When finished, stop a server you started with `& $py -m scripts.local_postgres stop`.

### Linux and macOS

Use the [disposable PostgreSQL recipe](testing.md#linux-and-macos) with Java 21. In the subshell, after exporting `RETAIL_TEST_PG_PORT` and `RETAIL_TEST_PG_PASSWORD`, replace the test and coverage commands with the following. Keep the cleanup trap.

```sh
uv run --no-sync python -m deployment.local_run
uv run --no-sync python -m deployment.cloud_run plan
```

The connection always uses 127.0.0.1. On this route the temporary server must accept a `postgres` login with permission to create databases. The runner ignores `DATABASE_URL`, creates a randomly named database, loads only generated records and drops that database on exit. It does not export existing retail databases.

### What a pass means

The verifier repeats the initial seed, runs seven source checks, publishes both lookups twice in Moto and stages a checked Parquet batch. It checks seven Delta tables and their ledger before and after an unchanged replay. It runs two snapshots, 13 dbt models and 125 tests, compares both sales tables with source totals and checks the saved dashboard groups. It also runs the Databricks-compiled SQL on local Spark and compares all six Gold tables in both directions.

Each run has a new directory below `.local/verification/runs/`. Open `fresh-local-report.html` there. The local runner updates `.local/verification/verified.json` only after all checks pass. An earlier successful pointer survives a failed run. The sibling batch directory contains raw synthetic extracts. Keep the entire `.local/` tree private.

## 2. Connect a personal Databricks Free Edition workspace

Check the workspace in the browser first. Use [Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) for personal learning. Check quotas, network limitations and the single serverless 2X-Small warehouse. The runner checks warehouse shape but cannot verify a billing tier through the workspace API. A paid workspace can have the same shape. Stop if the plan is unclear.

Install the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) on PATH and use [interactive OAuth](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-u2m). Choose your own Free Edition workspace. Use the HTTPS workspace origin without a path when prompted. Never paste credentials or browser codes into Git, issues or chat.

```sh
databricks auth login --profile RETAIL_FREE
python -m deployment.cloud_run check-login --catalog workspace
```

In PowerShell use `& $py` in place of `python`, or activate the virtual environment. If the CLI is installed only under `.tools/databricks/`, add that directory to the current shell's PATH first. The verifier uses the `RETAIL_FREE` profile in your home directory's `.databrickscfg`. Use a clean shell without other Databricks or Azure authentication overrides. No long-lived token belongs in the profile for this workflow.

The default catalog is `workspace`. If yours differs, pass the same `--catalog NAME` to all three cloud commands. Use an existing personal catalog with permission to create schemas, a managed volume, managed tables and views. You also need permission to use the existing warehouse, upload workspace files and run a serverless notebook job.

To verify **without S3**, after confirming the plan, run the following once.

```sh
python -m deployment.cloud_run deploy --catalog workspace --confirmed-free-edition
```

To include S3 on the first run, skip that command and follow the next section. Both routes upload the staged batch to Unity Catalog. Neither opens a laptop database to the internet. The command uses the Python job runner directly. [Airflow](step-05-airflow.md) remains a separate orchestration path.

## 3. Optionally include a private S3 round trip

Skip this section to keep all AWS operations simulated. [AWS account creation](https://docs.aws.amazon.com/accounts/latest/reference/manage-acct-creating.html) requires owner verification. Check the [Free account plan](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/free-tier-plans.html) in Billing. Paid plans with promotional credits do not qualify. Registration can involve a payment-method verification hold. Do not upgrade or enroll in paid services to run this example.

Use a dedicated, least-privilege temporary session. With a current AWS CLI v2, one option is [browser login](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sign-in.html) plus a [credential process](https://docs.aws.amazon.com/cli/latest/reference/configure/export-credentials.html). These commands configure two **new** named profiles. Check for existing names first. Use a supported region of your choice.

```sh
aws login --profile retail-browser
aws configure set region us-east-1 --profile retail-free
aws configure set credential_process "aws configure export-credentials --profile retail-browser --format process" --profile retail-free
```

Let the SDK call the configured process. Running the export command itself would print credentials. This bridge uses the CLI's login support without adding a separate Python authentication dependency.

The caller needs access to STS identity and [GetAccountPlanState](https://docs.aws.amazon.com/aws-cost-management/latest/APIReference/API_freetier_GetAccountPlanState.html). For S3, limit bucket creation, public access block management and reads to the lab bucket pattern `retail-lab-*`, and object writes and reads to `walmart/lookups/` in that bucket. The verifier requires an active FREE plan, matching account ID, positive USD credits and more than one hour remaining. A missing API, unknown state or denied check stops the run before S3 access.

```sh
python -m deployment.cloud_run plan --include-aws-free-plan
python -m deployment.cloud_run deploy --catalog workspace --confirmed-free-edition --include-aws-free-plan
```

Only the two bundled lookup files go to S3. The runner requests bucket-owner enforcement, checks all four public-access blocks, writes with SSE-S3 and requires exact bytes on readback. Downloads replace the mapping files in a separately validated batch for the volume. This exercises S3 through the local client. It does not exercise a direct Databricks storage credential or an external location.

## 4. Inspect a live run or retry a failure

- The lab prefix is `retail_lab_<batch suffix>` with an additional `_s3` for the AWS route. Five schemas separate landing, Bronze, history, Silver and Gold. The serverless job has one task, no schedule and one concurrent run. No new warehouse is requested.
- Sixteen runtime modules and eight batch files are checked after upload. The manifest is uploaded last. An existing conflicting file, schema, volume or job stops the run. Review the original batch before changing anything.
- The first and replay runs must have distinct job run IDs, exactly one logical Bronze commit and matching Delta versions. dbt then runs debug, snapshot, run and test. Each child process receives a fresh CLI bearer credential through the adapter's secret variable.
- Only a successful remote reconciliation writes `.local/verification/results/databricks-verified.json` and `databricks-report.html`. Check the timestamp, commit, lookup transport and `aws` field. The last successful result can predate a failed attempt. Keep detailed job IDs, session files and logs private.
- Retry the **same command** after an interrupted request. The same batch reuses its namespace, verified files and job idempotency keys. Use `--attempt 2` or `--attempt 3` only after a confirmed failed job. An unknown job state must be resolved first. A fresh local run creates a new namespace.
- If the Git revision, workspace, warehouse, lookup bytes or table contract changed, inspect the difference and rebuild locally. Never edit the verification marker to pass a guard. Stop on quotas or permissions errors and review [troubleshooting](troubleshooting.md).

## 5. Remove only your lab resources

The verifier deliberately leaves the lab available for inspection. Use the private session records in `.local/verification/` to confirm the exact job, schema prefix, user folder and optional bucket. Inspect each resource before removing it. Delete only the unscheduled lab job, the matching workspace folder, its managed tables and volume, and the five matching schemas. Preserve the parent catalog and the existing SQL warehouse.

For S3, remove only the verified lookup objects and the recorded lab bucket if it is empty and dedicated to this run. Stop if there are unexpected objects or other users. Sign out of temporary sessions when done. Keep a private copy of any evidence you need before removing local run state.
