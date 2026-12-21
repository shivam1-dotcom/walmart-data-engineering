# Troubleshooting and recovery

Start with the first failure. Keep the previous successful release, source extract and logs until reconciliation passes. Never resolve a version conflict by deleting a customer history table, altering an applied migration or moving a watermark manually.

## Local setup

| Symptom | Diagnosis and recovery |
| --- | --- |
| Missing Python package or dbt adapter | Run `python -m retail doctor` with the project interpreter. Restore `uv sync --locked --group warehouse` for CSVs or `uv sync --locked --group spark` for the full path. Use `uv run --no-sync` afterward. |
| PowerShell refuses a script | Check your organization's execution policy. Use the documented individual Python commands in a reviewed checkout where possible. |
| Windows pytest cannot write to a temporary directory | Pass a **new** dedicated `--basetemp` path under `.local` as in [testing](testing.md). pytest clears its base directory. Never point it at existing data. |
| PostgreSQL will not start | Check `python -m scripts.local_postgres status`, the private server log and port 55432. The helper uses its own credentials. Preserve the data directory and original passwords. |
| Spark cannot start or reports a checksum mismatch | Verify Java 21, available disk space, loopback access and the named artifact in `.tools`. Transport failures get at most three attempts across Maven Central and a verified alternate host. The `spark_artifact` event identifies the artifact, attempt and failure code. A checksum mismatch stops immediately. Re-download only the affected file from the configured official source after reviewing the checksum. Never disable verification. |
| The online source cannot be reached | Use the staged route. A remote container or notebook has its own loopback address. For remote PostgreSQL verify the direct host, database name, read permissions, TLS settings and certificate trust. |

## CSV and warehouse recovery

- **Unexpected header or invalid value**. Run `python -m retail validate --config PATH`. Compare the field and row with the [dictionary](data-dictionary.md) and aliases. Use exact headers, complete images, decimal money and timestamps with offsets. Correct the source before a run.
- **Missing, stale or conflicting version**. Compare the same business key in the current and previous images. Include every previously seen operational key. Preserve `created_at` and increase `updated_at` for any change. Logical inactivity is supported. Hard deletes require a separate design.
- **Dataset locked**. Check for an active process writing that dataset, including another terminal or scheduler. Wait for it to finish. Only after confirming a crash and no live writer, archive the stale `writer.lock` outside the dataset and retry. Never release another writer's lock.
- **Failed portable run**. Inspect the failing stage in stderr. `current.json` still points to the prior successful release if there was one. Open that report while fixing the next input. A crash after the directory rename can leave an unreferenced release. Verify IDs and backups before cleanup.
- **Namespace changed or previous warehouse missing**. Restore the exact revision and manifest from a consistent backup, or choose a new ID to intentionally start a new history. Changing the profile ID is a reset of history for that independent dataset.
- **dbt profile out of date**. Compare your ignored `profiles.yml` with [the example](../dbt_walmart/profiles.yml.example). The wrapper deliberately preserves existing credentials and profile directories. Keep identifiers consistent between inputs and targets.

## Bronze failure matrix

| Failure point | Durable state | Safe next action |
| --- | --- | --- |
| Extraction or transfer stops | No complete manifest | Create a new local extract if necessary. Resume upload with identical bytes. A different payload needs a new batch ID. |
| Contract, count or digest check fails | Input rejected | Inspect source schema, release ID and cutoff. Regenerate the batch from a trusted source. Do not edit the manifest to fit damaged files. |
| Gap in staged coverage | No cursor advance | Extract from the earliest successful upper bound minus overlap, or provide a full image. Backfill both UTC boundaries for a specific interval. |
| A MERGE succeeds before a later failure | Some table versions advance without a commit record | Keep readers gated. Retry the same input and table scope. Verify committed versions and reconcile before dbt. |
| New version conflicts at the same timestamp | Current value preserved for the conflicting key | Correct the upstream version or choose the last consistent image. Never resolve an equal-time conflict by load order. |
| Legacy log or uncommitted Delta changes | Local import blocked | Check for another writer and failed jobs. Retry the interrupted run, then run one complete incremental interval with a new cutoff. Review [version checks](step-03-bronze.md#observe-and-recover). |
| Late commit falls outside overlap | Existing successful cursor | Backfill the affected `updated_at` interval. Confirm key coverage and sales, then review overlap against observed transaction delay. |

## dbt, Airflow and dashboard

- **Pending, missing or out-of-order results**. Keep one writer per namespace. Rerun the full wrapper in order from load or snapshot through run and test, then regenerate the report. Do not copy a prior test artifact over a failed one.
- **Health checks fail**. Validate with `docker compose --env-file .local/airflow.env config -q`. Inspect `docker compose --env-file .local/airflow.env ps -a` and restricted service logs. A successful migration exits once. Check resource limits, port 8080 and bind-mount permissions. Preserve metadata and its matching keys.
- **Cloud job response lost**. Keep the same Airflow run identity. The trigger reattaches to the previous submission. Inspect the remote job before starting a new logical run. Missing status blocks downstream work. Never publish an unredacted task log.
- **Sales appear lower than line totals**. Reset filters. Only completed orders contribute. Compare store-local dates, duplicate order counts and original discounts. [The reconciliation SQL](../dbt_walmart/tests/reconcile_bronze_to_gold.sql) checks line keys and measures.
- **No chart or CSV available**. Open the generated HTML in a browser with local JavaScript enabled. The sample requires no network. Check for an empty selection, then reset the filters. Sharing the HTML shares every underlying aggregate.

If the issue persists, open a sanitized [bug report](../.github/ISSUE_TEMPLATE/bug_report.yml) with the command, revision, expected result and a synthetic reproduction. Follow [SECURITY.md](../SECURITY.md) for sensitive issues.
