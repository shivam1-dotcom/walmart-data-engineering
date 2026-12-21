# Verification record

**Scope** · Synthetic Walmart-themed reference data, verified locally on 21 December 2026. [Machine-readable results](verification-results.json) contain aggregate counts and totals. [Reproduce this run](free-edition.md) with a disposable local database. The [original release audit](audit.md) covers v0.1.0 separately.

## What changed

| Area | At v0.1.0 | At v0.2.0 |
| --- | --- | --- |
| Full-size pipeline | Separate setup, data, dbt and parity commands | One entry point with a new database, run directory and a success marker published last |
| Optional cloud run | Parameterized notebook, Airflow DAG and manual setup | A gated operator command with upload checks, two distinct job runs, table versions and aggregate reconciliation |
| S3 | General release uploader | Optional two-file path with active Free plan, ownership, privacy and byte checks |
| Dashboard tutorial | Offline report ZIP | Narrated [video and player](walkthrough/README.md), captions, transcript, export and asset checksums |
| Quality | Python coverage tracked for the pipeline packages | Deployment code included in coverage, plus simulated provider failures and a local Spark catalog exercise |

## Measured results

| Check | Observed result |
| --- | --- |
| PostgreSQL, seed 42 | 12 stores, 2,000 customers, 240 products, 20,000 orders, 80,951 order lines |
| Integrity | Seven checks returned zero violations. Repeating the seed inserted zero rows. |
| Lookup release | Two CSVs, 602 bytes, 8 categories and 11 state mappings. Upload and download checked in Moto. |
| Delta | 103,222 rows across seven tables. Replay wrote zero rows and changed no versions, including the run ledger. |
| Local dbt | Two snapshots, 13 models and 125 tests succeeded. |
| Spark SQL | All 125 compiled tests passed. All six Gold tables matched DuckDB in both directions, including duplicate multiplicities. |
| Named tables | The local Spark catalog reproduced seven table counts and seven commit-version checks. Replay changed no versions. |
| Sales reconciliation | 18,806 completed orders, 110,339 units, $829,283.04 net sales and $233,173.85 gross profit. |
| Reporting | Both sales tables retained 80,951 unique lines. All 432 dashboard groups matched the saved sample. |
| Walkthrough | 2,271 frames decoded, 34 caption and speech segments, ten chapter seeks and seven view widths from 320 to 1,440 pixels. |

The offline replay uses local Spark, Delta Lake and a disposable PostgreSQL database. The Databricks adapter compiles SQL offline. Spark uses observed local snapshot history. The report adapter test feeds real DuckDB results through an API double. No external warehouse executes those tests.

## Automated checks

[Commit eef9b61](https://github.com/shivam1-dotcom/walmart-data-engineering/commit/eef9b611edac226eb008bcd35c1f90b82916e359) passed [all six GitHub checks](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/runs/50830489895). The release-only publishing step stayed skipped. The [test guide](testing.md) defines Python statement coverage and the 85% minimum.

| Full suite | Passed | Missed statements | Total statements | Coverage |
| --- | ---: | ---: | ---: | ---: |
| Linux, GitHub Actions | 243 | 171 | 2,840 | 93.98% |
| Windows, local checkout | 243 | 168 | 2,840 | 94.08% |

These figures describe the verification commit before five release-packaging tests were added. The [GitHub Actions history](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/workflows/checks.yml) records subsequent runs.

Each run reported five Pydantic deprecation warnings in the Databricks adapter. Coverage excludes SQL, browser code and third-party libraries. It counts each executed Python statement regardless of whether a provider was simulated.

The CI Airflow scheduler completed Delta loading, snapshots, model execution and tests on its first attempt with the smaller Corner Market fixture. The portable demo and replay passed on Windows and macOS. Offline browser checks exercised eight widths, keyboard filters and CSV export. The dependency audit found no known issues in 107 packages at scan time. The history scan reported no leaks in the fetched GitHub history. These checks cannot guarantee the absence of vulnerabilities or secrets.

## What remains unverified

No live AWS account, bucket or Databricks job was used for this record. Local tests cannot certify a billing plan, login, serverless workspace compatibility, IAM grants, workspace API permissions or live provider behavior without owner access. A volume-only workspace run skips AWS. The S3-assisted route additionally tests private S3 reads and writes.

Do not upload private run directories to demonstrate success. Compare a fresh local run with this aggregate record, then inspect a new provider receipt privately using [the verification guide](free-edition.md#4-inspect-a-live-run-or-retry-a-failure).
