# Engineering audit and verification

**Scope.** The source inventory is the [123-file review revision](https://github.com/shivam1-dotcom/walmart-data-engineering/tree/bf090d7b9a22d6c6a038c2a927ec52546a9c5176), based on [the original main revision](https://github.com/shivam1-dotcom/walmart-data-engineering/tree/ca1232a08e323e2d0383533f5d472c2fb0443aa0). The implementation continues that history on `feature/retail-framework`. The assessment covers repository contents, accessible Git history, local test executions and [six GitHub CI jobs](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/runs/50714523139). It does not certify a production deployment.

## Inventory and findings

Every tracked path at the review revision was inspected, including configuration, package initializers and placeholders. The inventory included 119 text or placeholder files, the parsed lockfile, 432 sample aggregate records and two original screenshots. Use `git ls-tree -r --name-only bf090d7` for the exact list and `git diff --stat bf090d7...HEAD` for changes.

| Reviewed area | Original paths | Finding and action |
| --- | ---: | --- |
| Root settings, templates, Compose, Git rules, Python metadata, lock, README, policies and license | 14 | Retained MIT and line-ending conventions. Tightened ignore rules, covered development dependencies and replaced initial publishing guidance with safe checkout instructions. |
| `.vscode/` | 3 | Kept the interpreter and extension guidance. Added portable tasks and retained the Windows build. |
| `.github/` | 1 | Preserved read-only checks. Added pinned actions, full integration, browser and scheduler jobs, dependency monitoring, history scanning and contribution forms. |
| `sql_source/` | 11 | Kept numbered checksum migrations, deterministic source generation, transaction locking, logical changes, constraints and independent queries. Added connection validation, structured command events and integration tests. |
| `data/` | 4 | Reviewed both mappings and empty generated and landing placeholders. Restricted untracked inputs. Added a second example separately under `examples/`. |
| `databricks_notebooks/` | 19 | Reviewed the job notebook, Unity Catalog setup and checks, source registry, readers, windows, target, upload and reconciliation paths. Added strict typing, preflight drift checks, equal-time conflict detection, retryable transfer and commit metrics. |
| `dbt_walmart/` | 34 | Reviewed profiles, project settings, macros, sources, 17 models, two snapshots, analysis, schemas and custom tests. Moved unchanged-key filtering ahead of ranking and strengthened time and money reconciliation. |
| `airflow/` | 4 | Retained the two manual DAGs, their dependencies, retry policy and isolated dbt environment. Pinned build inputs and validated a real local scheduler execution. |
| `scripts/` | 12 | Reviewed PowerShell setup, optional publishing, local server, orchestrator, report and adapter checks. Improved startup validation, error paths, dbt artifact handling and safe retries. Added a benchmark. |
| `dashboard/` | 5 | Inspected grouping SQL and aggregate payload as well as the HTML, CSS and JavaScript. Added responsive, keyboard-operable filters, margin and loss views, run health and guarded CSV exports. |
| `tests/` | 9 | Retained prior regression coverage. Added disposable service support and tests for recovery, adapters, inputs, commands, configuration, reporting and documentation. |
| `docs/` | 7 | Reviewed the five walkthroughs and two screenshots. Updated all five guides and replaced screenshots with browser captures. Added operational, data and contribution references. |

The prior improvement touched eight paths. Its MIT license, contribution and security guidance, CI workflow, revised setup and README and three timestamp-order regressions are preserved or extended. `scripts/report.py` compares actual instants, including fractional seconds and time zone offsets. The original source migration and the license were kept intact.

## Before and after

| Concern | Review version | Implemented behavior |
| --- | --- | --- |
| First successful run | Aggregate preview or a larger platform-specific build | Portable dbt and DuckDB build with an independent example, plus both original routes |
| Schema and version drift | Explicit SQL projections and manifest hashes | Full staged schema, count, null, watermark and key checks, with existing-target guards |
| Interrupted Delta batch | Per-table transactions and a final watermark append | Logged Delta versions also block uncommitted local imports. Partial volume uploads can resume after byte comparison. |
| Silver selection | Rank all versions first | Discard already-applied keys before sorting, retaining missing older records |
| History and finance | Timestamp snapshots, initial reconciliation and 115 dbt checks | 125 dbt checks, including time-correct joins and more line-level measures |
| Consumer handoff | Reusable result files could outlive a failed step | Invalidate downstream artifacts and reject stale or incomplete results. Publish portable releases through a verified pointer. |
| Operations | Basic CI, startup and graph checks | Real database and Delta workloads, six CI jobs, coverage threshold, offline browser tests, full local Airflow replay and security scans |
| Public reuse | One themed example and mostly Windows instructions | TOML profiles, separate namespaces, data dictionary, cross-platform checks, contribution guidance and recovery playbook |

## Evidence

The measurements below cover the [verified implementation at f45dbca](https://github.com/shivam1-dotcom/walmart-data-engineering/commit/f45dbcaf1b7b0e235248ea912dca35bdc2b9a4c4) on 21 December 2026. All six CI jobs passed. The same Python tests ran on Windows and Linux. Their totals should not be added together. The [test guide](testing.md) has commands and benchmark samples.

| Check | Observed result |
| --- | --- |
| Original Windows Python baseline | 75 tests passed initially. Three temporary-directory setup errors were rerun successfully in isolated storage. Combined coverage was 979 of 1,463 statements, 66.92%, across the three original application packages. |
| Expanded Windows implementation | 197 tests passed with five adapter deprecation warnings in 248.34 seconds. 2,124 of 2,278 statements, **93.24%**, including the new CLI and the DAG directory. The baseline used a smaller denominator. |
| [Linux integration](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/runs/50714523139/job/156492474347) | 197 passed with five warnings in 214.77 seconds. 2,122 of 2,278 statements, **93.15%** coverage. The real PostgreSQL, Spark, Delta and dbt groups ran. |
| Windows reference build | 103,222 rows across seven inputs, two snapshots, 13 materialized models, four ephemeral models, 125 passing dbt tests and 125 successful compiled SQL checks in local Spark. All six Gold row multisets matched in both directions. |
| Financial controls | 80,951 unique line keys across all statuses. 18,806 completed baskets, 110,339 recognized units, $829,283.04 net sales and $233,173.85 gross profit. |
| [macOS](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/runs/50714523139/job/156492474234) and [Windows](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/runs/50714523139/job/156492474247) | Both ran the portable sample and two builds. The second run wrote zero rows in all seven tables and retained 8,350 cents net sales. |
| [Airflow](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/runs/50714523139/job/156492474240) | Two SDK tests and validated Compose startup. All four scheduled local tasks passed on their first attempts against a real synthetic Delta lake. |
| [Dashboard](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/runs/50714523139/job/156492474054) | Offline Chrome, eight widths from 320 to 1,366 pixels, three views, keyboard month selection, reset, CSV checks, a negative month and an empty selection. |
| [Security checks](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/runs/50714523139/job/156492474241) | No Gitleaks finding in the available checkout history. No known vulnerabilities or adverse statuses in 107 locked Python distributions at scan time. [License inventory and limits](dependencies.md). |
| Incremental selection | 2,198 identical selected rows from 210,000 inputs. Spark median 402.00 to 287.60 ms, DuckDB 40.18 to 38.65 ms. [Scope and individual timing samples](testing.md#measure-incremental-selection). |

A [repeat CI run](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/runs/50714003049) identified an HTTP failure while preparing Spark for the scheduler test. The corrected downloader uses up to three attempts, two hosts and the same pinned digest. All four mirror downloads matched their expected hashes. A separate local test deliberately returned HTTP 503 on the first request, then downloaded and verified Delta storage through the mirror. The current scheduler check succeeded.

The reference checkout contains 164 paths. All 123 original paths remain, with 62 modifications and 41 additions. Local and GitHub file IDs matched. The source ZIP matched the same tree, allowing for the four PowerShell files with Windows line endings. A clean checkout from a verified Git bundle generated a byte-identical offline dashboard. The 12 setup and documentation checks passed on that checkout.

Use the [branch checks](https://github.com/shivam1-dotcom/walmart-data-engineering/actions/workflows/checks.yml?query=branch%3Afeature%2Fretail-framework) for the latest revision. Python coverage includes unexecuted DAG statements. SQL, browser, container and SDK checks are separate evidence.

## Failure drills and limits

- Integration tests interrupt a run after a successful customer merge. The watermark remains unchanged. Local import rejects the uncommitted Delta version. Retrying writes only the remaining product, order and line. An identical replay produces no business changes.
- A transaction with an update timestamp 25 seconds behind the cursor is captured through overlap. A stale product backfill cannot undo newer data. Deleting an older Silver key in a test database exercises recovery without a global maximum filter.
- A membership change and a price change produce new historical versions. A new checkout resolves to both new keys. Earlier BI rows are preserved, and replay creates no extra version. Snapshots observe states only at run time.
- Input tests include duplicate records, missing references, changed headers, invalid amounts, incomplete manifests, corrupt Parquet, missing footer statistics, late writes and conflicting upload bytes. A failed portable release leaves the successful pointer intact.
- Test doubles cover AWS and Databricks requests. Local compilation and Spark comparison do not exercise remote permissions, the actual serverless runtime, managed SQL writes, OAuth, cloud cost or quota behavior.
- The portable path reads complete datasets into memory and retains prior releases. Local verification materializes individual tables. Single-writer assumptions, full Gold rebuilds, hard deletes, changes between snapshots and transactions beyond the overlap remain operational constraints.
- The explicit CI scans are scoped to Git history and locked Python advisories. They cannot prove that no secret ever existed, identify all sensitive values in binaries or certify every transitive image and JVM dependency. Never treat raw customer data or offline reports as public by default.

## Publication decision

The branch is suitable for **maintainer review as an open-source reference implementation**. It is also a reproducible portfolio demonstration. A deployment serving real customers would need an approved cloud validation, controlled publication of shared Gold tables, retention and privacy controls, a recovery exercise and access review.

Before a first release, confirm a private disclosure channel, review the license inventory and CI results, update branch-specific links to the approved distribution branch, and invite independent reproduction. Merge and release remain explicit maintainer decisions. See the [roadmap](roadmap.md) and [change record](../CHANGELOG.md).
