# Changelog

## [0.2.0](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/tag/v0.2.0) · 2026-12-21

[Download the video](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/download/v0.2.0/retail-walkthrough.mp4) or [get the offline tutorial](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/download/v0.2.0/retail-walkthrough.zip). Extract the ZIP and open `index.html` for the chapter player and dashboard.

- Added a [fresh local verification run](docs/free-edition.md) with a disposable PostgreSQL database, immutable synthetic batch, Delta replay checks and six-table Spark SQL comparison.
- Added an optional Databricks Free Edition runner and a separate AWS Free account plan check. Tests cover wrong targets, modified inputs, failed replays, conflicting uploads and incomplete query results.
- Added an [offline video tutorial](docs/walkthrough/README.md) with ten chapters, English captions, a transcript, the released dashboard, an example export and checksums.
- Extended Python coverage to include deployment code. [Verification results](docs/verification-results.md) distinguish simulated services from live provider checks.
- Added release packaging checks for file hashes, missing captions, the license and dashboard parity. The standalone MP4 is identical to the copy in the tutorial ZIP.

## [0.1.0](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/tag/v0.1.0) · 2026-12-21

First source release. This version builds on [the original review](https://github.com/shivam1-dotcom/walmart-data-engineering/tree/bf090d7b9a22d6c6a038c2a927ec52546a9c5176). The original MIT license, chronological dbt result checks, contributor guidance and CI foundation are retained.

### Added

- An offline dashboard ZIP with its MIT license and SHA-256 checksum, built from the browser-tested sample.
- A retailer profile and CLI with validation, local publishing, staged Parquet and a second synthetic Corner Market example.
- Source and batch schema checks, duplicate detection, equal-time conflict handling, per-table execution metrics and Delta commit-version tracking.
- As-of key tests, stronger per-line reconciliation, adapter parity checks, recoverable volume upload tests and reproducible query benchmarks.
- Offline profitability, pipeline diagnostics, store and month filters, keyboard navigation, responsive layouts and filtered CSV export.
- Cross-platform demo checks, Linux PostgreSQL and Spark integration, statement coverage, a containerized local Airflow replay, lock advisory checks and full-history secret scanning.
- Setup, configuration, provenance, recovery, roadmap, community and reporting guides with automated documentation checks.

### Changed

- Silver filters unchanged keys before ranking candidates. Per-key comparison still admits older records that are missing locally.
- dbt refuses stale result artifacts and the report reconciles gross profit, units, orders and cents. The CSV route switches its current revision only after successful checks.
- Local Spark retries transport failures across two Maven Central hosts. The same digest check applies before each artifact becomes visible in the cache.
- Container images, actions and test assets use pinned versions or digests. The Windows bootstrap includes the local warehouse group. Existing Windows, PostgreSQL, Spark and Databricks entry points remain available.

### Upgrade notes

Restore the locked environment with the intended group. Compare existing ignored profiles with the tracked examples before using custom schemas. Run a complete fresh incremental interval to populate versioned records in an older Bronze run log. Keep existing history and reconcile before serving results. See [the recovery guide](docs/troubleshooting.md).
