# Development roadmap

Priorities are provisional and have no assigned release dates.

## 1. Prepare a reviewed release

- Review the feature diff, MIT license, dependency notices and synthetic data provenance. Verify private vulnerability reporting is available or publish a working private contact method.
- Have a new contributor follow the quick start in a clean checkout and record any friction. Confirm the default-branch documentation, badges and clone instructions before tagging a release.
- Require the passing checks in the repository's review process. Publish a versioned changelog and upgrade notes only after an approved merge. Test the documented legacy Bronze log transition on a retained copy.

**Exit condition** — a maintainer can reproduce the report and recovery drill from the exact reviewed revision, including an unchanged replay.

## 2. Validate an optional cloud path

- In an authorized isolated environment, verify a private S3 mapping release, Unity Catalog grants, volume upload retry, managed notebook ingestion and SQL warehouse snapshots. Record resource limits and cost controls before any run.
- Exercise a lost job response and a partial Bronze write, then compare all Gold rows with a known local fixture. Verify when scheduled authentication is unavailable and document the fallback.
- Add a publish-after-test mechanism for shared Gold readers, with rollback to the previous tested version. Define retention for staging data, history, telemetry and customer identifiers.

**Exit condition** — redacted evidence shows isolated credentials, repeatable runs, controlled failure recovery and no partial results visible to consumers.

## 3. Expand only where usage justifies it

- Gather reproducible examples from other retailers. Prioritize the most common missing assumption, such as partial returns, multiple tenders or non-US regions. Specify the accounting rules before adapting the model.
- Measure larger change fractions, skew and row widths. Compare a bounded change feed with the current per-key scan. Include full write cost, resource use and correctness for late and missing keys.
- Decide whether to support deletion events and intermediate versions through a durable source change log. Add retention and privacy tests before accepting real data.
- Improve keyboard and screen-reader coverage with user feedback. Record reproducible operating-system and browser combinations.

**Exit condition** — each new contract has a second independent synthetic example, data quality tests, migration instructions and a measurable reason to maintain it.

Start with the [beginner tasks](../CONTRIBUTING.md#good-first-contributions). Report actual feedback, fixes and releases in the project history as they occur.
