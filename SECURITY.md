# Security policy

This is a source project with synthetic demonstrations. There is no supported production distribution or guaranteed response time. Report issues against an exact commit and identify the affected workflow.

## Report a vulnerability privately

Use **Security → Report a vulnerability** if GitHub private reporting is available for this repository. See [GitHub's reporting guide](https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/report-privately). If it is unavailable, open a general issue requesting a private contact channel without disclosing details. Wait for a private response before sharing evidence.

Include the affected component and commit, expected impact, a minimal synthetic reproduction, environment versions and mitigations already attempted. Exclude real customer records, private endpoints, credentials, full task logs, raw extracts and signed links. Do not test against another person's service.

## If credentials may have leaked

1. Revoke or rotate the credential with its issuer and review access logs. Notify the affected owner through a private channel.
2. Restrict access to any exposed exports or artifacts. Identify affected commits, retained CI artifacts, logs, forks and caches without copying sensitive values into issues.
3. Correct the source and rotate dependent runtime settings. Review [GitHub's history guidance](https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/removing-sensitive-data-from-a-repository) before coordinating any history changes. Deleting a file from the latest commit leaves prior copies.

## Boundaries and safe operation

- Use synthetic data in tests. Inspect `git diff --cached` and all untracked paths. Ignore rules reduce accidents but cannot protect files that were already tracked. Keep profiles, password files and generated data under ignored paths with restricted access.
- The scheduler uses an ignored runtime secret and locally generated Compose settings. The developer stack uses Simple Auth Manager and loopback only. Preserve encryption keys with metadata. Keep the Docker socket and service logs private.
- Use role-based, least-privilege access. Prefer a read-only extract identity, private buckets, scoped Unity Catalog grants and verified TLS. Avoid secrets in shell arguments, notebook widgets and checked-in dbt profiles.
- Treat Bronze, Silver, raw snapshots, DuckDB files and archived releases as sensitive. The OBT includes customer IDs. HTML embeds the **complete** aggregate dataset. A filter does not redact the underlying file. Small groups can still reveal information. Review every shared CSV.
- Use trusted configuration, input directories and notebook sources. Batch hashes detect corruption but provide no signer identity. Isolate writers, protect the manifest from tampering and reconcile the source after recovery.
- Review dependency and browser-test updates, pinned actions and build inputs. [CI](.github/workflows/checks.yml) runs checks with read-only permissions, Gitleaks on available history and a Python lock advisory scan. Only the separate v0.2.0 publisher has repository write access. It requires a specifically titled push to the original repository's main branch, all six successful checks, the matching project version, an unused tag and a matching artifact digest. It verifies the seven expected filenames, checksums and MP4 parity before publishing. It never checks out or executes project code. Neither scan guarantees the absence of leaks or vulnerable components. See [scope](docs/dependencies.md).

## Optional verification environments

- Keep [verification](docs/free-edition.md) on personal, synthetic-only resources. Confirm the Databricks plan in the browser. Warehouse size alone cannot establish the billing tier. The AWS guard requires the active Free account plan and rejects paid accounts even if promotional credits remain.
- Use a dedicated CLI OAuth profile and temporary AWS sessions. Never paste an export-credentials response, authentication URL, account identifier, sign-in code or session file into an issue. Treat local CLI settings and credential processes as executable, trusted configuration.
- Keep all of `.local/verification/` private, including success markers, job IDs, dbt logs, raw batches and DuckDB files. Reconcile the target and inspect existing resource ownership before retrying or cleaning up. The sample application requires a trusted local checkout and a single operator.
- The walkthrough folder contains one explicitly allowlisted aggregate CSV and a fixed, synthetic HTML snapshot. Review changes to its manifest and sample totals alongside the underlying report. The automated checksum test detects changes but does not authenticate the publisher.

## Maintainer triage

Acknowledge privately, reproduce with synthetic inputs, agree on impact and scope, and coordinate any fix and disclosure with affected parties. Include a regression test without sensitive details. Publish an advisory when appropriate and document the affected and fixed versions accurately.
