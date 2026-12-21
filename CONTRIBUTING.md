# Contributing to the retail framework

The fastest way to understand a change is to run [Corner Market](docs/quickstart.md), inspect the output and repeat the same run. A contribution can be a reproducible issue, a documentation correction, a synthetic fixture or code. Follow the [code of conduct](CODE_OF_CONDUCT.md) and [private reporting instructions](SECURITY.md).

## Good first contributions

| Small task | Where to start | What would demonstrate success |
| --- | --- | --- |
| Add a store timezone boundary case | [Retail tests](tests/test_retail.py) | A checkout just after midnight UTC appears on the previous local day in the expected store. |
| Test a new vendor vocabulary | [Example profile](examples/corner-market/retail.toml) | An alias maps a new raw status to a canonical value. An unknown status fails with a field and row number. |
| Add a dashboard regression case | [Browser tests](tests/dashboard.cjs) | A keyboard-only filter and reset preserve the expected total at a narrow width. |
| Improve a recovery instruction | [Troubleshooting](docs/troubleshooting.md) | A reproducible error, safe diagnostic and verified recovery command use only synthetic data. |

Search existing issues before starting a large change. For a new integration, explain the source contract, how it handles replays and what a contributor can test without credentials.

## Development workflow

1. Fork the repository or create a focused branch if you have write access. Start from the revision you intend to target. Use a descriptive branch such as `fix/late-checkout`.
2. Set up Python 3.13 and uv 0.14.0 using [the guide](docs/step-01-setup.md). Use a clean checkout or an isolated dataset ID. Avoid existing databases and cloud writes.
3. Reproduce the problem with the smallest useful synthetic input. Add a regression test, implement the change and run the relevant checks.
4. Review `git diff --check`, `git diff --cached` and `git status --short`. Keep commits focused. Describe behavior, evidence, risk and anything you could not test in the PR.

```sh
uv sync --locked --group warehouse
uv run --no-sync ruff check .
uv run --no-sync ruff format --check .
uv run --no-sync python -m pytest -q
node --check dashboard/app.js
uv run --no-sync python -m retail demo
```

For database, Delta or dbt changes, use [the full integration suite](docs/testing.md#full-integration-suite) and the Spark group. CI requires at least 85% Python statement coverage. Skipping unavailable local integrations is fine when explicitly disclosed. Changes affecting orchestration should include the results of DAG validation and, where possible, the container replay.

## Review checklist

- Keep money in decimals and report aggregates in integer cents. Reconcile baskets separately from line and category counts. Test zero-sales periods, losses and status changes.
- Exercise a duplicate replay, failure after a write, an older missing key and a conflicting timestamp. Keep watermark advances tied to successful batches.
- For a schema change, update the [registry](databricks_notebooks/config/sources.py), adapters, typed Parquet contract, dbt tests and [dictionary](docs/data-dictionary.md). Add numbered migrations without editing previously applied SQL.
- Verify offline rendering, labels, keyboard navigation and CSV contents when changing the dashboard. Regenerate tracked sample data only from the exact synthetic baseline and inspect it for private fields.
- Pin new third-party actions to reviewed commit IDs. Update `uv.lock`, [the inventory](docs/dependencies.md) and checksum references alongside dependency changes. Explain why an added dependency is needed.
- Keep real records, API tokens, generated reports, dbt targets and notebook output out of Git. Never paste credentials into an issue or PR.
- Document user-visible changes in [the changelog](CHANGELOG.md). Submit only material you have the right to share under the [MIT license](LICENSE).
