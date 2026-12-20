# Contributing to the retail pipeline

Start with the [sample dashboard](README.md#preview-without-a-database). It works without credentials. For a first change, try reproducing a report discrepancy with a small synthetic fixture in `tests/test_report.py`.

## Run the local checks

Use Git, Python 3.13, uv and Node.js from the project root. The first sync downloads the locked packages. These checks need no database or cloud account.

```sh
uv sync --locked --group warehouse --group dev
uv run --no-sync ruff check sql_source databricks_notebooks scripts tests airflow
uv run --no-sync python -m pytest -q
node --check dashboard/app.js
uv run --no-sync python -m scripts.report --sample
```

For a Windows environment already configured with Spark, keep the Spark group installed by adding `--group spark` to the sync command. Use the [full local setup](README.md#run-the-full-local-pipeline) for database, Delta and warehouse changes. Record skipped integration tests in your pull request.

## Prepare a change

1. Fork the project or create a branch if you have write access. Keep changes focused on one behavior.
2. Add a regression test. For sales changes, reconcile line keys and amounts and check mixed-category baskets. For ingestion changes, replay the same input twice and verify watermarks after a failed run.
3. For dashboard changes, check the full year, one month, region and channel filters, then reset. Explain any changed sample totals and regenerate the fixture only from synthetic data.
4. Review the staged diff. Exclude local credentials, generated reports and extracts. Open a pull request with the problem, approach and test results.

For a bug report include the commit, OS, Python version, exact command, expected result and sanitized output. Follow [SECURITY.md](SECURITY.md) for sensitive issues.
