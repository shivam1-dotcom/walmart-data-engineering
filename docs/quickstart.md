# Quick start

Choose the depth you want. No cloud account is required. Start in the repository root. The first dependency installation needs an internet connection.

```sh
git clone https://github.com/shivam1-dotcom/walmart-data-engineering.git
cd walmart-data-engineering
```

The default branch is `main`. To reproduce the video walkthrough release from a clean checkout, run `git switch --detach v0.2.0`. See the [environment guide](step-01-setup.md) for VS Code and Python setup.

## 1. View a finished report

The [v0.2.0 release](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/tag/v0.2.0) offers three starting points.

- [Video walkthrough](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/download/v0.2.0/retail-walkthrough.mp4) covers sales, profit, CSV exports and pipeline health in 3 minutes 9 seconds.
- [Offline tutorial](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/download/v0.2.0/retail-walkthrough.zip) includes the chapter player, captions and dashboard. Extract it and open `index.html`.
- [Dashboard only](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/download/v0.2.0/retail-dashboard.zip) includes the report and license. Extract it and open `retail-sales.html`.

To check one download, compare its SHA-256 digest with the matching line in [SHA256SUMS](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/download/v0.2.0/SHA256SUMS). For the dashboard, use `Get-FileHash retail-dashboard.zip` in PowerShell, `sha256sum retail-dashboard.zip` on Linux or `shasum -a 256 retail-dashboard.zip` on macOS.

To build it yourself, run the following command in the source checkout.

Use Python 3.13. On Windows, `py -3.13` can replace `python` in the first command.

```sh
python -m retail sample
```

Open `data/generated/retail-sales.html` by double-clicking it. The HTML embeds its CSS, JavaScript and the [aggregate fixture](../dashboard/sample.json). No web server or package installation is needed.

1. Select **November** in the trend. Its synthetic sales total is **$122,768.11**.
2. Choose a region, store and channel, then export the visible slices as CSV.
3. Reset the filters. Compare sales with gross profit and inspect the pipeline checks. Status describes the generation run. The offline file cannot poll live services.

## 2. Build a new warehouse and report

Use Python 3.13 and uv 0.14.0. If `uv` is unavailable, follow [setup](step-01-setup.md#install-the-tools). These commands run on small synthetic grocery store files.

```sh
uv sync --locked --group warehouse
uv run --no-sync python -m retail doctor
uv run --no-sync python -m retail validate --config examples/corner-market/retail.toml
uv run --no-sync python -m retail demo
```

Expect nine orders, thirteen line items, six completed orders, **8,350 cents** net sales and a report path. The nine orders include statuses that contribute no recognized revenue. Open the printed `retail-sales.html`. In the profit view, September has a loss of **$2.50**.

Run the final command a second time. All `rows_written` counts should be zero. A successful replay still checks the models and publishes a new report. See `.local/retail/corner-market/current.json` for the successful revision, per-table writes and test count. Its sibling revision directory contains the DuckDB database, dbt results and HTML.

## 3. Try custom CSVs

Copy the complete example into an ignored directory from the project root. Use an unused directory name on subsequent attempts.

```sh
uv run --no-sync python -c "from shutil import copytree; copytree('examples/corner-market', '.local/my-store')"
```

Edit `.local/my-store/retail.toml`. Set `id = "my-store"` and a title. Replace all seven files with a small synthetic dataset using the [contract](data-dictionary.md). Headers, file names and selected category values can be remapped. Keep related rows together and advance `updated_at` when a value changes.

```sh
uv run --no-sync python -m retail validate --config .local/my-store/retail.toml
uv run --no-sync python -m retail run --config .local/my-store/retail.toml
```

Use a distinct ID for each retailer. Validation checks the input alone. The run also checks versions against the previous successful release, transforms the data with dbt, tests it and publishes only on success. Older releases are retained. This route loads all seven input files in memory. For larger sources use [PostgreSQL staging](step-03-bronze.md).

## Next steps

- [Full pipeline](../README.md#run-the-full-local-pipeline) covers PostgreSQL, PySpark and Delta.
- [Configuration](configuration.md) lists mappings, CLI flags and runtime settings.
- [Troubleshooting](troubleshooting.md) covers failed setup, locks, version conflicts and rejected inputs.
