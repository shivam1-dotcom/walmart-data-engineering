# Step 1 · Set up the repository and VS Code

The [quick start](quickstart.md) offers a Python-only preview. Use this page for a reproducible development environment. Run commands from the repository root after checkout.

## Install the tools

Use Git, CPython 3.13 and uv 0.14.0. VS Code is optional. The initial downloads require internet access.

### Windows x64 and PowerShell

Install only missing applications. Reopen the terminal after installation.

```powershell
winget install --id Git.Git --exact
winget install --id Python.Python.3.13 --exact
winget install --id Microsoft.VisualStudioCode --exact
git --version
py -3.13 --version
```

### Linux or macOS

Install Git and CPython 3.13, including `venv`, from your preferred package manager. Verify the interpreter with `python3.13 --version`. Java and PostgreSQL are optional until the full integration path.

## Open the repository

```sh
git clone --branch feature/retail-framework https://github.com/shivam1-dotcom/walmart-data-engineering.git
cd walmart-data-engineering
git status --short --branch
code .
```

The example targets the implementation branch. For a contribution, start your own branch from the revision under review. The initial private-mirror helper `scripts/publish.ps1` is unnecessary for an existing repository.

## Restore a locked environment

**Portable setup** works with `uv` on PATH. If uv is missing, run the relevant bootstrap snippet in your current shell.

```powershell
py -3.13 -m venv .tools\bootstrap
.\.tools\bootstrap\Scripts\python.exe -m pip install "uv==0.14.0"
$env:Path = "$PWD\.tools\bootstrap\Scripts;$env:Path"
```

```sh
python3.13 -m venv .tools/bootstrap
.tools/bootstrap/bin/python -m pip install 'uv==0.14.0'
export PATH="$PWD/.tools/bootstrap/bin:$PATH"
```

Use these commands on all platforms after that. The warehouse group includes DuckDB, dbt-duckdb and delta-rs. The development group is installed by default.

```sh
uv sync --locked --group warehouse
uv pip check
uv run --no-sync python -m retail doctor
uv run --no-sync python -m retail demo
```

**Windows automated setup** installs a private copy of uv, copies `.env.example` to `.env` only if missing and runs the setup tests. This helper also prepares the Windows Spark script. It preserves the Spark group if installed.

```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\setup.ps1
.\.venv\Scripts\python.exe -m retail doctor
```

The Spark group includes the warehouse group. Use `--group spark` on future syncs if testing Spark. A plain `uv sync` can remove optional packages. `uv run --no-sync` preserves the selected groups.

## VS Code tasks

Select the project interpreter with **Python → Select Interpreter**. Use `.venv\Scripts\python.exe` on Windows or `.venv/bin/python` on Linux and macOS. From **Terminal → Run Task**, choose the sample preview, portable retailer demo or service-free tests. The portable demo is the default build. The full Windows task downloads the additional runtime. Integration tests assume Java 21, the Spark group and a disposable PostgreSQL service.

No password belongs in VS Code settings. [The recommended extensions](../.vscode/extensions.json) are optional.

## Verify the result

```sh
uv run --no-sync python -m pytest -q tests/test_setup.py
uv run --no-sync ruff check .
git check-ignore -v .env .venv/pyvenv.cfg data/landing/orders.csv
git status --short --branch
```

Use a Git checkout for ignore-rule tests. Double-check the destination before adding any `DATABASE_URL`. The portable demo has no source database to initialize. The [configuration reference](configuration.md) explains all three runtime files.

## Optional services

- [Step 2](step-02-postgresql.md) creates a dedicated PostgreSQL database and generates the larger synthetic example.
- [Step 3](step-03-bronze.md) selects staged files, JDBC, optional S3 or a Unity Catalog volume.
- [Step 4](step-04-dbt.md) builds history and marts. [Step 5](step-05-airflow.md) adds Docker Compose and Airflow for manual runs.
- See [testing](testing.md) for Linux service setup and [troubleshooting](troubleshooting.md) for common failures.
