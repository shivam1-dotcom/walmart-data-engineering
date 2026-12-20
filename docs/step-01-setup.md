# Step 1 · Set up a Windows development environment

[Project layout](../README.md#repository-layout) · [Setup script](../scripts/setup.ps1) · [Tests](../tests/test_setup.py)

**Goal** — Open the project in VS Code and reproduce the same local dbt and Python environment from a clean Git checkout. No database, bucket, cluster or Airflow service is required yet.

## 1. Check prerequisites

Open **Terminal → New Terminal** in VS Code and choose **PowerShell**. Check each tool individually.

```powershell
git --version
py -3.13 --version
code --version
```

If a command is missing, install only the corresponding tool and reopen the terminal. The Windows Python launcher selects the intended interpreter even when other programs provide their own `python.exe`.

```powershell
winget install --id Git.Git --exact
winget install --id Python.Python.3.13 --exact
winget install --id Microsoft.VisualStudioCode --exact
```

## 2. Open the repository

If you already have the project at the path below, use it directly.

```powershell
Set-Location "$HOME\source\repos\walmart-data-engineering"
code .
```

If you downloaded the source ZIP, extract it first. Open the folder that contains `pyproject.toml`, then run `git init -b main` in that folder if it has no `.git` directory. Before publishing a ZIP-based checkout, configure your own Git author, run `git add .`, review `git diff --cached --stat`, and run `git commit -m "Set up the retail data engineering workspace"`. A normal clone already has this history.

On another machine, after publication, sign in to GitHub CLI and clone your private repository. Cloning restores the complete folder structure and Git history.

```powershell
winget install --id GitHub.cli --exact
# Reopen PowerShell after installing the CLI.
gh auth login --hostname github.com --git-protocol https --web
$owner = gh api user --jq .login
New-Item -ItemType Directory -Path "$HOME\source\repos" -Force | Out-Null
Set-Location "$HOME\source\repos"
gh repo clone "$owner/walmart-data-engineering"
Set-Location .\walmart-data-engineering
code .
```

## 3. Restore the locked environment

Run the setup script from the repository root. It installs a pinned copy of uv in `.tools/bootstrap` and restores the development environment in `.venv`. The first run needs internet access to fetch packages. Repeated runs preserve an existing `.env`.

```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\setup.ps1
```

If local policy prevents running PowerShell scripts, use these equivalent commands. They also show the individual steps for learning and troubleshooting.

```powershell
py -3.13 -m venv .tools\bootstrap
.\.tools\bootstrap\Scripts\python.exe -m pip install "uv==0.14.0"
$uv = ".\.tools\bootstrap\Scripts\uv.exe"
& $uv sync --locked --no-python-downloads
& $uv pip check --python .\.venv\Scripts\python.exe

if (-not (Test-Path -LiteralPath .env)) {
    Copy-Item -LiteralPath .env.example -Destination .env
}

.\.venv\Scripts\python.exe -m pytest -q tests/test_setup.py
.\.venv\Scripts\ruff.exe check tests/test_setup.py
```

[uv locked mode](https://docs.astral.sh/uv/concepts/projects/sync/) fails if the lockfile disagrees with `pyproject.toml`. Review dependency changes before regenerating the lockfile. Commit both files together.

In VS Code, press **Ctrl+Shift+P**, choose **Python: Select Interpreter** and select `.venv\Scripts\python.exe`. The recommended Python and Ruff extensions are listed in `.vscode/extensions.json`. The commands here work without activating a shell environment.

## 4. Verify the result

```powershell
.\.venv\Scripts\python.exe --version
.\.venv\Scripts\dbt.exe --version
git status --short --branch
git check-ignore -v .env .venv/pyvenv.cfg data/landing/orders.csv
```

| Check | Expected result on the initial lockfile |
| --- | --- |
| Python | 3.13.x under `.venv` |
| dbt | Core 1.12.8 and [Databricks adapter](https://pypi.org/project/dbt-databricks/) 1.13.2 |
| pytest | 8 tests pass in a Git checkout. The Git check skips in an uninitialized ZIP extraction. |
| Ruff | All checks pass |
| Git | Local settings, virtual environments and generated extracts are ignored |

The adapter currently emits Pydantic deprecation warnings during import. The version command can report newer releases and check online for updates. The smoke tests themselves make no database or cloud connections.

## 5. Publish the initial commit once

Skip the initial publication steps if you cloned this repository. For an existing checkout, confirm the destination with `git remote -v` before a normal `git push origin main`.

The [publishing script](../scripts/publish.ps1) checks the current branch and tracked history, prompts for GitHub CLI sign-in if needed, and publishes a clean local `main` to the signed-in account's private `walmart-data-engineering` repository. It verifies the remote commit hash. Run it only when you intend to push. If GitHub CLI is missing, install it with `winget install --id GitHub.cli --exact` and reopen PowerShell.

```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\publish.ps1
```

This command uses a process-only policy for a locally created script. It does not change your system defaults. Complete browser authorization if prompted, then wait for the CLI to print the repository URL and verified commit.

For a manual first publication, use the commands below instead. Skip this section when `git remote -v` already shows an origin. Use your own GitHub account, check the active login, and keep the repository private until you decide to publish the portfolio publicly. The CLI can be installed with `winget install --id GitHub.cli --exact` if neither copy is available.

```powershell
$gh = if (Test-Path .\.tools\gh\bin\gh.exe) { ".\.tools\gh\bin\gh.exe" } else { "gh" }
& $gh auth login --hostname github.com --git-protocol https --web --skip-ssh-key
& $gh api user --jq .login
git remote -v
git status --short --branch
git log -1 --oneline
git ls-files
```

Review the tracked files. Track only credential-free templates such as `.env.example`, `profiles.yml.example` and `runtime.env.example`. With a local commit and no existing origin, use [GitHub CLI repository creation](https://cli.github.com/manual/gh_repo_create) once.

```powershell
& $gh repo create walmart-data-engineering --private --source=. --remote=origin --push
& $gh repo view --json url,visibility
git rev-parse HEAD
git ls-remote origin refs/heads/main
```

The local and remote hashes should match. If a repository with this name already exists, inspect it first. Do not force-push over existing history. For later commits, configure your own project-local Git name and verified or GitHub-provided no-reply email if you have no defaults.

## 6. Prepare the optional services

- **PostgreSQL** — Choose local PostgreSQL or Neon when building the source. The local environment includes Psycopg and Faker. Keep the connection string in the ignored `.env`.
- **S3** — Boto3 is installed. Use a private bucket and an AWS profile later. Review [S3 pricing](https://aws.amazon.com/s3/pricing/) and your free usage allowance before creating resources. Step 1 has no AWS usage.
- **Databricks** — The SDK and dbt adapter are installed. Spark runs in Databricks. [Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) uses serverless compute and restricts outbound requests. Test external connectivity before relying on direct PostgreSQL or S3 access. A cloud notebook cannot reach a laptop database through `localhost`. A [managed Unity Catalog volume](https://docs.databricks.com/aws/en/volumes/volume-files) is a staging option if direct reads are restricted.
- **Airflow** — Use Linux containers later. Check [Docker Desktop requirements for Windows](https://docs.docker.com/desktop/setup/install/windows-install/) and the [Airflow Compose guide](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html) before installing. Plan for at least 4 GB of Docker memory, ideally 8 GB. Airflow stays out of the development virtual environment.

Once Windows meets the prerequisites, you can use these optional commands for the orchestration milestone.

```powershell
winget install --id Docker.DockerDesktop --exact
# Start Docker Desktop, finish setup and reopen the terminal.
docker version
docker compose version
```

**Step 1 ends here.** Leave cloud settings empty. Continue with [Step 2](step-02-postgresql.md) for local or remote PostgreSQL.
