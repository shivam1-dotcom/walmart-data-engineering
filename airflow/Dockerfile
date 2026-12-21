# syntax=docker/dockerfile:1
FROM ghcr.io/astral-sh/uv:0.14.0@sha256:63f073253f2826c7776cfd6072c08003422c4ada0ed87c7edc734ad2358f2c7f AS uv
FROM apache/airflow:3.4.1-python3.13@sha256:027275fd9c9e4a646b4a91e1b2a0cf4cf3bf04b3c6a7f22e7894f1d04ede55f7

COPY --from=uv /uv /usr/local/bin/uv
USER airflow
RUN mkdir -p /opt/airflow/retail
WORKDIR /opt/airflow/retail
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 UV_PYTHON_DOWNLOADS=never UV_NO_CACHE=1 DBT_SEND_ANONYMOUS_USAGE_STATS=false
COPY --chown=airflow:root pyproject.toml uv.lock .python-version ./
# Keep dbt and the Databricks SDK out of Airflow's Python environment.
RUN uv sync --locked --no-dev --group warehouse --no-install-project \
    && uv pip check --python .venv/bin/python \
    && python -c "import psycopg; from airflow.providers.standard.operators.bash import BashOperator"

COPY --chown=airflow:root databricks_notebooks/ ./databricks_notebooks/
COPY --chown=airflow:root data/lookups/ ./data/lookups/
COPY --chown=airflow:root dbt_walmart/ ./dbt_walmart/
COPY --chown=airflow:root scripts/ ./scripts/
RUN cp dbt_walmart/profiles.yml.example dbt_walmart/profiles.yml \
    && mkdir -p .local/bronze dbt_walmart/target \
    && .venv/bin/python -c "from dbt.adapters.databricks import Plugin; import duckdb, deltalake"

WORKDIR /opt/airflow
COPY --chown=airflow:root airflow/dags/ ./dags/
COPY --chown=airflow:root airflow/tests/ ./tests/
RUN python -m unittest discover -s /opt/airflow/tests -q \
    && cd /opt/airflow/retail \
    && .venv/bin/python -c "from scripts import warehouse, trigger_bronze; warehouse.profile_dir()"
