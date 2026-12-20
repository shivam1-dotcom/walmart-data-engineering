"""Manual retail DAGs. Never read credentials, networks or databases while parsing."""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT = "/opt/airflow/retail"
PYTHON = f"{PROJECT}/.venv/bin/python"
RUN_CONTEXT = {
    "WALMART_RUN_ID": "{{ dag.dag_id }}|{{ run_id }}",
    "WALMART_TRY_NUMBER": "{{ ti.try_number }}",
}


def retail_dag(target: str) -> DAG:
    cloud = target == "databricks"
    with DAG(
        dag_id=f"walmart_{target}",
        description=(
            "Run a Databricks Bronze job and dbt on the SQL warehouse."
            if cloud
            else "Replay an existing local Delta snapshot through dbt."
        ),
        start_date=datetime(2025, 1, 1, tzinfo=UTC),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        dagrun_timeout=timedelta(hours=3),
        tags=["retail", "walmart", target],
        default_args={
            "owner": "data-engineering",
            "retries": 2,
            "retry_delay": timedelta(minutes=2),
            "retry_exponential_backoff": True,
            "max_retry_delay": timedelta(minutes=10),
            "execution_timeout": timedelta(minutes=30),
        },
    ) as dag:
        bronze = BashOperator(
            task_id="trigger_databricks" if cloud else "load_local_delta",
            cwd=PROJECT,
            bash_command=(
                f"exec {PYTHON} -m scripts.trigger_bronze"
                if cloud
                else f"exec {PYTHON} -m scripts.warehouse local --step load"
            ),
            execution_timeout=timedelta(minutes=45),
            env=RUN_CONTEXT.copy(),
            append_env=True,
            do_xcom_push=False,
            skip_on_exit_code=None,
        )

        def dbt(step: str) -> BashOperator:
            return BashOperator(
                task_id=f"dbt_{step}",
                bash_command=f"exec {PYTHON} -m scripts.warehouse {target} --step {step}",
                cwd=PROJECT,
                do_xcom_push=False,
                skip_on_exit_code=None,
            )

        bronze >> dbt("snapshot") >> dbt("run") >> dbt("test")
    return dag


walmart_databricks = retail_dag("databricks")
walmart_local = retail_dag("local")
