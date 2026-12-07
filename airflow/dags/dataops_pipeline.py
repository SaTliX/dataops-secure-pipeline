"""Airflow DAG: security scan, load, dbt, quality report and quality gate.

The security scan runs first: a project that contains a secret stops before
any data is read. Pipeline code runs in its own virtual environment
(/opt/pipeline-venv, see airflow/Dockerfile) so dbt and the Azure SDK never
conflict with Airflow's own dependencies.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_DIR = "/opt/airflow/project"
VENV = "/opt/pipeline-venv/bin"
DBT_ARGS = f"--project-dir {PROJECT_DIR}/dbt --profiles-dir {PROJECT_DIR}/dbt"
ENV = {
    "DATAOPS_DB": f"{PROJECT_DIR}/database/dataops.db",
    "DATAOPS_DB_DIR": f"{PROJECT_DIR}/database",
    "DBT_TARGET_PATH": "/opt/airflow/dbt/target",  # build artefacts stay inside the container
    "DBT_LOG_PATH": "/opt/airflow/dbt/logs",
}


def task(task_id: str, command: str) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PROJECT_DIR} && {command}",
        env=ENV,
        append_env=True,  # keeps AZURE_STORAGE_CONNECTION_STRING from the container environment
    )


with DAG(
    dag_id="dataops_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["dataops", "dbt", "security"],
) as dag:
    security_scan = task("security_scan", f"{VENV}/python -m pipeline.secrets_scan")
    load_raw = task("load_raw_to_staging", f"{VENV}/python -m pipeline.load")
    dbt_run = task("dbt_run", f"{VENV}/dbt run {DBT_ARGS}")
    dbt_test = task("dbt_test", f"{VENV}/dbt test {DBT_ARGS}")
    quality_report = task("quality_report", f"{VENV}/python -m pipeline.quality report")
    quality_gate = task("quality_gate", f"{VENV}/python -m pipeline.quality gate")

    security_scan >> load_raw >> dbt_run >> dbt_test >> quality_report >> quality_gate
