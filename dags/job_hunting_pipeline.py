"""
Job Hunting Pipeline DAG

Topology:
  scrape_topdev ─┐
                 ├─→ dbt_run → dbt_test → telegram_notify
  scrape_itviec ─┘

All tasks run inside /opt/venv-pipeline (isolated from Airflow's Python env)
so the project can use SQLAlchemy 2.x while Airflow keeps its pinned 1.4.x.

Schedule: 08:00, 14:00, 20:00 UTC daily.
"""

from datetime import timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

VENV = "/opt/venv-pipeline/bin"
PROJECT_DIR = "/opt/airflow/project"
DBT_DIR = f"{PROJECT_DIR}/transform"

default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": False,
}

with DAG(
    dag_id="job_hunting_pipeline",
    description="Scrape TopDev + ITviec → dbt transform → Telegram notify",
    schedule_interval="0 8,14,20 * * *",
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["job_hunting", "scraper", "dbt"],
) as dag:

    scrape_topdev = BashOperator(
        task_id="scrape_topdev",
        bash_command=f"cd {PROJECT_DIR} && {VENV}/python -m scraper.topdev",
    )

    scrape_itviec = BashOperator(
        task_id="scrape_itviec",
        bash_command=f"cd {PROJECT_DIR} && {VENV}/python -m scraper.itviec",
    )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"cd {DBT_DIR} && {VENV}/dbt deps --profiles-dir {DBT_DIR}",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_DIR} && {VENV}/dbt run"
            f" --profiles-dir {DBT_DIR} --project-dir {DBT_DIR}"
            f" --target-path /tmp/dbt_target"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_DIR} && {VENV}/dbt test"
            f" --profiles-dir {DBT_DIR} --project-dir {DBT_DIR}"
            f" --target-path /tmp/dbt_target"
        ),
    )

    telegram_notify = BashOperator(
        task_id="telegram_notify",
        bash_command=f"cd {PROJECT_DIR} && {VENV}/python -m notifier.telegram_bot",
    )

    [scrape_topdev, scrape_itviec] >> dbt_deps >> dbt_run >> dbt_test >> telegram_notify
