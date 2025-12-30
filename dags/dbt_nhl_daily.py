# dbt_nhl_daily.py
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

# Directory where the DAG file lives:
DAGS_DIR = Path(__file__).resolve().parent

# Grab the profiles directory:
PROFILES_DIR = DAGS_DIR / "profiles"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
}

with DAG(
    dag_id="dbt_nhl_daily",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args=default_args,
) as dag:

    common_kwargs = dict(
        image="ghcr.io/malvore/dbt-nhl:latest",
        force_pull=True,
        api_version="auto",
        docker_url="unix:///var/run/docker.sock",
        auto_remove=True,
        network_mode="host",
        tty=False,
        # Use Docker Mounts for explicit bind mounts
        mounts=[
            Mount(
                source=str(PROFILES_DIR),      # host path
                target="/app/profiles",        # container path
                type="bind",
                read_only=False,
            )
        ],
    )

    dbt_run_goalies = DockerOperator(
        task_id="dbt_run_goalies",
        command="run -s stg_goalies stg_goalie_season_totals fct_goalie_season_totals",
        **common_kwargs,
    )

    dbt_run_skaters = DockerOperator(
        task_id="dbt_run_skaters",
        command="run -s stg_skaters stg_skater_season_totals fct_skater_season_totals",
        **common_kwargs,
    )

    dbt_test_facts = DockerOperator(
        task_id="dbt_test_facts",
        command="test -s fct_goalie_season_totals fct_skater_season_totals",
        **common_kwargs,
    )

    dbt_source_freshness = DockerOperator(
        task_id="dbt_source_freshness",
        command="source freshness --select source:tap_nhl.*",
        **common_kwargs,
    )
    # Run dbt tasks sequentially on a single-node VM
    dbt_run_goalies >> dbt_run_skaters >> dbt_test_facts >> dbt_source_freshness
