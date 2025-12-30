from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

import os

with DAG(
    dag_id="tap_nhl_daily",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
) as dag:

    run_tap_nhl = DockerOperator(
        task_id="run_tap_nhl",
        image="ghcr.io/malvore/tap-nhl:latest",
        force_pull=True,
        api_version="auto",
        docker_url="unix:///var/run/docker.sock",
        auto_remove=True,             # like --rm
        network_mode="host",          # like --network host
        tty=False,

        environment={
            "TARGET_POSTGRES_HOST": os.environ["TARGET_POSTGRES_HOST"],
            "TARGET_POSTGRES_PORT": os.environ["TARGET_POSTGRES_PORT"],
            "TARGET_POSTGRES_USER": os.environ["TARGET_POSTGRES_USER"],
            "TARGET_POSTGRES_PASSWORD": os.environ["TARGET_POSTGRES_PASSWORD"],
            "TARGET_POSTGRES_DATABASE": os.environ["TARGET_POSTGRES_DATABASE"],
            "MELTANO_DATABASE_URI": os.environ["MELTANO_DATABASE_URI"]
        },

        # If your container’s CMD already runs the full tap+target pipeline,
        # leave section below empty. If you normally append a command after the image,
        # put that here, e.g.:
        # command="meltano run tap-nhl target-postgres",
    )
