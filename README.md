# airflow-nhl

Apache Airflow DAGs that orchestrate an NHL data pipeline using containerized
extract/load and transform workloads.

This repository focuses on **orchestration only**. Implementation details live in
companion projects:
- `tap-nhl` — NHL data extraction and loading
- `dbt-nhl` — dbt models, tests, and freshness checks

## DAGs

- **`tap_nhl_daily`**
  - Runs the `tap-nhl` container once per day
  - Ingests NHL data into Postgres via Singer/Meltano
  - Uses environment variables for all runtime configuration

- **`dbt_nhl_daily`**
  - Runs the `dbt-nhl` container once per day
  - Builds staging and fact models
  - Executes dbt tests and source freshness checks

Both DAGs limit concurrency (`max_active_runs=1`) to avoid overlapping runs.

## Repository layout

- `dags/` — Airflow DAG definitions
- `dags/profiles/` — dbt profiles mounted into the dbt container at runtime
- `webserver_config.py` — Airflow webserver configuration (no secrets)
- `.gitignore` — excludes runtime state and local configuration

## Runtime configuration

Secrets and environment-specific configuration are **not committed**.

`tap_nhl_daily` expects the following environment variables to be present on the
Airflow host:

- `TARGET_POSTGRES_HOST`
- `TARGET_POSTGRES_PORT`
- `TARGET_POSTGRES_USER`
- `TARGET_POSTGRES_PASSWORD`
- `TARGET_POSTGRES_DATABASE`
- `MELTANO_DATABASE_URI`

dbt profiles are provided via a bind mount rather than committed to source control.

## Container execution model

All tasks use Airflow’s `DockerOperator` and run containers via the local Docker
socket on the Airflow host.

Images are pulled from GitHub Container Registry:

- `ghcr.io/malvore/tap-nhl`
- `ghcr.io/malvore/dbt-nhl`

> Note: These images are stored in a **private** registry. This mirrors typical
> production setups; the DAGs are not intended to be run by cloning this repo
> without registry credentials.

## Notes

- Containers are force-pulled on each run to ensure the latest promoted image is used.
- dbt profiles are mounted using Docker `Mount` (bind mount) rather than legacy volumes.
- The Airflow instance runs on a single VM; networking and execution choices reflect
  that deployment model.

