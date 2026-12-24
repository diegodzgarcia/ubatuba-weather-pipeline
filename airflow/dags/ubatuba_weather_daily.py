"""
DAG diária do pipeline de clima e mar de Ubatuba.

Fluxo:
  ingestão incremental (weather, marine, sst em paralelo) -> dbt run -> dbt test

A ingestão é idempotente: descobre a última data com dado válido na tabela raw,
apaga o que vier depois (inclusive linhas vazias de dias recentes) e recarrega
a partir do dia seguinte até D-2, a mesma margem de segurança usada no backfill.
"""
from __future__ import annotations

import logging
import time
from datetime import date, timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task

log = logging.getLogger(__name__)

PROJECT_ID = "ubatuba-weather-pipeline"
DATASET = "weather_raw"
LATITUDE = -23.4336
LONGITUDE = -45.0838

SOURCES = {
    "weather": {
        "table": "weather_hourly",
        "url": "https://archive-api.open-meteo.com/v1/archive",
        "hourly": [
            "temperature_2m",
            "precipitation",
            "wind_speed_10m",
            "wind_direction_10m",
            "pressure_msl",
        ],
        "main_column": "temperature_2m",
    },
    "marine": {
        "table": "marine_hourly",
        "url": "https://marine-api.open-meteo.com/v1/marine",
        "hourly": [
            "wave_height",
            "wave_direction",
            "wave_period",
            "swell_wave_height",
            "swell_wave_direction",
            "swell_wave_period",
        ],
        "main_column": "swell_wave_height",
    },
    "sst": {
        "table": "sst_hourly",
        "url": "https://marine-api.open-meteo.com/v1/marine",
        "hourly": ["sea_surface_temperature"],
        "main_column": "sea_surface_temperature",
    },
}

DBT_ENV = {
    "DBT_TARGET_PATH": "/tmp/dbt_target",
    "DBT_LOG_PATH": "/tmp/dbt_logs",
}
DBT_CMD = (
    "/home/airflow/dbt_venv/bin/dbt {cmd} "
    "--project-dir /opt/airflow/dbt_project "
    "--profiles-dir /opt/airflow/dbt_profiles"
)


def _fetch(url: str, hourly: list[str], start: date, end: date):
    import pandas as pd
    import requests

    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": hourly,
        "timezone": "America/Sao_Paulo",
    }
    response = None
    for attempt in range(1, 4):
        response = requests.get(url, params=params, timeout=60)
        if response.status_code == 200:
            break
        log.warning("Tentativa %s falhou (%s), aguardando...", attempt, response.status_code)
        time.sleep(5 * attempt)
    response.raise_for_status()

    df = pd.DataFrame(response.json()["hourly"])
    df = df.rename(columns={"time": "timestamp"})
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df["latitude"] = LATITUDE
    df["longitude"] = LONGITUDE
    df["extracted_at"] = pd.Timestamp.now(tz="America/Sao_Paulo")
    return df


@task
def ingest(source: str) -> str:
    from google.cloud import bigquery

    cfg = SOURCES[source]
    client = bigquery.Client(project=PROJECT_ID)
    table_id = f"{PROJECT_ID}.{DATASET}.{cfg['table']}"

    row = list(
        client.query(
            f"select max(date(timestamp)) as last_day from `{table_id}` "
            f"where {cfg['main_column']} is not null"
        ).result()
    )[0]
    last_day = row["last_day"]
    start = last_day + timedelta(days=1)
    end = date.today() - timedelta(days=2)

    if start > end:
        msg = f"{source}: já atualizado até {last_day}, nada a carregar."
        log.info(msg)
        return msg

    log.info("%s: carregando de %s até %s", source, start, end)

    df = _fetch(cfg["url"], cfg["hourly"], start, end)

    # Idempotência: remove qualquer linha a partir da data inicial antes de recarregar
    client.query(
        f"delete from `{table_id}` where date(timestamp) >= DATE('{start.isoformat()}')"
    ).result()

    job = client.load_table_from_dataframe(
        df, table_id, job_config=bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")
    )
    job.result()

    msg = f"{source}: {len(df)} linhas carregadas ({start} até {end})."
    log.info(msg)
    return msg


with DAG(
    dag_id="ubatuba_weather_daily",
    description="Ingestão incremental (Open-Meteo) -> BigQuery -> dbt run/test",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["ubatuba", "open-meteo", "dbt"],
) as dag:

    ingest_tasks = [
        ingest.override(task_id=f"ingest_{name}")(name) for name in SOURCES
    ]

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=DBT_CMD.format(cmd="run"),
        env=DBT_ENV,
        append_env=True,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=DBT_CMD.format(cmd="test"),
        env=DBT_ENV,
        append_env=True,
    )

    ingest_tasks >> dbt_run >> dbt_test
