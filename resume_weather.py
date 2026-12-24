"""
Completa o backfill de clima que parou no bloco de 2025 por erro 502.
Roda só o que falta: 2025 até hoje.
"""

import time
from datetime import date, timedelta

import requests
import pandas as pd
from google.cloud import bigquery

PROJECT_ID = "ubatuba-weather-pipeline"
DATASET = "weather_raw"
TABLE = "weather_hourly"

LATITUDE = -23.4336
LONGITUDE = -45.0838

HOURLY_VARS = [
    "temperature_2m",
    "precipitation",
    "wind_speed_10m",
    "wind_direction_10m",
    "pressure_msl",
]


def extract_weather_block(start: date, end: date) -> pd.DataFrame:
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": HOURLY_VARS,
        "timezone": "America/Sao_Paulo",
    }

    for attempt in range(1, 4):  # até 3 tentativas
        response = requests.get(url, params=params, timeout=60)
        if response.status_code == 200:
            break
        print(f"  Tentativa {attempt} falhou ({response.status_code}), aguardando e tentando de novo...")
        time.sleep(5 * attempt)  # espera crescente: 5s, 10s, 15s
    response.raise_for_status()

    data = response.json()
    df = pd.DataFrame(data["hourly"])
    df = df.rename(columns={"time": "timestamp"})
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df["latitude"] = LATITUDE
    df["longitude"] = LONGITUDE
    df["extracted_at"] = pd.Timestamp.now(tz="America/Sao_Paulo")
    return df


def load_block_to_bigquery(df: pd.DataFrame):
    client = bigquery.Client(project=PROJECT_ID)
    table_id = f"{PROJECT_ID}.{DATASET}.{TABLE}"
    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()


def run_resume():
    blocks = [
        (date(2025, 1, 1), date(2025, 12, 31)),
        (date(2026, 1, 1), date.today() - timedelta(days=2)),
    ]

    for i, (block_start, block_end) in enumerate(blocks):
        print(f"[{i + 1}/{len(blocks)}] Extraindo {block_start} até {block_end}...")
        df = extract_weather_block(block_start, block_end)
        print(f"  -> {len(df)} linhas extraídas")
        load_block_to_bigquery(df)
        print(f"  -> carregado no BigQuery (WRITE_APPEND)\n")
        time.sleep(1)

    print("Backfill de clima concluído (retomado com sucesso).")


if __name__ == "__main__":
    run_resume()