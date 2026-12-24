"""
Backfill completo de dados climáticos (Historical Weather API / ERA5) pra Ubatuba.
Período: 1950 (confirmado com dado real) até hoje.
Estratégia: um request por bloco anual, com append no BigQuery.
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


def build_year_blocks(start_date: date, end_date: date):
    """Divide o período total em blocos por ano (start, end) de cada bloco."""
    blocks = []
    year = start_date.year
    while year <= end_date.year:
        block_start = date(year, 1, 1) if year > start_date.year else start_date
        block_end = date(year, 12, 31) if year < end_date.year else end_date
        blocks.append((block_start, block_end))
        year += 1
    return blocks


def extract_weather_block(start: date, end: date) -> pd.DataFrame:
    """Extrai um bloco de dados climáticos da Historical Weather API."""
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": HOURLY_VARS,
        "timezone": "America/Sao_Paulo",
    }

    response = requests.get(url, params=params, timeout=60)
    response.raise_for_status()
    data = response.json()

    df = pd.DataFrame(data["hourly"])
    df = df.rename(columns={"time": "timestamp"})
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df["latitude"] = LATITUDE
    df["longitude"] = LONGITUDE
    df["extracted_at"] = pd.Timestamp.now(tz="America/Sao_Paulo")

    return df


def load_block_to_bigquery(df: pd.DataFrame, write_disposition: str):
    """Sobe um bloco pra tabela weather_hourly."""
    client = bigquery.Client(project=PROJECT_ID)
    table_id = f"{PROJECT_ID}.{DATASET}.{TABLE}"

    job_config = bigquery.LoadJobConfig(write_disposition=write_disposition)
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()


def run_backfill():
    start_date = date(1950, 1, 1)
    end_date = date.today() - timedelta(days=2)  # margem de segurança, evita dado muito recente/incompleto

    blocks = build_year_blocks(start_date, end_date)
    print(f"Backfill de clima: {start_date} até {end_date} ({len(blocks)} blocos anuais)\n")

    for i, (block_start, block_end) in enumerate(blocks):
        print(f"[{i + 1}/{len(blocks)}] Extraindo {block_start} até {block_end}...")

        df = extract_weather_block(block_start, block_end)
        print(f"  -> {len(df)} linhas extraídas")

        # Primeiro bloco: WRITE_TRUNCATE (garante tabela limpa, sem duplicar em re-execuções)
        # Blocos seguintes: WRITE_APPEND
        write_disposition = "WRITE_TRUNCATE" if i == 0 else "WRITE_APPEND"
        load_block_to_bigquery(df, write_disposition)
        print(f"  -> carregado no BigQuery ({write_disposition})\n")

        time.sleep(1)  # respeita a API, evita rate limit

    print("Backfill de clima concluído.")


if __name__ == "__main__":
    run_backfill()