"""
Backfill completo de temperatura da água (sea_surface_temperature) pra Ubatuba.
Período: dez/2022 (início real confirmado) até hoje.
Estratégia: um request por bloco anual, com append no BigQuery e retry
automático em caso de erro transitório (ex: 502).
"""

import time
from datetime import date, timedelta

import requests
import pandas as pd
from google.cloud import bigquery

PROJECT_ID = "ubatuba-weather-pipeline"
DATASET = "weather_raw"
TABLE = "sst_hourly"

LATITUDE = -23.4336
LONGITUDE = -45.0838


def build_year_blocks(start_date: date, end_date: date):
    blocks = []
    year = start_date.year
    while year <= end_date.year:
        block_start = date(year, 1, 1) if year > start_date.year else start_date
        block_end = date(year, 12, 31) if year < end_date.year else end_date
        blocks.append((block_start, block_end))
        year += 1
    return blocks


def extract_sst_block(start: date, end: date) -> pd.DataFrame:
    url = "https://marine-api.open-meteo.com/v1/marine"
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": "sea_surface_temperature",
        "timezone": "America/Sao_Paulo",
    }

    for attempt in range(1, 4):
        response = requests.get(url, params=params, timeout=60)
        if response.status_code == 200:
            break
        print(f"  Tentativa {attempt} falhou ({response.status_code}), aguardando...")
        time.sleep(5 * attempt)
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
    client = bigquery.Client(project=PROJECT_ID)
    table_id = f"{PROJECT_ID}.{DATASET}.{TABLE}"
    job_config = bigquery.LoadJobConfig(write_disposition=write_disposition)
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()


def run_backfill():
    start_date = date(2022, 12, 1)
    end_date = date.today() - timedelta(days=2)

    blocks = build_year_blocks(start_date, end_date)
    print(f"Backfill de SST: {start_date} até {end_date} ({len(blocks)} blocos anuais)\n")

    for i, (block_start, block_end) in enumerate(blocks):
        print(f"[{i + 1}/{len(blocks)}] Extraindo {block_start} até {block_end}...")

        df = extract_sst_block(block_start, block_end)
        print(f"  -> {len(df)} linhas extraídas")

        write_disposition = "WRITE_TRUNCATE" if i == 0 else "WRITE_APPEND"
        load_block_to_bigquery(df, write_disposition)
        print(f"  -> carregado no BigQuery ({write_disposition})\n")

        time.sleep(1)

    print("Backfill de SST concluído.")


if __name__ == "__main__":
    run_backfill()