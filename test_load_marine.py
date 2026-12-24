"""
Teste de carga: pega uma amostra pequena da Marine Weather API (ondas/swell)
e sobe pra tabela weather_raw.marine_hourly no BigQuery.
"""

import requests
import pandas as pd
from google.cloud import bigquery

PROJECT_ID = "ubatuba-weather-pipeline"
DATASET = "weather_raw"
TABLE = "marine_hourly"

LATITUDE = -23.4336
LONGITUDE = -45.0838


def extract_marine_sample():
    """Pega uma semana de dado real da Marine Weather API."""
    url = "https://marine-api.open-meteo.com/v1/marine"
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": "2022-01-01",
        "end_date": "2022-01-07",
        "hourly": [
            "wave_height",
            "wave_direction",
            "wave_period",
            "swell_wave_height",
            "swell_wave_direction",
            "swell_wave_period",
        ],
        "timezone": "America/Sao_Paulo",
    }

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()

    df = pd.DataFrame(data["hourly"])
    df = df.rename(columns={"time": "timestamp"})
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df["latitude"] = LATITUDE
    df["longitude"] = LONGITUDE
    df["extracted_at"] = pd.Timestamp.now(tz="America/Sao_Paulo")

    return df


def load_to_bigquery(df):
    """Sobe o DataFrame pra tabela weather_raw.marine_hourly."""
    client = bigquery.Client(project=PROJECT_ID)
    table_id = f"{PROJECT_ID}.{DATASET}.{TABLE}"

    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_TRUNCATE",  # substitui o teste a cada rodada
    )

    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()

    table = client.get_table(table_id)
    print(f"Carregado com sucesso: {table_id}")
    print(f"Total de linhas na tabela: {table.num_rows}")
    print(f"Colunas: {[field.name for field in table.schema]}")


if __name__ == "__main__":
    print("Extraindo amostra da Marine Weather API...")
    df = extract_marine_sample()
    print(f"Extraído: {len(df)} linhas, {len(df.columns)} colunas")
    print(df.head())

    print("\nSubindo pro BigQuery...")
    load_to_bigquery(df)