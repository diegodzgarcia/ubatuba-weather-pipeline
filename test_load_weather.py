"""
Teste de carga: pega uma amostra pequena da Weather Archive API e sobe
pra tabela weather_raw no BigQuery. Objetivo: validar schema e conexão
antes de escalar pro backfill histórico completo.
"""

import requests
import pandas as pd
from google.cloud import bigquery

PROJECT_ID = "ubatuba-weather-pipeline"
DATASET = "weather_raw"
TABLE = "weather_hourly"

LATITUDE = -23.4336
LONGITUDE = -45.0838


def extract_weather_sample():
    """Pega uma semana de dado real da Weather Archive API."""
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": "2024-01-01",
        "end_date": "2024-01-07",
        "hourly": [
            "temperature_2m",
            "precipitation",
            "wind_speed_10m",
            "wind_direction_10m",
            "pressure_msl",
        ],
        "timezone": "America/Sao_Paulo",
    }

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()

    # Transforma o JSON (colunas paralelas) em um DataFrame tabular
    df = pd.DataFrame(data["hourly"])
    df = df.rename(columns={"time": "timestamp"})
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df["latitude"] = LATITUDE
    df["longitude"] = LONGITUDE
    df["extracted_at"] = pd.Timestamp.now(tz="America/Sao_Paulo")

    return df


def load_to_bigquery(df):
    """Sobe o DataFrame pra tabela weather_raw.weather_hourly."""
    client = bigquery.Client(project=PROJECT_ID)
    table_id = f"{PROJECT_ID}.{DATASET}.{TABLE}"

    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_TRUNCATE",  # substitui o teste a cada rodada
    )

    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()  # espera terminar

    table = client.get_table(table_id)
    print(f"Carregado com sucesso: {table_id}")
    print(f"Total de linhas na tabela: {table.num_rows}")
    print(f"Colunas: {[field.name for field in table.schema]}")


if __name__ == "__main__":
    print("Extraindo amostra da Weather Archive API...")
    df = extract_weather_sample()
    print(f"Extraído: {len(df)} linhas, {len(df.columns)} colunas")
    print(df.head())

    print("\nSubindo pro BigQuery...")
    load_to_bigquery(df)