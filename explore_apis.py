"""
Script de exploração das fontes de dados do projeto ubatuba-weather-pipeline.

Objetivo: entender a estrutura real de resposta de cada API antes de desenhar
o schema das tabelas raw no BigQuery.

Fontes:
  1. Open-Meteo Historical Weather API (clima - ERA5, desde 1940)
  2. Open-Meteo Marine Weather API (ondas/swell - histórico mais limitado)
  3. NOAA CPC - índice ONI/RONI (ENSO) - será baixado manualmente, ver nota no final
"""

import requests
import json

# Coordenadas de Ubatuba - SP
LATITUDE = -23.4336
LONGITUDE = -45.0838


def explore_weather_archive():
    """Testa a Historical Weather API (dado atmosférico)."""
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

    print("=" * 60)
    print("WEATHER ARCHIVE API")
    print("=" * 60)
    print("Variáveis disponíveis (hourly_units):")
    print(json.dumps(data.get("hourly_units", {}), indent=2, ensure_ascii=False))
    print(f"\nQuantidade de registros horários: {len(data['hourly']['time'])}")
    print("Primeiros 3 timestamps:", data["hourly"]["time"][:3])
    print("Primeiras 3 temperaturas:", data["hourly"]["temperature_2m"][:3])
    print()
    return data


def explore_marine_archive():
    """Testa a Marine Weather API (ondas/swell) - checa até onde vai o histórico."""
    url = "https://marine-api.open-meteo.com/v1/marine"
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": "2022-01-01",   # tenta ir mais fundo no tempo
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

    print("=" * 60)
    print("MARINE WEATHER API")
    print("=" * 60)
    print(f"Status code: {response.status_code}")

    if response.status_code != 200:
        print("Resposta de erro:", response.text)
        print("-> Se der 400/erro de range, o histórico de swell não cobre essa data.")
        print("-> Ajuste start_date pra uma data mais recente e rode de novo.")
        return None

    data = response.json()
    print("Variáveis disponíveis (hourly_units):")
    print(json.dumps(data.get("hourly_units", {}), indent=2, ensure_ascii=False))
    print(f"\nQuantidade de registros horários: {len(data['hourly']['time'])}")
    print("Primeiros 3 timestamps:", data["hourly"]["time"][:3])
    print("Primeiras 3 alturas de onda (m):", data["hourly"]["wave_height"][:3])
    print()
    return data


def find_marine_history_start():
    """
    Refina a busca entre 2020 e 2022 (mês a mês) pra achar o ponto exato
    onde o dado real de swell começa a existir.
    """
    url = "https://marine-api.open-meteo.com/v1/marine"
    test_months = [
        "2020-06", "2020-09", "2020-12",
        "2021-01", "2021-03", "2021-06", "2021-09", "2021-12",
        "2022-01",
    ]

    print("=" * 60)
    print("REFINANDO INÍCIO DO HISTÓRICO DE SWELL (2020-2022)")
    print("=" * 60)

    for year_month in test_months:
        params = {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "start_date": f"{year_month}-01",
            "end_date": f"{year_month}-02",
            "hourly": "wave_height",
        }
        response = requests.get(url, params=params, timeout=30)

        if response.status_code != 200:
            print(f"{year_month}: ERRO ({response.status_code})")
            continue

        data = response.json()
        primeiro_valor = data["hourly"]["wave_height"][0]

        if primeiro_valor is None:
            print(f"{year_month}: status 200, mas valor é null")
        else:
            print(f"{year_month}: OK, valor real = {primeiro_valor} m")
    print()


if __name__ == "__main__":
    explore_weather_archive()
    explore_marine_archive()
    find_marine_history_start()

    print("=" * 60)
    print("NOTA SOBRE O ÍNDICE ENSO (ONI/RONI)")
    print("=" * 60)
    print(
        "Esse dado não vem de API - é uma tabela mensal pequena, baixada\n"
        "manualmente do site da NOAA CPC e versionada como dbt seed:\n"
        "https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/ensostuff/ONI_v5.php\n"
        "https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso/roni/\n"
    )