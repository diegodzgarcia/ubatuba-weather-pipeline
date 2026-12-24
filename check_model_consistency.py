"""
Compara valores de swell entre 'best_match' (o que já usamos no backfill)
e um modelo fixo (meteofrance_wave), em datas antes e depois de mar/2024,
pra checar se houve troca de modelo no meio da série histórica.
"""

import requests

LATITUDE = -23.4336
LONGITUDE = -45.0838

TEST_DATES = ["2022-06-01", "2023-06-01", "2024-01-01", "2024-06-01", "2025-06-01"]


def compare_models(date_str: str):
    url = "https://marine-api.open-meteo.com/v1/marine"
    results = {}

    for model in ["best_match", "meteofrance_wave"]:
        params = {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "start_date": date_str,
            "end_date": date_str,
            "hourly": "swell_wave_height",
            "models": model,
        }
        response = requests.get(url, params=params, timeout=30)
        if response.status_code != 200:
            results[model] = f"ERRO ({response.status_code})"
            continue
        data = response.json()
        valor = data["hourly"]["swell_wave_height"][0]
        results[model] = valor

    print(f"{date_str}: best_match={results['best_match']}  |  meteofrance_wave={results['meteofrance_wave']}")


if __name__ == "__main__":
    print("Comparando best_match vs meteofrance_wave ao longo do tempo:\n")
    for d in TEST_DATES:
        compare_models(d)