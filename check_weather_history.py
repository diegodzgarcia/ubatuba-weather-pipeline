"""
Testa a partir de que ano a Historical Weather API tem dado real
(não null) pra Ubatuba, focando na faixa 1940-1960.
"""

import requests

LATITUDE = -23.4336
LONGITUDE = -45.0838


def check_weather_history_start():
    url = "https://archive-api.open-meteo.com/v1/archive"
    test_years = [1940, 1945, 1948, 1950, 1952, 1955, 1960]

    print("=" * 60)
    print("CHECANDO INÍCIO DO HISTÓRICO DE CLIMA (1940-1960)")
    print("=" * 60)

    for year in test_years:
        params = {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "start_date": f"{year}-01-01",
            "end_date": f"{year}-01-02",
            "hourly": "temperature_2m",
        }
        response = requests.get(url, params=params, timeout=30)

        if response.status_code != 200:
            print(f"{year}: ERRO ({response.status_code})")
            continue

        data = response.json()
        valor = data["hourly"]["temperature_2m"][0]

        if valor is None:
            print(f"{year}: status 200, mas valor é null (sem dado real)")
        else:
            print(f"{year}: OK, valor real = {valor}°C")


if __name__ == "__main__":
    check_weather_history_start()