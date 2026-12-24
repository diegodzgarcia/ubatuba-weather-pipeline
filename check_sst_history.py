"""
Refina entre setembro e dezembro de 2022 pra achar o mês exato
de início do dado real de sea_surface_temperature.
"""

import requests

LATITUDE = -23.4336
LONGITUDE = -45.0838


def check_sst_start():
    url = "https://marine-api.open-meteo.com/v1/marine"
    test_dates = [
        "2022-09-01", "2022-09-15",
        "2022-10-01", "2022-10-15",
        "2022-11-01", "2022-11-15",
        "2022-12-01",
    ]

    print("=" * 60)
    print("REFINANDO INÍCIO REAL - SEA_SURFACE_TEMPERATURE (set-dez/2022)")
    print("=" * 60)

    for d in test_dates:
        params = {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "start_date": d,
            "end_date": d,
            "hourly": "sea_surface_temperature",
        }
        response = requests.get(url, params=params, timeout=30)

        if response.status_code != 200:
            print(f"{d}: ERRO ({response.status_code})")
            continue

        data = response.json()
        valor = data["hourly"]["sea_surface_temperature"][0]

        if valor is None:
            print(f"{d}: status 200, mas valor é null")
        else:
            print(f"{d}: OK, valor real = {valor}°C")


if __name__ == "__main__":
    check_sst_start()