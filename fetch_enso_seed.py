"""
Baixa o índice RONI (índice ENSO oficial da NOAA desde fev/2026) e gera
um CSV pronto pra usar como dbt seed, com classificação de fase seguindo
o critério oficial da NOAA: episódio de El Niño/La Niña só é reconhecido
quando o valor se mantém acima/abaixo do limiar de ±0.5°C por pelo menos
5 estações consecutivas sobrepostas.
"""

import requests
import pandas as pd

RONI_URL = "https://www.cpc.ncep.noaa.gov/data/indices/RONI.ascii.txt"

# Mapeia cada "estação" de 3 meses sobrepostos pro seu mês central
SEASON_TO_MONTH = {
    "DJF": 1, "JFM": 2, "FMA": 3, "MAM": 4,
    "AMJ": 5, "MJJ": 6, "JJA": 7, "JAS": 8,
    "ASO": 9, "SON": 10, "OND": 11, "NDJ": 12,
}

THRESHOLD = 0.5
MIN_CONSECUTIVE = 5


def fetch_roni_raw() -> pd.DataFrame:
    """Baixa e parseia o arquivo bruto da NOAA, em ordem cronológica."""
    response = requests.get(RONI_URL, timeout=30)
    response.raise_for_status()

    lines = response.text.strip().split("\n")[1:]  # pula o header
    rows = []
    for line in lines:
        parts = line.split()
        if len(parts) != 3:
            continue
        season, year, roni = parts[0], int(parts[1]), float(parts[2])
        rows.append({
            "year": year,
            "month": SEASON_TO_MONTH[season],
            "season": season,
            "roni": roni,
        })

    return pd.DataFrame(rows)


def classify_official_episodes(df: pd.DataFrame) -> pd.DataFrame:
    """
    Aplica a regra oficial da NOAA: uma sequência de >=5 estações
    consecutivas com valor >=0.5 vira 'El Nino'; >=5 consecutivas
    <=-0.5 vira 'La Nina'. O resto é 'Neutro'.
    """
    df = df.reset_index(drop=True)
    phase = ["Neutro"] * len(df)

    above = df["roni"] >= THRESHOLD
    below = df["roni"] <= -THRESHOLD

    def mark_runs(mask, label):
        run_start = None
        for i in range(len(mask) + 1):
            is_true = mask[i] if i < len(mask) else False
            if is_true and run_start is None:
                run_start = i
            elif not is_true and run_start is not None:
                run_length = i - run_start
                if run_length >= MIN_CONSECUTIVE:
                    for j in range(run_start, i):
                        phase[j] = label
                run_start = None

    mark_runs(above.tolist(), "El Nino")
    mark_runs(below.tolist(), "La Nina")

    df["enso_phase"] = phase
    return df


if __name__ == "__main__":
    df = fetch_roni_raw()
    df = classify_official_episodes(df)

    print(f"Total de registros: {len(df)}")
    print(df["enso_phase"].value_counts())
    print()
    print(df.tail(15))

    df.to_csv("enso_index.csv", index=False)
    print("\nSalvo em enso_index.csv")