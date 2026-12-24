# Ubatuba Weather Pipeline

Pipeline de dados de ponta a ponta com **clima, ondas e temperatura do mar de Ubatuba (SP)**, de 1950 até hoje: extração da API Open-Meteo, carga no BigQuery, modelagem com dbt Core, orquestração com Airflow e dashboard em Power BI.

O objetivo é analisar a **sazonalidade** (temperatura, chuva, vento, ondulação, temperatura do mar), os **eventos extremos de chuva** e o possível efeito do **ENSO** (El Niño / La Niña) sobre o clima local.

## Arquitetura

```mermaid
flowchart LR
    A[Open-Meteo<br/>Weather API ERA5] --> D
    B[Open-Meteo<br/>Marine API] --> D
    C[NOAA RONI<br/>índice ENSO] --> D
    D[(BigQuery<br/>weather_raw)] --> E[dbt Core<br/>staging + marts]
    E --> F[(BigQuery<br/>weather_staging / weather_marts)]
    F --> G[Power BI]
    H[Airflow<br/>DAG diária] -. orquestra .-> D
    H -. orquestra .-> E
```

| Camada | Tecnologia | O que faz |
|---|---|---|
| Extração | Python (`requests`, `pandas`) | Carga histórica (`backfill_*.py`) e incremental (DAG) |
| Armazenamento | BigQuery (região US) | Datasets `weather_raw`, `weather_staging`, `weather_marts` |
| Transformação | dbt Core | 4 modelos de staging (views) e 6 marts (tabelas) + `dim_date` |
| Orquestração | Airflow 3 (Docker Compose) | Ingestão incremental → `dbt run` → `dbt test`, todo dia às 06h |
| Visualização | Power BI Desktop | 4 páginas de análise |

## Fontes de dados

| Fonte | Conteúdo | Período usado |
|---|---|---|
| Open-Meteo Historical Weather (ERA5) | Temperatura, chuva, vento, pressão (horário) | 1950 até hoje |
| Open-Meteo Marine | Altura, período e direção da ondulação (swell) | dez/2021 até hoje |
| Open-Meteo Marine | Temperatura da superfície do mar (SST) | dez/2022 até hoje |
| NOAA CPC, índice RONI | Fases ENSO por trimestre móvel | 1950 até hoje |

Ponto de grade: latitude -23,4336, longitude -45,0838.

## Modelagem (dbt)

```
raw  ->  staging (stg_weather, stg_marine, stg_sst, stg_enso)  ->  marts
```

| Mart | Granularidade | Uso |
|---|---|---|
| `mart_climate_seasonality` | ano / mês / estação / fase ENSO | Temperatura e chuva: sazonalidade e anomalias vs. Neutro |
| `mart_precipitation_extremes` | os 100 dias mais chuvosos | Eventos extremos de chuva e fase ENSO |
| `mart_swell_seasonality` | ano / mês | Energia da ondulação (altura² × período) e setor de direção predominante |
| `mart_sst_seasonality` | ano / mês | Temperatura do mar |
| `mart_wind_pattern` | ano / mês | Velocidade do vento e direção predominante |
| `mart_swell_episodes` | episódio | Duração e rotação de direção (técnica *gaps and islands*) |
| `dim_date` | dia | Calendário e estação do ano |

Decisões de modelagem:
- **Estações** definidas por mês calendário.
- **Direções** em 8 setores de 45° (N, NE, L, SE, S, SO, O, NO).
- **Energia da ondulação** como métrica contínua: altura² × período (sem classificações como "fraco/bom").
- **Episódio de ondulação**: horas consecutivas com altura de swell ≥ 0,86 m; episódios de menos de 4 h são marcados como ruído (`is_noise`).
- **ENSO**: classificação oficial do RONI (episódio = 5 trimestres consecutivos além do limiar), associada a cada mês.

## Orquestração (Airflow)

A DAG `ubatuba_weather_daily` (`airflow/dags/`) roda todo dia às 06h (America/Sao_Paulo):

1. `ingest_weather`, `ingest_marine`, `ingest_sst` (em paralelo): descobrem a última data com dado válido, apagam o que vier depois e recarregam até D-2. A tarefa é **idempotente**, pode rodar de novo sem duplicar dados.
2. `dbt_run`: reconstrói staging e marts.
3. `dbt_test`: valida os modelos.

O Airflow roda em contêiner (`airflow/docker-compose.yml`, modo `standalone`) e o dbt fica num ambiente virtual separado dentro da imagem.

## Dashboard (Power BI)

| Página | Conteúdo |
|---|---|
| 1. Histórico climático e sazonalidade | Temperatura média/máxima/mínima por mês, anomalia por fase ENSO, mapa de calor ano × mês, tendência anual |
| 2. Precipitação e ENSO | Chuva média por mês, anomalia (%) vs. Neutro, mapa de calor, total anual |
| 3. Extremos de chuva | Top 10 dias mais chuvosos, comparação entre a fração dos 100 maiores dias e a fração do tempo em cada fase ENSO, extremos por mês e por década |
| 4. Ondulação, vento e temperatura do mar | Energia da ondulação por mês, direção da ondulação e do vento por estação, SST por mês, duração média dos episódios de ondulação |

> Capturas de tela: `docs/` (adicionar).

## Principais observações

- **Chuva extrema**: a maior parte dos 100 maiores dias do período se concentra de dezembro a abril; julho e agosto não têm nenhum. O maior valor modelado foi de 392 mm em 24 h (22/12/2020).
- **ENSO e chuva extrema**: a fração dos 100 maiores dias em cada fase (El Niño, La Niña, Neutro) fica muito próxima da fração do tempo que cada fase ocupa. Não há sinal claro de ENSO nesses extremos, o que combina com a literatura sobre o litoral sudeste, que descreve um sinal fraco e inconsistente.
- **Ondulação**: a energia média é maior em maio e em setembro e menor em fevereiro; os episódios mais longos ocorrem no fim do inverno e na primavera (média de cerca de 87 h em setembro contra cerca de 24 h em fevereiro).
- **Temperatura do mar**: varia em média de cerca de 22 °C (inverno) a cerca de 29 °C (verão).
- **Vento**: a velocidade média sobe de fevereiro até um pico em setembro; o vento de leste é o setor predominante em todas as estações.

## Limitações

- **O ERA5 é uma reanálise modelada** (grade de ~31 km), não medição de estação. Ela suaviza a chuva orográfica da Serra do Mar e tende a subestimar picos; os valores extremos devem ser lidos como "o que o modelo representa".
- **Dia em UTC**: o acumulado diário de chuva usa o dia do timestamp armazenado, o que pode dividir um evento que cruza a meia-noite.
- **Janelas de dados diferentes**: ondulação (desde dez/2021) e SST (desde dez/2022) têm poucos anos por fase ENSO. O cruzamento com ENSO nessas séries é exploratório.
- **A análise ENSO é descritiva**, sem teste estatístico. Os gráficos de anomalia mensal têm poucas observações por mês e fase.
- **Ano corrente incompleto**: os gráficos anuais filtram anos com menos de 12 meses de dados.
- **Direção predominante** guarda apenas o setor mais frequente do mês, não a distribuição completa.
- O limiar de 0,86 m para os episódios de ondulação é uma escolha de projeto.
- O Airflow em modo `standalone` com SQLite serve a uso local; em produção seria preciso Postgres e outro executor.

## Como executar

Pré-requisitos: Python 3.11+, Docker Desktop, conta no Google Cloud com BigQuery e uma *service account* com permissão de leitura e escrita.

```bash
# 1. Ambiente Python e dbt
python -m venv venv
venv\Scripts\activate            # Windows
pip install dbt-bigquery pandas requests google-cloud-bigquery pyarrow

# 2. Credenciais (não versionadas)
# Salve a chave da service account na raiz do projeto como
# ubatuba-weather-pipeline-<id>.json e configure ~/.dbt/profiles.yml
# (perfil `ubatuba_weather`, keyfile apontando para ela)

# 3. Carga histórica
python backfill_weather.py
python backfill_marine.py
python backfill_sst.py
# ENSO: ver fetch_enso_seed.py e enso_index.csv

# 4. Modelos
cd ubatuba_weather
dbt run
dbt test

# 5. Airflow
cd ../airflow
docker compose up --build        # http://localhost:8080
```

O arquivo `ubatuba_weather.pbix` abre no Power BI Desktop e se conecta ao dataset `weather_marts`.

## Estrutura do repositório

```
.
├── airflow/                 # Dockerfile, docker-compose e DAG
├── ubatuba_weather/         # projeto dbt (models, macros, tests)
├── backfill_*.py            # cargas históricas
├── fetch_enso_seed.py       # download do índice RONI
├── enso_index.csv           # semente do ENSO
├── ubatuba_weather.pbix     # dashboard
└── README.md
```
