FROM apache/airflow:3.2.1

USER airflow

# Dependências usadas pelas tarefas de ingestão (a imagem já traz pandas e o provider do Google)
RUN pip install --no-cache-dir pyarrow requests

# dbt em um venv separado, para não conflitar com as dependências do Airflow
RUN python -m venv /home/airflow/dbt_venv \
    && /home/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-bigquery==1.12.1"

# Pasta do banco SQLite do Airflow (montada como volume nomeado)
RUN mkdir -p /opt/airflow/db
