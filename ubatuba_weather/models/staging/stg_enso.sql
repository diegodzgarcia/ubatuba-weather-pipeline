-- models/staging/stg_enso.sql

select
    year,
    month,
    season as enso_season_code,  -- renomeado pra não confundir com "season" (estação do ano) do dim_date
    roni,
    enso_phase

from {{ source('weather_raw', 'enso_index') }}