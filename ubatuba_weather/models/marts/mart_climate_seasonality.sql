-- models/marts/mart_climate_seasonality.sql

with weather_with_date as (

    select
        w.temperature_2m,
        w.precipitation,
        w.wind_speed_10m,
        d.year,
        d.month,
        d.season

    from {{ ref('stg_weather') }} w
    inner join {{ ref('dim_date') }} d
        on date(w.timestamp) = d.date_day

),

weather_with_enso as (

    select
        wd.*,
        e.enso_phase

    from weather_with_date wd
    left join {{ ref('stg_enso') }} e
        on wd.year = e.year and wd.month = e.month

)

select
    year,
    month,
    season,
    enso_phase,
    avg(temperature_2m) as avg_temperature,
    max(temperature_2m) as max_temperature,
    min(temperature_2m) as min_temperature,
    avg(precipitation) as avg_precipitation,
    sum(precipitation) as total_precipitation,
    avg(wind_speed_10m) as avg_wind_speed

from weather_with_enso
group by year, month, season, enso_phase
order by year, month