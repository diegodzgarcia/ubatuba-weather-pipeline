-- models/marts/mart_sst_seasonality.sql

with sst_with_date as (

    select
        s.sea_surface_temperature,
        d.year,
        d.month,
        d.season

    from {{ ref('stg_sst') }} s
    inner join {{ ref('dim_date') }} d
        on date(s.timestamp) = d.date_day

),

sst_with_enso as (

    select
        sd.*,
        e.enso_phase

    from sst_with_date sd
    left join {{ ref('stg_enso') }} e
        on sd.year = e.year and sd.month = e.month

)

select
    year,
    month,
    season,
    enso_phase,
    avg(sea_surface_temperature) as avg_sst,
    max(sea_surface_temperature) as max_sst,
    min(sea_surface_temperature) as min_sst

from sst_with_enso
group by year, month, season, enso_phase
order by year, month