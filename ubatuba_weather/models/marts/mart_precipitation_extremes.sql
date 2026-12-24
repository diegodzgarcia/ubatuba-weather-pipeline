with daily as (
    select
        date(`timestamp`)                 as event_date,
        extract(year  from `timestamp`)   as year,
        extract(month from `timestamp`)   as month,
        round(sum(precipitation), 1)      as precipitation_mm
    from {{ ref('stg_weather') }}
    where precipitation is not null
    group by 1, 2, 3
),

ranked as (
    select
        d.*,
        row_number() over (order by d.precipitation_mm desc) as rank_overall
    from daily d
)

select
    r.rank_overall,
    r.event_date,
    r.year,
    r.month,
    r.precipitation_mm,
    c.enso_phase
from ranked r
left join (
    select distinct year, month, enso_phase
    from {{ ref('mart_climate_seasonality') }}
) c
    on r.year = c.year
   and r.month = c.month
where r.rank_overall <= 100
order by r.rank_overall