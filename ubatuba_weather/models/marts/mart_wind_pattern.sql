-- models/marts/mart_wind_pattern.sql

with weather_with_date as (

    select
        w.wind_direction_10m,
        w.wind_speed_10m,

        case
            when w.wind_direction_10m >= 337.5 or w.wind_direction_10m < 22.5 then 'N'
            when w.wind_direction_10m >= 22.5 and w.wind_direction_10m < 67.5 then 'NE'
            when w.wind_direction_10m >= 67.5 and w.wind_direction_10m < 112.5 then 'L'
            when w.wind_direction_10m >= 112.5 and w.wind_direction_10m < 157.5 then 'SE'
            when w.wind_direction_10m >= 157.5 and w.wind_direction_10m < 202.5 then 'S'
            when w.wind_direction_10m >= 202.5 and w.wind_direction_10m < 247.5 then 'SO'
            when w.wind_direction_10m >= 247.5 and w.wind_direction_10m < 292.5 then 'O'
            when w.wind_direction_10m >= 292.5 and w.wind_direction_10m < 337.5 then 'NO'
        end as direction_sector,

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

),

direction_counts as (

    select
        year,
        month,
        direction_sector,
        count(*) as sector_count,
        row_number() over (
            partition by year, month
            order by count(*) desc
        ) as rank_in_month

    from weather_with_enso
    group by year, month, direction_sector

),

predominant_direction as (

    select
        year,
        month,
        direction_sector as predominant_direction

    from direction_counts
    where rank_in_month = 1

)

select
    wwe.year,
    wwe.month,
    wwe.season,
    wwe.enso_phase,
    avg(wwe.wind_speed_10m) as avg_wind_speed,
    max(wwe.wind_speed_10m) as max_wind_speed,
    pd.predominant_direction

from weather_with_enso wwe
left join predominant_direction pd
    on wwe.year = pd.year and wwe.month = pd.month

group by wwe.year, wwe.month, wwe.season, wwe.enso_phase, pd.predominant_direction
order by wwe.year, wwe.month