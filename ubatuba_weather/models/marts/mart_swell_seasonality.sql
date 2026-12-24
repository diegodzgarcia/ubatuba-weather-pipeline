-- models/marts/mart_swell_seasonality.sql

with marine_with_date as (

    select
        m.swell_wave_height,
        m.swell_wave_period,
        power(m.swell_wave_height, 2) * m.swell_wave_period as swell_energy,

        case
            when m.swell_wave_direction >= 337.5 or m.swell_wave_direction < 22.5 then 'N'
            when m.swell_wave_direction >= 22.5 and m.swell_wave_direction < 67.5 then 'NE'
            when m.swell_wave_direction >= 67.5 and m.swell_wave_direction < 112.5 then 'L'
            when m.swell_wave_direction >= 112.5 and m.swell_wave_direction < 157.5 then 'SE'
            when m.swell_wave_direction >= 157.5 and m.swell_wave_direction < 202.5 then 'S'
            when m.swell_wave_direction >= 202.5 and m.swell_wave_direction < 247.5 then 'SO'
            when m.swell_wave_direction >= 247.5 and m.swell_wave_direction < 292.5 then 'O'
            when m.swell_wave_direction >= 292.5 and m.swell_wave_direction < 337.5 then 'NO'
        end as direction_sector,

        d.year,
        d.month,
        d.season

    from {{ ref('stg_marine') }} m
    inner join {{ ref('dim_date') }} d
        on date(m.timestamp) = d.date_day

),

marine_with_enso as (

    select
        md.*,
        e.enso_phase

    from marine_with_date md
    left join {{ ref('stg_enso') }} e
        on md.year = e.year and md.month = e.month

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

    from marine_with_enso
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
    mwe.year,
    mwe.month,
    mwe.season,
    mwe.enso_phase,
    avg(mwe.swell_wave_height) as avg_height,
    avg(mwe.swell_wave_period) as avg_period,
    avg(mwe.swell_energy) as avg_energy,
    max(mwe.swell_energy) as max_energy,
    pd.predominant_direction

from marine_with_enso mwe
left join predominant_direction pd
    on mwe.year = pd.year and mwe.month = pd.month

group by mwe.year, mwe.month, mwe.season, mwe.enso_phase, pd.predominant_direction
order by mwe.year, mwe.month