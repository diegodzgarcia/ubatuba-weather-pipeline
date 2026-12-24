-- models/marts/mart_swell_episodes.sql

with marine_flagged as (

    select
        timestamp,
        swell_wave_height,
        swell_wave_period,
        power(swell_wave_height, 2) * swell_wave_period as swell_energy,

        case
            when swell_wave_direction >= 337.5 or swell_wave_direction < 22.5 then 'N'
            when swell_wave_direction >= 22.5 and swell_wave_direction < 67.5 then 'NE'
            when swell_wave_direction >= 67.5 and swell_wave_direction < 112.5 then 'L'
            when swell_wave_direction >= 112.5 and swell_wave_direction < 157.5 then 'SE'
            when swell_wave_direction >= 157.5 and swell_wave_direction < 202.5 then 'S'
            when swell_wave_direction >= 202.5 and swell_wave_direction < 247.5 then 'SO'
            when swell_wave_direction >= 247.5 and swell_wave_direction < 292.5 then 'O'
            when swell_wave_direction >= 292.5 and swell_wave_direction < 337.5 then 'NO'
        end as direction_sector,

        case when swell_wave_height >= 0.86 then 1 else 0 end as is_significant

    from {{ ref('stg_marine') }}

),

change_detection as (

    select
        *,
        case
            when lag(is_significant) over (order by timestamp) is null then 1
            when is_significant != lag(is_significant) over (order by timestamp) then 1
            else 0
        end as is_new_group

    from marine_flagged

),

grouped as (

    select
        *,
        sum(is_new_group) over (order by timestamp rows unbounded preceding) as group_id

    from change_detection

),

episode_summary as (

    select
        group_id,
        min(timestamp) as episode_start,
        max(timestamp) as episode_end,
        count(*) as duration_hours,
        avg(swell_wave_height) as avg_height,
        max(swell_wave_height) as max_height,
        avg(swell_wave_period) as avg_period,
        avg(swell_energy) as avg_energy,
        max(swell_energy) as max_energy,
        array_agg(direction_sector order by timestamp asc limit 1)[offset(0)] as start_direction,
        array_agg(direction_sector order by timestamp desc limit 1)[offset(0)] as end_direction

    from grouped
    where is_significant = 1
    group by group_id

)

select
    episode_start,
    episode_end,
    duration_hours,
    duration_hours < 4 as is_noise,
    avg_height,
    max_height,
    avg_period,
    avg_energy,
    max_energy,
    start_direction,
    end_direction,
    start_direction != end_direction as direction_rotated,
    extract(year from episode_start) as year,
    extract(month from episode_start) as month

from episode_summary
order by episode_start