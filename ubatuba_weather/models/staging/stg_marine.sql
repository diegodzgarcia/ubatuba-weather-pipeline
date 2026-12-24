-- models/staging/stg_marine.sql

with source as (

    select * from {{ source('weather_raw', 'marine_hourly') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by timestamp
            order by extracted_at desc
        ) as row_num

    from source

)

select
    timestamp,
    wave_height,
    wave_direction,
    wave_period,
    swell_wave_height,
    swell_wave_direction,
    swell_wave_period,
    latitude,
    longitude

from deduplicated
where row_num = 1