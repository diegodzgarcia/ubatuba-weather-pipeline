-- models/staging/stg_weather.sql

with source as (

    select * from {{ source('weather_raw', 'weather_hourly') }}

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
    temperature_2m,
    precipitation,
    wind_speed_10m,
    wind_direction_10m,
    pressure_msl,
    latitude,
    longitude

from deduplicated
where row_num = 1