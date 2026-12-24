-- models/staging/stg_sst.sql

with source as (

    select * from {{ source('weather_raw', 'sst_hourly') }}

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
    sea_surface_temperature,
    latitude,
    longitude

from deduplicated
where row_num = 1