{{ config(
    materialized='view',
    post_hook="ALTER VIEW {{ this }} SET (security_invoker = true);"
) }}

with source as (
    select * from {{source("public", "weather_readings")}}
),
renamed as (
    select
        id,
        city_name,
        country_code,
        temperature                          as temp_c,
        feels_like                           as feels_like_c,
        humidity                             as humidity_pct,
        wind_speed                           as wind_speed_ms,
        pressure                             as pressure_hpa,
        cloud                                as cloud_cover_pct,
        weather_desc,
        ingested_at
    from source
)

select * from renamed