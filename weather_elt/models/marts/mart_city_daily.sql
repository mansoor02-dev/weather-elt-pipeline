with base as (
    select * from {{ ref('stg_weather') }}
),
daily_aggregate as (
    select
        city_name,
        country_code,
        date_trunc('day', ingested_at) as day,
        round(avg(temp_c)::numeric, 2) as avg_temp_c,
        round(min(temp_c)::numeric, 2) as min_temp_c,
        round(max(temp_c)::numeric, 2) as max_temp_c,
        round(avg(humidity_pct)::numeric, 2) as avg_humidity_pct,
        round(avg(wind_speed_ms)::numeric, 2)  as avg_wind_speed_ms,
        round(avg(pressure_hpa)::numeric, 2)   as avg_pressure_hpa,
        count(*)                               as reading_count
    from base
    group by city_name, country_code, date_trunc('day', ingested_at)
)

select * from daily_aggregate
order by day desc, city_name