# Data Dictionary

## weather_readings
| Column | Type | Description |
|---|---|---|
| id | SERIAL | Primary key |
| city_name | VARCHAR | City name from API |
| country_code | CHAR(2) | ISO country code |
| temperature | DECIMAL | Temperature in °C |
| feels_like | DECIMAL | Feels like temperature in °C |
| humidity | INT | Humidity percentage |
| wind_speed | DECIMAL | Wind speed in m/s |
| pressure | INT | Atmospheric pressure in hPa |
| cloud | INT | Cloud cover percentage |
| weather_desc | VARCHAR | Weather description from API |
| ingested_at | TIMESTAMPTZ | Row insertion timestamp |

## mart_city_daily (dbt)
| Column | Type | Description |
|---|---|---|
| city_name | VARCHAR | City name |
| day | DATE | Aggregation date |
| avg_temp_c | NUMERIC | Daily average temperature |
| min_temp_c | NUMERIC | Daily minimum temperature |
| max_temp_c | NUMERIC | Daily maximum temperature |
| avg_humidity_pct | NUMERIC | Daily average humidity |
| avg_wind_speed_ms | NUMERIC | Daily average wind speed |
| reading_count | INT | Number of readings that day |