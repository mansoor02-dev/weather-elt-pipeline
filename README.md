# Weather ELT Pipeline

Hourly ELT pipeline that ingests weather data for 5 Pakistani cities, stores it in PostgreSQL, transforms it with dbt, and archives daily snapshots to AWS S3. Orchestrated with Apache Airflow.

## Architecture

![Architecture](docs/architecture.png)

```
OpenWeatherMap API
       |
extract.py (fetch + retry logic)
       |
PostgreSQL (raw_ingest, weather_readings, city_coordinates)
       |
dbt (staging -> mart_city_daily)
       |
Airflow DAG: ingest -> run_dbt -> quality_check -> archive
       |
AWS S3 (daily/YYYY-MM-DD.csv)
```

## Stack

- Ingestion: Python, OpenWeatherMap API
- Storage: PostgreSQL (Supabase)
- Transformation: dbt Core
- Orchestration: Apache Airflow 3.x
- Archival: AWS S3

## Project structure

```
app/
  config.py        environment config and validation
  extract.py        API calls with retry + backoff
  load.py            database ingestion functions
  archive.py        daily CSV export to S3
  logging_config.py  rotating file + console logging
airflow/
  dags/weather_elt_pipeline.py
weather_elt/         dbt project (staging + marts)
docs/
  architecture.png
  data_dictionary.md
```

## Setup

```bash
git clone <repo-url>
cd weather_elt_project
python -m venv venv
source venv/bin/activate
pip install -r app/requirements.txt
cp .env.example .env   # fill in DB and API credentials
```

Required `.env` values:

```
DB_HOST=
DB_PORT=
DB_NAME=
DB_USER=
DB_PASSWORD=
OPENWEATHER_API=
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=
```

## Running it

With Airflow (recommended):

```bash
airflow standalone
```

Trigger `weather_elt_pipeline` from the UI at `localhost:8080`, or let it run on its hourly schedule.

Without Airflow:

```bash
python app/main.py
```

## Pipeline steps

1. **Ingest** — fetch weather for 5 cities, write raw JSON to `raw_ingest` and parsed fields to `weather_readings`. City coordinates are cached so the geocoding API is only called once per city.
2. **Transform** — dbt builds a staging view (`stg_weather`) then a daily aggregate mart (`mart_city_daily`) with avg/min/max temperature, humidity, and wind speed per city per day.
3. **Validate** — fails the DAG run if fewer than 1 row was ingested in the last 2 hours.
4. **Archive** — exports the previous day's readings to a CSV and uploads it to S3.

## Database schema

**weather_readings**

| Column | Type | Description |
|---|---|---|
| id | SERIAL PK | record id |
| city_name | VARCHAR(50) | city name |
| country_code | VARCHAR(2) | ISO country code |
| temperature | NUMERIC | °C |
| feels_like | NUMERIC | °C |
| humidity | INT | % |
| wind_speed | NUMERIC | m/s |
| pressure | INT | hPa |
| cloud | INT | % |
| weather_desc | VARCHAR(255) | text description |
| ingested_at | TIMESTAMPTZ | insert time |

**raw_ingest** — `id`, `source`, `city_name`, `raw_payload (JSONB)`, `fetched_at`

**city_coordinates** — `city_name (PK)`, `latitude`, `longitude`, `created_at`

Full column descriptions for the dbt mart are in `docs/data_dictionary.md`.

## Error handling

- API calls retry up to 5 times with exponential backoff on timeout or connection errors
- All raw API responses are stored before transformation, so failures are debuggable without re-calling the API
- Airflow tasks retry once on failure with a 5-minute delay
- Quality check task fails the DAG explicitly if no new data arrived

## Lessons learned

- Build logging and error handling into the code as you write it, not at the end
- Docstring functions while writing them, not retroactively
- WSL2 introduces path-resolution quirks for tools like dbt and Airflow that expect a clean Linux home directory
- SQL fundamentals matter more than any orchestration tool layered on top