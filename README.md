# Weather ELT Pipeline

A production-grade Extract, Load, Transform (ELT) pipeline that fetches real-time weather data from multiple Pakistani cities, stores it in PostgreSQL, and transforms it with dbt.

## Overview

This project demonstrates a modern data engineering architecture using Apache Airflow for orchestration, PostgreSQL as the data warehouse, and dbt for analytics transformation. The pipeline runs hourly, collecting weather data for Lahore, Karachi, Islamabad, Multan, and Faisalabad from the OpenWeatherMap API.

### Key Features

- Hourly automated data collection from OpenWeatherMap API
- Automatic retry logic with exponential backoff for resilient API calls
- Raw JSON storage for audit trails and debugging
- Staging and mart layers following dbt best practices
- Data quality checks after each transformation
- Comprehensive logging to files and console
- SLA monitoring with 2-hour service level agreement
- Relative path configuration for portability across environments

## Architecture

```
OpenWeatherMap API
        ↓
  [EXTRACT]  - app/extract.py (fetch_weather)
        ↓
PostgreSQL (raw_ingest table)
        ↓
  [LOAD]     - app/load.py (ingest_raw_json, ingest_weather_readings)
        ↓
PostgreSQL (weather_readings table)
        ↓
  [TRANSFORM] - dbt (staging → marts)
        ↓
PostgreSQL (mart_city_daily table)
        ↓
  [VALIDATE]  - Airflow data_quality_check task
```

## Project Structure

```
.
├── app/
│   ├── config.py                 # Environment configuration and validation
│   ├── extract.py                # API data fetching with retry logic
│   ├── load.py                   # Database ingestion functions
│   ├── loggin_config.py           # Logging setup with rotating handlers
│   ├── main.py                   # Standalone execution entry point
│   └── requirements.txt           # Python dependencies
│
├── airflow/
│   ├── airflow.cfg               # Airflow configuration
│   ├── dags/
│   │   └── weather_elt_pipeline.py  # Main orchestration DAG
│   └── logs/                     # Task execution logs
│
├── weather_elt/
│   ├── dbt_project.yml           # dbt project configuration
│   ├── profiles.yml              # dbt database credentials
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_weather.sql  # Raw data transformation
│   │   │   └── schema.yml        # Source definitions and tests
│   │   └── marts/
│   │       ├── mart_city_daily.sql  # Analytics table
│   │       └── schema.yml           # dbt tests and documentation
│   └── target/
│       └── manifest.json         # dbt dependency graph
│
├── logs/                         # Application logs
├── .env                          # Environment variables (git-ignored)
├── .gitignore                    # Git exclusions
└── pyproject.toml                # Python project metadata
```

## Getting Started

### Prerequisites

- Python 3.10+
- PostgreSQL 13+
- dbt-core 1.0+
- Apache Airflow 2.6+

### Installation

1. Clone the repository and navigate to the project directory:
```bash
cd weather_elt_project
```

2. Create a Python virtual environment:
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. Install dependencies:
```bash
pip install -r app/requirements.txt
```

4. Configure environment variables:
```bash
cp .env.example .env
```

Then edit `.env` with your PostgreSQL credentials and OpenWeatherMap API key:
```
DB_HOST=localhost
DB_PORT=5432
DB_NAME=weather_db
DB_USER=postgres
DB_PASSWORD=your_password
OPENWEATHER_API=your_api_key
```

### Running the Pipeline

#### Option 1: Using Airflow (Recommended)

```bash
airflow standalone
```

Navigate to http://localhost:8080 and trigger the `weather_elt_pipeline` DAG manually or wait for the hourly schedule.

#### Option 2: Standalone Python Execution

```bash
python app/main.py
```

This runs the extract, load, and transform steps sequentially without Airflow orchestration.

## Data Flow

### 1. Extract (Hourly)

The `ingest` Airflow task calls `fetch_weather()` for each city:
- Fetches live weather data from OpenWeatherMap API
- Retries automatically up to 5 times with exponential backoff
- Handles timeout, connection, and API errors gracefully
- Logs all operations with timestamps and error details

### 2. Load

The same task loads data into PostgreSQL:
- `ingest_raw_json()` - Stores raw API response as JSONB for audit trail
- `ingest_weather_readings()` - Extracts and normalizes key fields
- `ingest_city_coordinates()` - Caches city lat/lon to reduce API calls

Database tables created automatically:
- `weather_readings` - Normalized weather metrics (temperature, humidity, etc.)
- `raw_ingest` - Raw JSON payloads for debugging
- `city_coordinates` - Geocoding cache

### 3. Transform

The `run_dbt` Airflow task executes dbt models:

**Staging Layer** (`stg_weather`):
- Filters the last 24 hours of data
- Validates non-null temperatures and humidity
- Ensures no duplicate readings per city per hour

**Marts Layer** (`mart_city_daily`):
- Aggregates hourly data to daily summaries
- Calculates daily min, max, and average temperatures
- Computes average humidity and cloud coverage per city

### 4. Validate

The `data_quality_check` task:
- Checks that new data was ingested in the last 2 hours
- Validates record counts in staging tables
- Logs validation results for monitoring

## Configuration

### Environment Variables

Create a `.env` file in the project root:

```
# Database
DB_HOST=localhost
DB_PORT=5432
DB_NAME=weather_db
DB_USER=postgres
DB_PASSWORD=secure_password

# API
OPENWEATHER_API=your_openweather_key

# Logging (optional)
LOG_LEVEL=INFO
```

### Airflow Configuration

Key settings in `airflow/airflow.cfg`:
- Schedule: `@hourly` (runs every hour at :00)
- Start date: January 1, 2025
- Catchup: Disabled (only runs current and future dates)
- Retries: 1 per task, with 5-minute delays
- SLA: 2 hours for dbt transformations

## Monitoring and Logging

### Application Logs

Logs are written to `logs/app.log` with rotation:
- Max size: 10 MB per file
- Backup files: 5 retained
- Format: `YYYY-MM-DD HH:MM - logger_name - LEVEL - message`

Example log entries:
```
2026-06-20 14:30 - app.extract - INFO - Successfully fetched Weather data.
2026-06-20 14:31 - app.load - INFO - Successfully ingested weather data for 'Lahore'
2026-06-20 14:32 - airflow.task - INFO - dbt models updated successfully.
```

### Airflow Logs

Task logs available in the Airflow UI under each DAG run, with detailed execution traces.

### Log Levels

Configured in code:
- **DEBUG (10)**: Detailed API/database calls
- **INFO (20)**: Normal operation milestones
- **WARNING (30)**: Recoverable issues (API timeouts, cache misses)
- **ERROR (40)**: Task failures requiring attention
- **CRITICAL (50)**: System-level failures

## Error Handling

### API Resilience

The pipeline automatically retries failed API calls:
- Strategy: Exponential backoff (2, 4, 8 seconds...)
- Max retries: 5 attempts
- Timeout: 10 seconds per request
- Handles: Connection errors, timeouts, HTTP 5xx responses

### Database Resilience

- Parameterized queries prevent SQL injection
- Connection pooling for performance
- Automatic table creation on first run
- Graceful error logging on ingestion failures

### Airflow Resilience

- Task retries: 1 attempt with 5-minute delay
- SLA alerts: 2-hour window for dbt completion
- Catchup disabled: No backfill on resume

## Database Schema

### weather_readings

| Column | Type | Description |
|--------|------|-------------|
| id | SERIAL PK | Unique record identifier |
| city_name | VARCHAR(50) | City name |
| country_code | VARCHAR(2) | ISO country code |
| temperature | NUMERIC | Current temperature (Celsius) |
| feels_like | NUMERIC | Feels-like temperature (Celsius) |
| humidity | INT | Relative humidity (%) |
| wind_speed | NUMERIC | Wind speed (m/s) |
| weather_desc | VARCHAR(255) | Weather description |
| pressure | INT | Atmospheric pressure (hPa) |
| cloud | INT | Cloud coverage (%) |
| ingested_at | TIMESTAMPTZ | Insertion timestamp |

### raw_ingest

| Column | Type | Description |
|--------|------|-------------|
| id | BIGSERIAL PK | Unique record identifier |
| source | VARCHAR(50) | API source (e.g., 'openweather') |
| city_name | VARCHAR(100) | City name from API |
| raw_payload | JSONB | Complete API response |
| fetched_at | TIMESTAMPTZ | Fetch timestamp |

### city_coordinates

| Column | Type | Description |
|--------|------|-------------|
| requested_city | VARCHAR(255) PK | City name requested |
| resolved_city | VARCHAR(255) | Official city name from API |
| latitude | NUMERIC(10, 6) | Latitude coordinate |
| longitude | NUMERIC(10, 6) | Longitude coordinate |
| created_at | TIMESTAMPTZ | Cache creation timestamp |

## Code Quality

### Type Hints

All Python functions include type annotations for clarity and IDE support:
```python
def fetch_weather(lat: float, lon: float, api_key: str) -> dict[str, any]:
    ...

def ingest_weather_readings(data: dict[str, any]) -> None:
    ...
```

### Docstrings

Functions document their purpose, arguments, exceptions, and return values:
```python
def validate_config() -> bool:
    """ Validate all required configurations 

    Returns:
        True if all fields are present
    """
```

### Error Handling

Specific exception types are caught and logged:
```python
except Timeout:
    logger.warning("OpenWeather API timed out after 10 seconds...")
except RequestException as e:
    logger.exception("Network transport error occurred...")
```

## Future Enhancements

### Coming Soon

- Unit and integration test suite (80% coverage target)
- Docker containerization for reproducible deployments
- GitHub Actions CI/CD pipeline for automated testing
- Enhanced dbt tests (recency, range, cardinality checks)
- Prometheus metrics for monitoring

### Long-term

- Data quality dashboards with Great Expectations
- Alerting on SLA violations
- Incremental dbt models for efficiency
- Historical data aggregation tables
- API rate-limit handling and backpressure
- Multi-region data collection

## Troubleshooting

### Pipeline Fails at Ingest

1. Check API key in `.env`
2. Verify OpenWeatherMap service status
3. Check logs: `tail -f logs/app.log`
4. Verify database connection: `psql postgresql://user:pass@host:5432/dbname`

### dbt Run Fails

1. Verify dbt profiles: `dbt debug`
2. Check dbt project: `dbt parse`
3. Review logs in Airflow UI
4. Ensure PostgreSQL tables exist

### No Data in Database

1. Check if Airflow DAG is running (Airflow UI)
2. Verify environment variables are set
3. Check logs for API errors
4. Test manually: `python app/main.py`

### Database Connection Refused

1. Ensure PostgreSQL is running
2. Verify credentials in `.env`
3. Check firewall/network access
4. Test with: `psql -U postgres -h localhost -d weather_db`

## Contributing

When making changes:
1. Update logging statements as needed
2. Add type hints to new functions
3. Test manually before committing
4. Keep error handling consistent

## License

MIT License - See LICENSE file for details

## Support

For issues or questions, refer to:
- Airflow documentation: https://airflow.apache.org
- dbt documentation: https://docs.getdbt.com
- OpenWeatherMap API: https://openweathermap.org/api
