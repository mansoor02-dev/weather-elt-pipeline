import sys
# Necessary for local directory resolving

import logging
import subprocess
from datetime import datetime, timedelta
from airflow.sdk import dag, task

import os
from pathlib import Path

# Use relative paths
PROJECT_ROOT = Path(__file__).parent.parent.parent
DBT_PROJECT_DIR = PROJECT_ROOT / "transform/weather_elt"
DBT_PROFILES_DIR = DBT_PROJECT_DIR

sys.path.insert(0, str(PROJECT_ROOT / "app"))

# Using Airflow built-in task logger handler to stream natively with Airflow UI
logger = logging.getLogger("airflow.task")

default_args = {
    "owner": "mansoor",
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}

@dag(
    dag_id="weather_elt_pipeline",
    schedule="@hourly",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["weather", "etl"]
)
def weather_pipeline():

    @task()
    def ingest():
        import requests
        from operator import itemgetter
        from requests.exceptions import RequestException
        from extract import fetch_weather
        from load import (
            ingest_city_coordinates, 
            ingest_raw_json, 
            ingest_weather_readings, 
            get_coordinates
        )
        from config import API_KEY

        GEO_URL = "http://api.openweathermap.org/geo/1.0/direct"
        cities = ['Lahore', 'Karachi', 'Islamabad', 'Multan', 'Faisalabad']
        
        logger.info(f"Starting ingestion process for {len(cities)} target cities.")
        
        for requested_city in cities:
            try:
                coords = get_coordinates(requested_city)
                if not coords:
                    logger.info(f"Cache miss for '{requested_city}'. Querying Geocoding API.")
                    response = requests.get(
                        GEO_URL, 
                        params={"q": requested_city, "limit": 1, "appid": API_KEY},
                        timeout=10
                    )
                    response.raise_for_status()
                    geo_data = response.json()
                    
                    if not geo_data:
                        logger.warning(f"No coordinates returned from API for city: '{requested_city}'")
                        continue
                        
                    result = geo_data[0]
                    resolved_city, lat, lon = itemgetter('name', 'lat', 'lon')(result)
                    ingest_city_coordinates(requested_city, resolved_city, lat, lon)
                else:
                    _, _, lat, lon = coords
                    logger.info(f"Cache hit for '{requested_city}'. Using existing coordinates.")

                # Fetch and load weather
                data = fetch_weather(lat, lon, API_KEY)
                ingest_raw_json(data)
                ingest_weather_readings(data)
                logger.info(f"Successfully completed data ingestion flow for '{requested_city}'.")
                
            except RequestException:
                logger.exception(f"Network error handling ingestion sequence for '{requested_city}'")
                continue
            except Exception:
                logger.exception(f"Unexpected crash during ingestion processing loop for '{requested_city}'")
                raise

    @task(retries=2, retry_delay=timedelta(minutes=5), sla=timedelta(hours=2))
    def run_dbt() -> None:
        """
        Run dbt transformations.
        
        Runs dbt models and generates docs.
        Fails if any model fails.
        """             
        logger.info("Initializing dbt execution wrapper context.")
        
        try:
            logger.info(f"Starting dbt run from {DBT_PROJECT_DIR}")
            result = subprocess.run(
                [
                    "dbt", "run",
                    "--project-dir", DBT_PROJECT_DIR,
                    "--profiles-dir", DBT_PROFILES_DIR
                ],
                capture_output=True,
                text=True,
                check=False # Handled explicitly below
            )
            
            # Log output details to UI
            logger.info(f"dbt execution completed. Subprocess exit code: {result.returncode}")
            
            if result.returncode != 0:
                logger.error(f"dbt run failed with code {result.returncode}")
                logger.error(f"Error output:\n{result.stderr}")
                raise RuntimeError(f"dbt run failed:\n{result.stderr}")
            logger.info(f"dbt models updated successfully.\nSTDOUT:\n{result.stdout}")
            
        except subprocess.TimeoutExpired:
            logger.error("dbt run timed out after 30 minutes")
            raise
        except Exception as e:
            logger.exception(f"Unexpected error in dbt task: {e}")
            raise

    @task()
    def data_quality_check():
        from sqlalchemy import create_engine, text
        from config import DB_CONFIG

        DATABASE_URL = f"postgresql+psycopg2://{DB_CONFIG['user']}:{DB_CONFIG['password']}@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}?sslmode=require"
        engine = create_engine(DATABASE_URL)

        try:
            logger.info("Connecting to target database for data validation audits.")
            with engine.connect() as conn:
                result = conn.execute(text("""
                    SELECT COUNT(*) FROM weather_readings
                    WHERE ingested_at >= NOW() - INTERVAL '2 hours'
                """)).scalar()

            if result == 0:
                error_msg = "Data quality audit failed: 0 database mutations logged over the last 2 hours."
                logger.error(error_msg)
                raise ValueError(error_msg)
            
            logger.info(f"Data quality audit verified successfully. Rows recovered: {result}")
            return result
  
        except Exception:
            # Fixed typo from .exeception -> .exception
            logger.exception("Database transport or assertion failure during data quality verification.")
            raise
            
    @task()
    def archive():
        from archive import archive_to_s3
        archive_to_s3()
    # DAG Pipeline Relationship Layout
    ingest() >> run_dbt() >> data_quality_check() >> archive()
    
weather_pipeline()