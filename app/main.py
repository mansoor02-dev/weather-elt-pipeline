import requests
from requests import RequestException
from operator import itemgetter
import time

from config import API_KEY
from extract import fetch_weather
from load import ingest_city_coordinates, ingest_raw_json, ingest_weather_readings, get_coordinates, create_tables
from loggin_config import set_logger


logger = set_logger(__name__, level=20)

def main():
    GEO_URL = "http://api.openweathermap.org/geo/1.0/direct"
    logger.info("Starting Weather ELT pipeline execution")
    create_tables()
    
    cities = ['Lahore', 'Karachi', 'Islamabad', 'Multan', 'Faisalabad']
         
    for requested_city in cities:
        logger.info(f"-- Processing Pipeline for City: {requested_city} --")
        
        coords = get_coordinates(requested_city)
        if not coords:
            logger.info(f"Cache miss: Coordinates for '{requested_city}' not found in DB. Querying Geo API.")
            
            try:

                response = requests.get(GEO_URL, params={"q": requested_city, "limit": 1, "appid": API_KEY}).json()[0]
                if response.status_code != 200:
                    logger.error(f"Geo API rejected request for '{requested_city}'. Status: {response.status_code}")
                    continue
                
                geo_data = response.json()
                if not geo_data:
                    logger.warning(f"Geo API resolved successfully, but no coordinates found for matching name: '{requested_city}'")
                    continue 
                
                result = geo_data[0]
                resolved_city, lat, lon = itemgetter('name', 'lat', 'lon')(result)
                logger.info(f"Successfully resolved '{requested_city}' -> '{resolved_city}' ({lat}, {lon}) via API.")
                
                # Update DB Cache so next run is faster
                ingest_city_coordinates(requested_city, resolved_city, lat, lon)
            
            except RequestException:
                logger.exception(f"Network transport failure while fetching coordinates for '{requested_city}'")
                continue # In production, don't kill the entire pipeline for one flaky network call
            
            except Exception:
                logger.exception(f"Unexpected system crash while parsing Geo API data for '{requested_city}'")
                raise
                
        else:
            _, _, lat, lon = coords
            logger.info(f"Cache hit: Found coordinates for '{requested_city}' in database.")
        try:
            logger.info(f"Requesting weather conditions payload for position: ({lat}, {lon})")
            data = fetch_weather(lat, lon, API_KEY)
            
            # If fetch_weather succeeds, save the records
            ingest_raw_json(data)
            ingest_weather_readings(data)
            
        except Exception:
            # This catch actually serves a purpose now: tracking failure at the individual city step
            logger.exception(f"Pipeline processing failed during ingestion step for city: '{requested_city}'")
            # We don't raise here so that if 'Multan' fails, 'Faisalabad' still runs.
            
    logger.info("Weather ETL Pipeline execution finished cleanly.")

if __name__ == "__main__":
    start_pipeline = time.perf_counter()
    main()
    total_time = round(time.perf_counter() - start_pipeline, 2)
    print(f"DONE! Total script run time: {total_time}s")
