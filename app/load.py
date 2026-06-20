from sqlalchemy import create_engine, text, Row
from sqlalchemy.exc import SQLAlchemyError
from config import DB_CONFIG
from loggin_config import set_logger


DATABASE_URL = f"postgresql+psycopg2://{DB_CONFIG['user']}:{DB_CONFIG['password']}@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}?sslmode=require"
engine = create_engine(DATABASE_URL)

logger = set_logger(__name__, level=20)

def create_tables():
    """
        Creats Database Tables:
            weather_readings : For storing meaningful weather readings
            raw_ingest       : For storing Raw Payload
            city_coordinates : For storing city coordinates (cache)
    """
     
    logger.info(f"Initializing database table creation schema check.")
    try:
        with engine.begin() as conn:
            query_weather_table = '''
                CREATE TABLE IF NOT EXISTS weather_readings(
                    id SERIAL PRIMARY KEY,
                    city_name VARCHAR(50),
                    country_code VARCHAR(2),
                    temperature NUMERIC,
                    feels_like NUMERIC,
                    humidity INT,
                    wind_speed NUMERIC,
                    weather_desc VARCHAR(255),
                    pressure INT,
                    cloud INT,
                    ingested_at TIMESTAMPTZ DEFAULT NOW()
                )    
            '''
            query_raw_ingest = """
                CREATE TABLE IF NOT EXISTS raw_ingest (
                    id BIGSERIAL PRIMARY KEY,
                    source VARCHAR(50),
                    city_name VARCHAR(100),
                    raw_payload JSONB NOT NULL,
                    fetched_at TIMESTAMPTZ DEFAULT NOW()
                );    
            """
            query_coord_lookup = """
                CREATE TABLE IF NOT EXISTS city_coordinates (
                    requested_city VARCHAR(255) PRIMARY KEY,
                    resolved_city VARCHAR(255),
                    latitude NUMERIC(10, 6),
                    longitude NUMERIC(10, 6),
                    created_at TIMESTAMPTZ DEFAULT NOW()
                )
            """
            
            conn.execute(text(query_weather_table))
            conn.execute(text(query_raw_ingest))
            conn.execute(text(query_coord_lookup))
            
            logger.info("Database schema table created successfully.")
            
    except Exception:
        logger.exception("CRITICAL: Database schema initialization failed entirely.")
        raise
        
def ingest_weather_readings(data: dict[str, any]) -> None:
    """ Ingest Weather data into the weather_readings table
    Args:
        data (dict[str, any]): weather related readings in json format

    Raises:
        SQLAlchemyError: If query does not run
    """    
    
    city = data.get('name', 'UNKNOWN')
    logger.debug(f"Database connection requested for weather_readings ingestion: {city}")
    
    try:
        with engine.begin() as conn:
            conn.execute(text("""
                INSERT INTO weather_readings
                (city_name, country_code, temperature, feels_like, humidity, 
                wind_speed, weather_desc, pressure, cloud)
                VALUES (
                    :city_name,
                    :country_code, 
                    :temperature, 
                    :feels_like, 
                    :humidity, 
                    :wind_speed, 
                    :weather_desc, 
                    :pressure, 
                    :cloud
                    
                )
            """),{
                    "city_name": data['name'],
                    "country_code": data['sys']['country'],
                    "temperature": data['main']['temp'],
                    "feels_like": data['main']['feels_like'],
                    "humidity": data['main']['humidity'],
                    "wind_speed": data['wind']['speed'],
                    "weather_desc": data['weather'][0]['description'],
                    "pressure": data['main']['pressure'],
                    "cloud": data['clouds']['all']
                }
            )
            logger.info(f"Successfully ingested weather data for '{city}'")
            
    except SQLAlchemyError as e:
        logger.exception(f"Database ingestion failed for weather_readings. City data: {data}")
        raise e
    
def ingest_raw_json(data: dict[str, any]) -> None:
    """ Ingest Raw Payload into the raw_ingest table
    Args:
        data (dict[str, any]): Raw Payload in json format

    Raises:
        SQLAlchemyError: If query does not run
    """     
    import json
    city = data.get('name', 'UNKNOWN')
    logger.debug(f"Database connection requested for raw_ingest: {city}")
    
    try:
        with engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO raw_ingest
                    (
                        source,
                        city_name,
                        raw_payload
                    )
                    VALUES
                    (
                        :source,
                        :city_name,
                        :raw_payload
                    )
                """),
                {
                    "source": "openweather",
                    "city_name": data["name"],
                    "raw_payload": json.dumps(data)
                }
            )
            logger.info(f"Successfully ingested in raw payload JSON for city: {city}")
    except SQLAlchemyError as e:
        logger.exception(f"Database ingestion failed for raw_ingest. City data: {data}")
        raise e
    
def ingest_city_coordinates(requested_city: str, resolved_city: str, lat: float, lon: float) -> None:
    """ Ingest City Coordinates into the Database
    Args:
        requested_city (str): City requested
        resolved_city (str): City resolved (maybe name is changed)
        lat (float): latitude
        lon (float): longitude

    Raises:
        SQLAlchemyError: If query does not run
    """    
    
    logger.debug(f"Database connection requested for city_coordinates upsert: {requested_city}")
    try:
        with engine.begin() as conn:
            conn.execute(text("""
                INSERT INTO city_coordinates (
                    requested_city,
                    resolved_city,
                    latitude,
                    longitude
                )
                VALUES (
                    :requested_city,
                    :resolved_city,
                    :latitude,
                    :longitude
                )
                ON CONFLICT (requested_city)
                DO UPDATE SET
                    resolved_city = EXCLUDED.resolved_city,
                    latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude
            """), {
                "requested_city": requested_city,
                "resolved_city": resolved_city,
                "latitude": lat,
                "longitude": lon
            })
            logger.info(f"Successfully upserted coordinates for '{requested_city}'")
    except SQLAlchemyError as e:
        logger.exception(f"Database query upsert failed for city_coordinates. Target: {requested_city}")
        raise e
            
def get_coordinates(city: str) -> Row | None:
    """ Getting Coordinates of the city
    
    Args:
        city (str): Requested City coordinates 

    Raises:
        SQLAlchemyError: If query does not run 

    Returns:
        Row | None: Row of Coordinates
    """    
    logger.debug(f"Database connection requested for coordinate fetch: {city}")
    try:
        with engine.connect() as conn:
            result = conn.execute(text("""
                SELECT requested_city, resolved_city, latitude, longitude
                FROM city_coordinates
                WHERE requested_city = :city               
            """),{
                "city": city
            }).fetchone() 

            if result:
                logger.info(f"Successfully fetched coordinates for '{city}'")
            else:
                logger.warning(f"Query executed successfully, but city '{city}' was not found.")
            return result

    except SQLAlchemyError as e:
        logger.exception(f"Database execution failed while retrieving coordinates for city: {city}")
        raise e