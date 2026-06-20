import requests
from loggin_config import set_logger
from requests.exceptions import Timeout, RequestException
from tenacity import retry, wait_exponential, stop_after_attempt

BASE_URL = "https://api.openweathermap.org/data/2.5/weather"
logger = set_logger(__name__, level=20)
API_TIMEOUT = 10
MAX_RETRIES = 5


@retry(
    stop=stop_after_attempt(MAX_RETRIES),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    reraise=True
)
def fetch_weather(lat: float, lon: float, api_key: str) -> dict[str, any]:
    """

    Args:
        lat (float): latitude of the city
        lon (float): longitude of the city
        api_key (str): API KEY

    Raises:
        RequestException: If API fails after retry
        Timeout: If request exceeds timeout.
        Exception: If any other type of error occured.

    Returns:
        Dictionary containing weather data 
    """
    params = {
        'lat': lat,
        'lon': lon,
        'appid': api_key,
        'units': 'metric'
    }
    
    logger.debug(f"Initiating HTTP GET request to OpenWeather API. Lat: {lat}, Lon: {lon}")    
    
    try:
        response = requests.get(
            BASE_URL, 
            params=params, 
            timeout=10
        )
        
        if response.status_code != 200:
            logger.error(
                f"OpenWeather API returned failure status code {response.status_code}. "
                f"Response: {response.text}"
            )
            response.raise_for_status() # This raises HTTPError, which stops execution here
            
        # Success path
        logger.info(f"Successfully fetched Weather data.")
        return response.json()
    
    except Timeout:
        # Expected network flakiness. Traceback included, but severity set to WARNING.
        logger.warning(
            f"OpenWeather API timed out after 10 seconds. Location: ({lat}, {lon})", 
            exc_info=True
        )
        raise
        
    except RequestException as e:
        # Catches other requests-specific issues (e.g., DNS failure, connection refused)
        logger.exception(f"Network transport error occurred while calling OpenWeather API.")
        raise e
    
    except ConnectionError:
        logger.exception("Connection error occured")
        raise
    
    except Exception:
        # Catch-all for any other weird system failures
        logger.exception("Unexpected system failure during fetch_weather execution.")
        raise