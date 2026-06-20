from dotenv import load_dotenv
import os
from loggin_config import set_logger

logger = set_logger(__name__)

load_dotenv()
DB_CONFIG: dict[str, str | None] = {
    "host": os.getenv("DB_HOST"),
    "port": os.getenv("DB_PORT"),
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD")
}
API_KEY: str | None = os.getenv("OPENWEATHER_API")

def validate_config() -> bool:
    """ Validate all required configurations 

    Returns:
        True if all fields are present
    """
    required_keys = ['host', 'port', 'dbname', 'user', 'password'] 
    missing = [k for k in required_keys if not DB_CONFIG.get(k)]
    
    if missing:
        logger.error(f"Missing requried database config: {missing}")
        return False
    if not API_KEY:
        logger.error("OPENWEATHER_API key is missing")
        return False
    
    logger.info("All Configurations are passed.")
    return True