import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    pg_host: str = os.getenv("POSTGRES_HOST", "postgres")
    pg_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    pg_db: str = os.getenv("POSTGRES_DB", "weather_pipeline_db")

    db_etl_user: str = os.getenv("DB_ETL_USER", "etl_writer")
    db_etl_password: str = os.getenv("DB_ETL_PASSWORD", "")

    db_api_user: str = os.getenv("DB_API_USER", "api_readonly")
    db_api_password: str = os.getenv("DB_API_PASSWORD", "")

    mqtt_host: str = os.getenv("MQTT_HOST", "mosquitto")
    mqtt_port: int = int(os.getenv("MQTT_PORT", "1883"))
    mqtt_username: str = os.getenv("MQTT_USERNAME", "weather_iot")
    mqtt_password: str = os.getenv("MQTT_PASSWORD", "")

    api_readonly_key: str = os.getenv("API_READONLY_KEY", "")
    api_admin_key: str = os.getenv("API_ADMIN_KEY", "")
    api_base_url: str = os.getenv("API_BASE_URL", "http://api:8000")
    prefect_api_url: str = os.getenv("PREFECT_API_URL", "http://prefect-server:4200/api")

    stream_interval_sec: int = int(os.getenv("STREAM_INTERVAL_SEC", "5"))
    batch_interval_sec: int = int(os.getenv("BATCH_INTERVAL_SEC", "300"))
    batch_lookback_days: int = int(os.getenv("BATCH_LOOKBACK_DAYS", "3"))

    open_meteo_weather_url: str = os.getenv(
        "OPEN_METEO_WEATHER_URL", "https://api.open-meteo.com/v1/forecast"
    )
    open_meteo_aqi_url: str = os.getenv(
        "OPEN_METEO_AQI_URL", "https://air-quality-api.open-meteo.com/v1/air-quality"
    )


settings = Settings()
