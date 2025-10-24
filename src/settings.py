from pydantic_settings import BaseSettings


class AppSettings(BaseSettings):
    BRANDWATCH_TOKEN: str = ""
    BRANDWATCH_PROJECT: str = ""
    BRANDWATCH_QUERY_NAME: str = "PULSE"
    TRANSLATIONS_FILE: str = "translations.json"
    BATCH_SIZE: int = 1000
    MIN_SETTLE_TIME: int = 1200
    MONTHLY_VISITOR_THRESHOLD: int = 5000


settings = AppSettings()
