from pydantic_settings import BaseSettings


class AppSettings(BaseSettings):
    BRANDWATCH_TOKEN: str = ""
    BRANDWATCH_PROJECT: str = ""
    BRANDWATCH_QUERY_NAME: str = "PULSE"
    TRANSLATIONS_FILE: str = "translations.json"


settings = AppSettings()