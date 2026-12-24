from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    database_url: str
    test_database_url: str
    redis_url: str
    webhook_url: str
    webhook_secret: str

    model_config = SettingsConfigDict(env_file=".env")


settings = Settings()