from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    APP_NAME: str = "Zohal"
    APP_ENV: str = "development"
    DEBUG: bool = True

    API_HOST: str = "0.0.0.0"
    API_PORT: int = 8000

    DATABASE_URL: str
    REDIS_URL: str
    RABBITMQ_URL: str

    PROVIDER_A_URL: str
    PROVIDER_B_URL: str
    PROVIDER_C_URL: str

    PROVIDER_TIMEOUT: float = 10
    MAX_PROVIDER_ATTEMPTS: int = 3
    BENCHMARK_UNLIMITED: bool = False

    PROVIDER_A_MAX_CONCURRENCY: int = 20
    PROVIDER_B_MAX_CONCURRENCY: int = 10
    PROVIDER_C_MAX_CONCURRENCY: int = 10

    PROVIDER_A_RPM: int = 0
    PROVIDER_B_RPM: int = 0
    PROVIDER_C_RPM: int = 0

    PROVIDER_FAILURE_THRESHOLD: int = 5
    PROVIDER_CIRCUIT_BREAKER_TIMEOUT: int = 30

    API_MAX_CONCURRENT_REQUESTS: int = 100
    API_ADMISSION_WAIT_TIMEOUT: float = 1.0
    API_ADMISSION_LEASE_TTL: int = 60


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
