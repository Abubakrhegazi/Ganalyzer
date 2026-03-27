from functools import lru_cache
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    DATABASE_URL: str
    REDIS_URL: str
    GITHUB_TOKEN: str = ""
    ANTHROPIC_API_KEY: str
    CLAUDE_MODEL: str = "claude-sonnet-4-6"
    ANALYSIS_WINDOW_DAYS: int = 90
    REPORT_TTL_DAYS: int = 30
    MAX_RETRIES: int = 3
    WEBHOOK_TIMEOUT_SECONDS: int = 10

    model_config = {"env_file": ".env", "extra": "ignore"}


@lru_cache
def get_settings() -> Settings:
    return Settings()
