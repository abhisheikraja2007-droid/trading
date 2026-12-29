from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = Field(default="mysql+pymysql://root:root@127.0.0.1:3306/pit_research?charset=utf8mb4")
    test_database_url: str | None = Field(default=None)
    sec_user_agent: str = Field(default="PiTResearchPlatform/0.1 (research@example.com)")
    sec_rate_limit_rps: float = Field(default=8.0, gt=0.0, le=10.0)
    raw_payload_dir: Path = Field(default=Path("data/raw"))
    yahoo_fallback_enabled: bool = Field(default=True)
    http_timeout_seconds: float = Field(default=30.0, gt=0.0)
    api_host: str = Field(default="127.0.0.1")
    api_port: int = Field(default=8000, ge=1, le=65535)
    log_level: str = Field(default="INFO")
    processing_version: str = Field(default="0.1.0")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
