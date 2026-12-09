"""Configuration settings for the job queue."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    database_url: str = Field(
        default="postgresql://jobqueue:jobqueue@localhost:5432/jobqueue",
        description="PostgreSQL connection URL"
    )

    log_level: str = Field(default="INFO", description="Logging level")

    worker_lease_seconds: int = Field(
        default=30,
        description="Lease duration in seconds before a job can be reclaimed"
    )

    max_attempts: int = Field(
        default=5,
        description="Maximum number of retry attempts for a job"
    )

    base_backoff_seconds: int = Field(
        default=2,
        description="Base backoff duration in seconds for exponential backoff"
    )

    max_backoff_seconds: int = Field(
        default=300,
        description="Maximum backoff duration in seconds"
    )

    worker_id: str = Field(
        default="worker-1",
        description="Unique identifier for this worker instance"
    )

    api_host: str = Field(default="0.0.0.0", description="API host")
    api_port: int = Field(default=8000, description="API port")

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = False


@lru_cache
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()