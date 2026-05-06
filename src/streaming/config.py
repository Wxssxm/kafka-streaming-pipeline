"""Application configuration."""

from __future__ import annotations

import sys

from loguru import logger
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    kafka_bootstrap_servers: str = "localhost:29092"
    kafka_topic: str = "ecommerce-events"
    kafka_consumer_group: str = "streaming-consumer"

    producer_rate: int = Field(default=100, ge=1, le=10000)

    postgres_host: str = "localhost"
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_db: str = "streaming"
    postgres_user: str = "streaming"
    postgres_password: str = "streaming_dev_only"

    spark_checkpoint_dir: str = "/tmp/spark-checkpoint-streaming"
    window_duration: str = "5 minutes"

    log_level: str = "INFO"

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"

    @property
    def jdbc_props(self) -> dict[str, str]:
        return {
            "user": self.postgres_user,
            "password": self.postgres_password,
            "driver": "org.postgresql.Driver",
        }


_settings: Settings | None = None


def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings()
        configure_logging(_settings.log_level)
    return _settings


def reset_settings() -> None:
    global _settings
    _settings = None


def configure_logging(level: str = "INFO") -> None:
    logger.remove()
    logger.add(sys.stderr, level=level.upper(), format="{time:HH:mm:ss} | {level: <8} | {message}")
