from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _default_schema_path() -> str:
    here = Path(__file__).resolve()
    for parent in here.parents:
        candidate = parent / "schemas" / "movie_event.avsc"
        if candidate.exists():
            return str(candidate)
    return "/app/schemas/movie_event.avsc"


@dataclass(frozen=True)
class Settings:
    service_name: str = "movie-service"
    port: int = int(os.getenv("PORT", "8085"))
    log_level: str = os.getenv("LOG_LEVEL", "INFO")

    kafka_bootstrap_servers: str = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092"
    )
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "movie-events")
    schema_registry_url: str = os.getenv(
        "SCHEMA_REGISTRY_URL", "http://schema-registry:8081"
    )
    avro_schema_path: str = os.getenv(
        "AVRO_SCHEMA_PATH",
        _default_schema_path(),
    )

    producer_max_retries: int = int(os.getenv("PRODUCER_MAX_RETRIES", "4"))
    producer_retry_base_seconds: float = float(
        os.getenv("PRODUCER_RETRY_BASE_SECONDS", "0.25")
    )
    producer_retry_max_seconds: float = float(
        os.getenv("PRODUCER_RETRY_MAX_SECONDS", "5.0")
    )

    auto_seed_days: int = int(os.getenv("AUTO_SEED_DAYS", "14"))
    auto_seed_users_per_day: int = int(os.getenv("AUTO_SEED_USERS_PER_DAY", "30"))
    auto_seed_delay_seconds: float = float(os.getenv("AUTO_SEED_DELAY_SECONDS", "3.0"))


def load_settings() -> Settings:
    return Settings()
