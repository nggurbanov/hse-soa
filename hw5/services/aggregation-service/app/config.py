from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    service_name: str = "aggregation-service"
    port: int = int(os.getenv("PORT", "8086"))
    log_level: str = os.getenv("LOG_LEVEL", "INFO")

    # ClickHouse (source of raw events + target for materialized Grafana aggregates)
    clickhouse_host: str = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    clickhouse_port: int = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    clickhouse_db: str = os.getenv("CLICKHOUSE_DB", "cinema")
    clickhouse_user: str = os.getenv("CLICKHOUSE_USER", "analytics")
    clickhouse_password: str = os.getenv("CLICKHOUSE_PASSWORD", "analytics_password")

    # PostgreSQL (idempotent OLTP analytics store + source for S3 Parquet export)
    postgres_dsn: str = os.getenv(
        "POSTGRES_DSN",
        "postgresql://analytics:analytics_password@postgres:5432/cinema_analytics",
    )
    migrations_dir: str = os.getenv(
        "MIGRATIONS_DIR",
        str(Path(__file__).resolve().parents[1] / "migrations"),
    )

    # S3 / MinIO Parquet export
    s3_endpoint_url: str = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
    s3_access_key: str = os.getenv("S3_ACCESS_KEY", "minioadmin")
    s3_secret_key: str = os.getenv("S3_SECRET_KEY", "minioadmin")
    s3_bucket: str = os.getenv("S3_BUCKET", "movie-analytics")
    s3_region: str = os.getenv("S3_REGION", "us-east-1")

    # Scheduling & tuning
    aggregation_interval_seconds: int = int(
        os.getenv("AGGREGATION_INTERVAL_SECONDS", "300")
    )
    export_cron_hour: int = int(os.getenv("EXPORT_CRON_HOUR", "0"))
    export_cron_minute: int = int(os.getenv("EXPORT_CRON_MINUTE", "15"))
    top_movies_limit: int = int(os.getenv("TOP_MOVIES_LIMIT", "10"))

    # Startup bootstrap (runs once shortly after startup so Grafana & MinIO are populated)
    auto_backfill_on_startup: bool = (
        os.getenv("AUTO_BACKFILL_ON_STARTUP", "true").lower() in ("1", "true", "yes")
    )
    auto_backfill_days: int = int(os.getenv("AUTO_BACKFILL_DAYS", "14"))
    startup_wait_seconds: int = int(os.getenv("STARTUP_WAIT_SECONDS", "12"))

    # Retry/backoff settings
    db_max_retries: int = int(os.getenv("DB_MAX_RETRIES", "4"))
    db_retry_base_seconds: float = float(os.getenv("DB_RETRY_BASE_SECONDS", "0.5"))
    db_retry_max_seconds: float = float(os.getenv("DB_RETRY_MAX_SECONDS", "8.0"))


def load_settings() -> Settings:
    return Settings()
