from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class ProducerConfig:
    kafka_bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    )
    kafka_topic: str = field(
        default_factory=lambda: os.getenv("KAFKA_TOPIC", "warehouse-events")
    )
    kafka_consumer_group: str = field(
        default_factory=lambda: os.getenv("KAFKA_CONSUMER_GROUP", "warehouse-state-consumer")
    )
    schema_registry_url: str = field(
        default_factory=lambda: os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
    )
    schema_subject: str = field(
        default_factory=lambda: os.getenv("SCHEMA_SUBJECT", "warehouse-events-value")
    )
    schema_v1_path: str = field(
        default_factory=lambda: os.getenv(
            "SCHEMA_V1_PATH", "/app/schemas/warehouse_event_v1.avsc"
        )
    )
    schema_v2_path: str = field(
        default_factory=lambda: os.getenv(
            "SCHEMA_V2_PATH", "/app/schemas/warehouse_event_v2.avsc"
        )
    )
    http_host: str = field(
        default_factory=lambda: os.getenv("HTTP_HOST", "0.0.0.0")
    )
    http_port: int = field(
        default_factory=lambda: int(os.getenv("HTTP_PORT", "8087"))
    )
    lag_poll_interval_seconds: float = field(
        default_factory=lambda: float(os.getenv("LAG_POLL_INTERVAL_SECONDS", "5.0"))
    )
    log_level: str = field(
        default_factory=lambda: os.getenv("LOG_LEVEL", "INFO").upper()
    )
