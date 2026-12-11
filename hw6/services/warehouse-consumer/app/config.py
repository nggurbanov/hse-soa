from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class ConsumerConfig:
    kafka_bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    )
    kafka_topic: str = field(
        default_factory=lambda: os.getenv("KAFKA_TOPIC", "warehouse-events")
    )
    kafka_dlq_topic: str = field(
        default_factory=lambda: os.getenv("KAFKA_DLQ_TOPIC", "warehouse-events-dlq")
    )
    kafka_group_id: str = field(
        default_factory=lambda: os.getenv("KAFKA_GROUP_ID", "warehouse-state-consumer")
    )
    schema_registry_url: str = field(
        default_factory=lambda: os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
    )
    schema_subject: str = field(
        default_factory=lambda: os.getenv("SCHEMA_SUBJECT", "warehouse-events-value")
    )
    cassandra_hosts: list[str] = field(
        default_factory=lambda: [
            h.strip()
            for h in os.getenv("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3").split(",")
            if h.strip()
        ]
    )
    cassandra_port: int = field(
        default_factory=lambda: int(os.getenv("CASSANDRA_PORT", "9042"))
    )
    cassandra_keyspace: str = field(
        default_factory=lambda: os.getenv("CASSANDRA_KEYSPACE", "warehouse")
    )
    cassandra_dc: str = field(
        default_factory=lambda: os.getenv("CASSANDRA_DC", "dc1")
    )
    cassandra_read_cl: str = field(
        default_factory=lambda: os.getenv("CASSANDRA_READ_CL", "QUORUM").upper()
    )
    cassandra_write_cl: str = field(
        default_factory=lambda: os.getenv("CASSANDRA_WRITE_CL", "QUORUM").upper()
    )
    http_host: str = field(
        default_factory=lambda: os.getenv("HTTP_HOST", "0.0.0.0")
    )
    http_port: int = field(
        default_factory=lambda: int(os.getenv("HTTP_PORT", "8088"))
    )
    max_cassandra_retries: int = field(
        default_factory=lambda: int(os.getenv("MAX_CASSANDRA_RETRIES", "3"))
    )
    retry_backoff_seconds: float = field(
        default_factory=lambda: float(os.getenv("RETRY_BACKOFF_SECONDS", "1.0"))
    )
    lag_poll_interval_seconds: float = field(
        default_factory=lambda: float(os.getenv("LAG_POLL_INTERVAL_SECONDS", "5.0"))
    )
    log_level: str = field(
        default_factory=lambda: os.getenv("LOG_LEVEL", "INFO").upper()
    )
