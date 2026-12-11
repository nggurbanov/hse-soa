from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone

from .cassandra_repo import CassandraWarehouseRepository
from .config import ConsumerConfig
from .consumer_loop import KafkaConsumerWorker
from .http_server import create_http_app
from .metrics import ConsumerMetrics
from .processor import WarehouseEventProcessor


class JsonLogFormatter(logging.Formatter):
    """Structured JSON logger surfacing event_id, event_type, partition, and offset."""

    _EXTRA_FIELDS = (
        "event_id",
        "event_type",
        "schema_version",
        "partition",
        "offset",
        "status",
        "error_code",
        "duration_ms",
    )

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key in self._EXTRA_FIELDS:
            val = getattr(record, key, None)
            if val is not None:
                payload[key] = val
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def configure_logging(level: str) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonLogFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(getattr(logging, level, logging.INFO))


def main() -> None:
    import uvicorn

    config = ConsumerConfig()
    configure_logging(config.log_level)
    logger = logging.getLogger("warehouse.main")

    metrics = ConsumerMetrics()
    repo = CassandraWarehouseRepository(config)
    repo.connect()

    processor = WarehouseEventProcessor(repo)
    worker = KafkaConsumerWorker(config=config, processor=processor, metrics=metrics)
    worker.start()

    app = create_http_app(
        repo=repo,
        metrics=metrics,
        kafka_health_fn=worker.is_kafka_healthy,
        cassandra_health_fn=repo.ping,
    )

    stopped = False

    def _shutdown() -> None:
        nonlocal stopped
        if stopped:
            return
        stopped = True
        logger.info("Shutting down warehouse-consumer...")
        worker.stop()
        repo.close()

    try:
        uvicorn.run(
            app,
            host=config.http_host,
            port=config.http_port,
            log_config=None,
        )
    finally:
        _shutdown()


if __name__ == "__main__":
    main()
