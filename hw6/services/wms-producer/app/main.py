from __future__ import annotations

import logging
import sys
from contextlib import asynccontextmanager
from typing import Any, Optional

from .avro_codec import (
    SchemaRegistryAvroSerializer,
    build_event_record,
    select_partition_key,
    validate_producer_event,
)
from .config import ProducerConfig
from .lag_monitor import ConsumerGroupLagMonitor

logger = logging.getLogger("wms.main")


class KafkaEventPublisher:
    """Synchronous Kafka producer publishing Avro or raw bytes to warehouse-events."""

    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        from confluent_kafka import Producer

        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "retries": 5,
            }
        )

    def publish(self, key: str, value: bytes) -> dict[str, Any]:
        result: dict[str, Any] = {}
        errors: list[Any] = []

        def _on_delivery(err: Any, msg: Any) -> None:
            if err is not None:
                errors.append(err)
            else:
                result["topic"] = msg.topic()
                result["partition"] = msg.partition()
                result["offset"] = msg.offset()

        self._producer.produce(
            topic=self.topic,
            key=key.encode("utf-8"),
            value=value,
            on_delivery=_on_delivery,
        )
        remaining = self._producer.flush(timeout=10.0)
        if remaining > 0:
            raise RuntimeError(f"Kafka produce timed out ({remaining} undelivered)")
        if errors:
            raise RuntimeError(f"Kafka delivery error: {errors[0]}")
        return result

    def is_healthy(self) -> bool:
        try:
            md = self._producer.list_topics(topic=self.topic, timeout=2.0)
            return self.topic in md.topics
        except Exception:
            return False

    def close(self) -> None:
        self._producer.flush(timeout=5.0)


def create_app(config: Optional[ProducerConfig] = None) -> Any:
    from fastapi import Body, FastAPI, HTTPException, Query
    from fastapi.responses import JSONResponse, Response
    from prometheus_client import (
        CONTENT_TYPE_LATEST,
        CollectorRegistry,
        Counter,
        Gauge,
        generate_latest,
    )

    cfg = config or ProducerConfig()
    registry = CollectorRegistry()
    kafka_group_lag = Gauge(
        "kafka_consumer_group_lag",
        "Broker-observed consumer lag per partition for warehouse-state-consumer",
        ["group", "partition"],
        registry=registry,
    )
    events_published_total = Counter(
        "producer_events_published_total",
        "Total number of events published by wms-producer",
        ["event_type", "schema_version"],
        registry=registry,
    )

    serializer = SchemaRegistryAvroSerializer(
        schema_registry_url=cfg.schema_registry_url,
        subject=cfg.schema_subject,
        schema_v1_path=cfg.schema_v1_path,
        schema_v2_path=cfg.schema_v2_path,
    )
    publisher = KafkaEventPublisher(
        bootstrap_servers=cfg.kafka_bootstrap_servers,
        topic=cfg.kafka_topic,
    )
    lag_monitor = ConsumerGroupLagMonitor(
        bootstrap_servers=cfg.kafka_bootstrap_servers,
        topic=cfg.kafka_topic,
        group_id=cfg.kafka_consumer_group,
        lag_gauge=kafka_group_lag,
        poll_interval_seconds=cfg.lag_poll_interval_seconds,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        serializer.initialize()
        lag_monitor.start()
        try:
            yield
        finally:
            lag_monitor.stop()
            publisher.close()

    app = FastAPI(
        title="Smart Warehouse WMS Producer Service",
        version="1.0.0",
        lifespan=lifespan,
    )

    def _publish_typed(payload: dict[str, Any], schema_version: int) -> dict[str, Any]:
        record = build_event_record(payload, schema_version=schema_version)
        try:
            validate_producer_event(record)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        try:
            wire_bytes, schema_id = serializer.serialize(record, schema_version=schema_version)
            key = select_partition_key(record)
            meta = publisher.publish(key=key, value=wire_bytes)
        except Exception as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        events_published_total.labels(
            event_type=record["event_type"],
            schema_version=str(schema_version),
        ).inc()

        return {
            "status": "published",
            "event_id": record["event_id"],
            "event_type": record["event_type"],
            "timestamp": record["timestamp"],
            "schema_version": schema_version,
            "schema_id": schema_id,
            "partition_key": key,
            "kafka": meta,
        }

    @app.post("/events/v1", status_code=202)
    def publish_v1(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        """Publish an event serialized strictly with Avro Schema V1 (no supplier_id)."""
        return _publish_typed(payload, schema_version=1)

    @app.post("/events/v2", status_code=202)
    def publish_v2(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        """Publish an event serialized strictly with Avro Schema V2 (includes optional supplier_id)."""
        return _publish_typed(payload, schema_version=2)

    @app.post("/events", status_code=202)
    def publish_auto(
        payload: dict[str, Any] = Body(...),
        version: Optional[int] = Query(default=None, ge=1, le=2),
    ) -> dict[str, Any]:
        """Publish an event using V2 when supplier_id is supplied (or ?version=2), else V1."""
        chosen_version = version if version is not None else (2 if "supplier_id" in payload else 1)
        return _publish_typed(payload, schema_version=chosen_version)

    @app.post("/events/raw", status_code=202)
    def publish_raw(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        """Bypass producer validation to publish invalid or corrupt events for DLQ testing."""
        if payload.get("corrupt_bytes"):
            raw_text = str(payload.get("raw_text", "corrupt-avro-payload"))
            corrupt = b"\x00\x00\x00\x00\x99" + raw_text.encode("utf-8")
            key = str(payload.get("product_id") or payload.get("event_id") or "corrupt")
            try:
                meta = publisher.publish(key=key, value=corrupt)
            except Exception as exc:
                raise HTTPException(status_code=503, detail=str(exc)) from exc
            events_published_total.labels(event_type="CORRUPT_BYTES", schema_version="raw").inc()
            return {
                "status": "published_raw_corrupt",
                "partition_key": key,
                "kafka": meta,
            }

        schema_version = int(payload.get("schema_version", 2))
        if schema_version not in (1, 2):
            schema_version = 2
        record = build_event_record(payload, schema_version=schema_version)
        key = select_partition_key(record)
        try:
            wire_bytes, schema_id = serializer.serialize(record, schema_version=schema_version)
            raw_mode = f"raw_v{schema_version}"
        except Exception:
            # If payload deliberately breaks Avro types, send raw UTF-8 JSON so consumer routes to DLQ
            import json as _json

            wire_bytes = _json.dumps(payload, ensure_ascii=False).encode("utf-8")
            schema_id = -1
            raw_mode = "raw_json"

        try:
            meta = publisher.publish(key=key, value=wire_bytes)
        except Exception as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        events_published_total.labels(
            event_type=record["event_type"] or "UNKNOWN",
            schema_version=raw_mode,
        ).inc()
        return {
            "status": "published_raw",
            "event_id": record["event_id"],
            "event_type": record["event_type"],
            "schema_version": schema_version,
            "schema_id": schema_id,
            "encoding": raw_mode,
            "partition_key": key,
            "kafka": meta,
        }

    @app.get("/schemas")
    def list_schemas() -> dict[str, Any]:
        try:
            return serializer.describe_subject()
        except Exception as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.get("/health")
    def health() -> JSONResponse:
        kafka_ok = publisher.is_healthy()
        sr_ok = serializer.is_healthy()
        ok = kafka_ok and sr_ok
        return JSONResponse(
            status_code=200 if ok else 503,
            content={
                "status": "ok" if ok else "degraded",
                "service": "wms-producer",
                "dependencies": {
                    "kafka": "up" if kafka_ok else "down",
                    "schema_registry": "up" if sr_ok else "down",
                },
            },
        )

    @app.get("/metrics")
    def prometheus_metrics() -> Response:
        return Response(content=generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    return app


def main() -> None:
    import uvicorn

    cfg = ProducerConfig()
    logging.basicConfig(
        level=getattr(logging, cfg.log_level, logging.INFO),
        stream=sys.stdout,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    app = create_app(cfg)
    uvicorn.run(app, host=cfg.http_host, port=cfg.http_port)


if __name__ == "__main__":
    main()
