from __future__ import annotations

import logging
import random
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Optional, TypeVar

from .avro_wire import ConfluentAvroSerializer, RegisteredSchema, SchemaRegistryClient
from .config import Settings
from .models import MovieEventIn, load_avro_schema

logger = logging.getLogger(__name__)

T = TypeVar("T")


def retry_with_backoff(
    operation: Callable[[], T],
    max_retries: int = 4,
    base_delay: float = 0.25,
    max_delay: float = 5.0,
    retryable_exceptions: tuple[type[BaseException], ...] = (Exception,),
    sleep_fn: Callable[[float], None] = time.sleep,
    jitter: bool = True,
) -> T:
    """Execute operation with exponential backoff retry."""
    attempt = 0
    while True:
        try:
            return operation()
        except retryable_exceptions as exc:
            if attempt >= max_retries:
                raise
            delay = min(max_delay, base_delay * (2**attempt))
            if jitter:
                delay = delay * (0.8 + random.random() * 0.4)
            attempt += 1
            logger.warning(
                "Transient error on attempt %d/%d: %s — retrying in %.2fs",
                attempt,
                max_retries,
                exc,
                delay,
            )
            sleep_fn(delay)


@dataclass(frozen=True)
class DeliveryMeta:
    topic: str
    partition: int
    offset: int
    partition_key: str


class KafkaPublishError(RuntimeError):
    """Raised when Kafka fails to acknowledge a message."""


class KafkaEventProducer:
    """Publishes Avro-encoded MovieEvent messages to Kafka keyed by user_id."""

    def __init__(
        self,
        settings: Settings,
        kafka_producer: Optional[Any] = None,
        schema_registry_client: Optional[SchemaRegistryClient] = None,
        serializer: Optional[ConfluentAvroSerializer] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.settings = settings
        self.schema_dict = load_avro_schema(settings.avro_schema_path)
        self.schema_registry = schema_registry_client or SchemaRegistryClient(
            settings.schema_registry_url
        )
        self._kafka_producer = kafka_producer
        self._serializer = serializer
        self._sleep_fn = sleep_fn
        self.registered_schema: Optional[RegisteredSchema] = None

    @staticmethod
    def partition_key_for(event: MovieEventIn) -> bytes:
        """Use user_id as Kafka partition key to preserve per-user session ordering
        and prevent hot partitions on viral/blockbuster movies."""
        return event.user_id.encode("utf-8")

    def startup(self) -> None:
        subject = f"{self.settings.kafka_topic}-value"

        if self._serializer is None:
            self.registered_schema = retry_with_backoff(
                lambda: self.schema_registry.register_avro_schema(
                    subject, self.schema_dict
                ),
                max_retries=12,
                base_delay=1.0,
                max_delay=5.0,
                sleep_fn=self._sleep_fn,
            )
            self._serializer = ConfluentAvroSerializer(
                self.schema_dict, self.registered_schema.schema_id
            )

        if self._kafka_producer is None:
            from confluent_kafka import Producer  # type: ignore

            producer_config = {
                "bootstrap.servers": self.settings.kafka_bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
                "retry.backoff.ms": 200,
                "linger.ms": 10,
                "compression.type": "snappy",
                "client.id": self.settings.service_name,
            }
            self._kafka_producer = Producer(producer_config)
            logger.info(
                "Kafka producer initialized for topic '%s' (brokers=%s, acks=all)",
                self.settings.kafka_topic,
                self.settings.kafka_bootstrap_servers,
            )

    def shutdown(self) -> None:
        if self._kafka_producer is not None:
            try:
                self._kafka_producer.flush(10.0)
            except Exception as exc:
                logger.warning("Error flushing Kafka producer on shutdown: %s", exc)

    def _ensure_ready(self) -> None:
        if self._kafka_producer is None or self._serializer is None:
            raise KafkaPublishError("KafkaEventProducer is not initialized")

    def publish_event(self, event: MovieEventIn) -> DeliveryMeta:
        """Validate, Avro-serialize, and publish a single event with exponential backoff retry."""
        self._ensure_ready()
        assert self._serializer is not None
        assert self._kafka_producer is not None

        payload = self._serializer.serialize(event.to_avro_record())
        key_bytes = self.partition_key_for(event)

        def _send_once() -> DeliveryMeta:
            delivery_result: dict[str, Any] = {}

            def _on_delivery(err: Any, msg: Any) -> None:
                if err is not None:
                    delivery_result["error"] = KafkaPublishError(
                        f"Kafka delivery failed: {err}"
                    )
                else:
                    delivery_result["meta"] = DeliveryMeta(
                        topic=msg.topic() if hasattr(msg, "topic") else self.settings.kafka_topic,
                        partition=msg.partition() if hasattr(msg, "partition") else -1,
                        offset=msg.offset() if hasattr(msg, "offset") else -1,
                        partition_key=event.user_id,
                    )

            self._kafka_producer.produce(
                topic=self.settings.kafka_topic,
                key=key_bytes,
                value=payload,
                on_delivery=_on_delivery,
            )
            remaining = self._kafka_producer.flush(10.0)
            if remaining and remaining > 0:
                raise KafkaPublishError(
                    f"Kafka flush timed out with {remaining} undelivered message(s)"
                )
            if "error" in delivery_result:
                raise delivery_result["error"]
            if "meta" not in delivery_result:
                # Support lightweight mocks that do not invoke on_delivery
                return DeliveryMeta(
                    topic=self.settings.kafka_topic,
                    partition=0,
                    offset=0,
                    partition_key=event.user_id,
                )
            return delivery_result["meta"]

        meta = retry_with_backoff(
            _send_once,
            max_retries=self.settings.producer_max_retries,
            base_delay=self.settings.producer_retry_base_seconds,
            max_delay=self.settings.producer_retry_max_seconds,
            sleep_fn=self._sleep_fn,
        )

        logger.info(
            "Published movie event | event_id=%s event_type=%s timestamp=%s user_id=%s movie_id=%s partition=%s offset=%s",
            event.event_id,
            event.event_type.value,
            event.timestamp_iso(),
            event.user_id,
            event.movie_id,
            meta.partition,
            meta.offset,
        )
        return meta

    def publish_batch(self, events: Iterable[MovieEventIn]) -> int:
        """High-throughput batched publish for historical backfill / generator."""
        self._ensure_ready()
        assert self._serializer is not None
        assert self._kafka_producer is not None

        published = 0
        errors: list[str] = []

        def _on_delivery(err: Any, _msg: Any) -> None:
            if err is not None:
                errors.append(str(err))

        for event in events:
            payload = self._serializer.serialize(event.to_avro_record())
            key_bytes = self.partition_key_for(event)

            while True:
                try:
                    self._kafka_producer.produce(
                        topic=self.settings.kafka_topic,
                        key=key_bytes,
                        value=payload,
                        on_delivery=_on_delivery,
                    )
                    break
                except BufferError:
                    self._kafka_producer.poll(0.2)

            published += 1
            if published % 250 == 0:
                self._kafka_producer.poll(0)

        remaining = self._kafka_producer.flush(30.0)
        if remaining and remaining > 0:
            raise KafkaPublishError(
                f"Batch flush timed out with {remaining} undelivered messages"
            )
        if errors:
            raise KafkaPublishError(
                f"Batch delivery encountered {len(errors)} error(s), first: {errors[0]}"
            )
        return published

    def is_ready(self) -> bool:
        return self._kafka_producer is not None and self._serializer is not None
