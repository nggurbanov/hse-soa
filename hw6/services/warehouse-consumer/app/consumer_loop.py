from __future__ import annotations

import base64
import json
import logging
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional, Protocol

from .avro_codec import DecodedAvroMessage, SchemaRegistryAvroDeserializer
from .config import ConsumerConfig
from .metrics import ConsumerMetrics
from .models import (
    EventDeserializationError,
    EventValidationError,
    TransientStorageError,
    build_dlq_envelope,
)
from .processor import WarehouseEventProcessor, validate_and_parse_event

logger = logging.getLogger("warehouse.consumer")


class DeserializerProtocol(Protocol):
    def deserialize(self, raw_bytes: bytes) -> DecodedAvroMessage: ...


class DLQPublisherProtocol(Protocol):
    def publish_dlq(self, key: Optional[str], envelope: dict[str, Any]) -> None: ...


@dataclass(frozen=True)
class MessageHandlingDecision:
    should_commit: bool
    outcome: str  # "APPLIED" | "DUPLICATE" | "OUT_OF_ORDER" | "DLQ" | "RETRY_LATER"
    event_id: Optional[str] = None
    event_type: Optional[str] = None


class MessageHandler:
    """Testable single-message orchestration for at-least-once Kafka consumption.

    Guarantees:
      - Offset is committed ONLY AFTER successful Cassandra write OR successful DLQ write.
      - Validation / Avro deserialization errors route to DLQ and never crash the consumer.
      - Transient Cassandra errors are retried, counted in cassandra_write_errors_total,
        and return should_commit=False if storage remains unavailable.
    """

    def __init__(
        self,
        deserializer: DeserializerProtocol,
        processor: WarehouseEventProcessor,
        dlq_publisher: DLQPublisherProtocol,
        metrics: ConsumerMetrics,
        max_cassandra_retries: int = 3,
        retry_backoff_seconds: float = 1.0,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.deserializer = deserializer
        self.processor = processor
        self.dlq_publisher = dlq_publisher
        self.metrics = metrics
        self.max_cassandra_retries = max(1, max_cassandra_retries)
        self.retry_backoff_seconds = retry_backoff_seconds
        self.sleep_fn = sleep_fn

    def handle_record(
        self,
        raw_value: Optional[bytes],
        partition: int,
        offset: int,
        raw_key: Optional[str] = None,
    ) -> MessageHandlingDecision:
        start = time.monotonic()
        decoded_payload: Any = None
        event_id: Optional[str] = None
        event_type: Optional[str] = None

        # 1. Deserialize Avro wire format
        try:
            if raw_value is None:
                raise EventDeserializationError("Kafka message value is None")
            decoded = self.deserializer.deserialize(raw_value)
            decoded_payload = decoded.payload
            event_id = decoded.payload.get("event_id")
            event_type = decoded.payload.get("event_type")
            event = validate_and_parse_event(decoded.payload, schema_version=decoded.schema_version)
        except EventValidationError as exc:
            original_event = (
                decoded_payload
                if decoded_payload is not None
                else {
                    "raw_base64": base64.b64encode(raw_value or b"").decode("ascii"),
                }
            )
            return self._send_to_dlq(
                original_event=original_event,
                error_code=exc.error_code,
                error_reason=exc.error_reason,
                partition=partition,
                offset=offset,
                key=raw_key or event_id,
                event_id=event_id,
                event_type=event_type,
                duration=time.monotonic() - start,
            )

        # 2. Process against Cassandra with bounded retry on transient storage failures
        for attempt in range(1, self.max_cassandra_retries + 1):
            try:
                outcome = self.processor.process(event)
                duration = time.monotonic() - start
                self.metrics.observe_duration(duration)

                if outcome.status == "APPLIED":
                    self.metrics.inc_processed(event.event_type.value)
                    logger.info(
                        "Processed event",
                        extra={
                            "event_id": event.event_id,
                            "event_type": event.event_type.value,
                            "schema_version": event.schema_version,
                            "partition": partition,
                            "offset": offset,
                            "status": outcome.status,
                            "duration_ms": round(duration * 1000, 2),
                        },
                    )
                elif outcome.status == "DUPLICATE":
                    self.metrics.inc_skipped("duplicate")
                    logger.info(
                        "Duplicate event skipped (idempotent)",
                        extra={
                            "event_id": event.event_id,
                            "event_type": event.event_type.value,
                            "partition": partition,
                            "offset": offset,
                            "status": outcome.status,
                        },
                    )
                elif outcome.status == "OUT_OF_ORDER":
                    self.metrics.inc_skipped("out_of_order")
                    logger.warning(
                        "Out-of-order stale event ignored",
                        extra={
                            "event_id": event.event_id,
                            "event_type": event.event_type.value,
                            "partition": partition,
                            "offset": offset,
                            "status": outcome.status,
                        },
                    )

                return MessageHandlingDecision(
                    should_commit=True,
                    outcome=outcome.status,
                    event_id=event.event_id,
                    event_type=event.event_type.value,
                )

            except EventValidationError as exc:
                # Domain errors such as INSUFFICIENT_STOCK or ORDER_NOT_FOUND -> DLQ
                return self._send_to_dlq(
                    original_event=event.raw_payload,
                    error_code=exc.error_code,
                    error_reason=exc.error_reason,
                    partition=partition,
                    offset=offset,
                    key=raw_key or event.event_id,
                    event_id=event.event_id,
                    event_type=event.event_type.value,
                    duration=time.monotonic() - start,
                )

            except TransientStorageError as exc:
                self.metrics.inc_cassandra_write_error()
                logger.error(
                    "Cassandra storage error (attempt %d/%d): %s",
                    attempt,
                    self.max_cassandra_retries,
                    exc,
                    extra={
                        "event_id": event.event_id,
                        "event_type": event.event_type.value,
                        "partition": partition,
                        "offset": offset,
                    },
                )
                if attempt < self.max_cassandra_retries:
                    self.sleep_fn(self.retry_backoff_seconds * attempt)

        # Storage remained unavailable: do NOT commit offset so at-least-once retries later
        self.metrics.observe_duration(time.monotonic() - start)
        logger.error(
            "Exhausted Cassandra retries; offset NOT committed (at-least-once protection)",
            extra={
                "event_id": event.event_id,
                "event_type": event.event_type.value,
                "partition": partition,
                "offset": offset,
            },
        )
        return MessageHandlingDecision(
            should_commit=False,
            outcome="RETRY_LATER",
            event_id=event.event_id,
            event_type=event.event_type.value,
        )

    def _send_to_dlq(
        self,
        original_event: Any,
        error_code: str,
        error_reason: str,
        partition: int,
        offset: int,
        key: Optional[str],
        event_id: Optional[str],
        event_type: Optional[str],
        duration: float,
    ) -> MessageHandlingDecision:
        envelope = build_dlq_envelope(
            original_event=original_event,
            error_reason=error_reason,
            error_code=error_code,
            partition=partition,
            offset=offset,
        )
        try:
            self.dlq_publisher.publish_dlq(key=key, envelope=envelope)
        except Exception as exc:
            logger.error(
                "Failed to publish message to DLQ; offset NOT committed: %s",
                exc,
                extra={
                    "event_id": event_id,
                    "event_type": event_type,
                    "partition": partition,
                    "offset": offset,
                },
            )
            return MessageHandlingDecision(
                should_commit=False,
                outcome="RETRY_LATER",
                event_id=event_id,
                event_type=event_type,
            )

        self.metrics.inc_dlq(error_code)
        self.metrics.observe_duration(duration)
        logger.warning(
            "Routed invalid event to DLQ: %s (%s)",
            error_code,
            error_reason,
            extra={
                "event_id": event_id,
                "event_type": event_type,
                "partition": partition,
                "offset": offset,
                "error_code": error_code,
            },
        )
        return MessageHandlingDecision(
            should_commit=True,
            outcome="DLQ",
            event_id=event_id,
            event_type=event_type,
        )


class KafkaDLQPublisher:
    """Synchronous Kafka producer for warehouse-events-dlq JSON envelopes."""

    def __init__(self, bootstrap_servers: str, dlq_topic: str) -> None:
        from confluent_kafka import Producer

        self.dlq_topic = dlq_topic
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "retries": 5,
            }
        )

    def publish_dlq(self, key: Optional[str], envelope: dict[str, Any]) -> None:
        delivery_error: list[Any] = []

        def _on_delivery(err: Any, _msg: Any) -> None:
            if err is not None:
                delivery_error.append(err)

        payload = json.dumps(envelope, ensure_ascii=False).encode("utf-8")
        self._producer.produce(
            topic=self.dlq_topic,
            key=key.encode("utf-8") if key else None,
            value=payload,
            on_delivery=_on_delivery,
        )
        remaining = self._producer.flush(timeout=10.0)
        if remaining > 0:
            raise RuntimeError(f"DLQ flush timed out with {remaining} undelivered messages")
        if delivery_error:
            raise RuntimeError(f"DLQ delivery failed: {delivery_error[0]}")

    def close(self) -> None:
        self._producer.flush(timeout=5.0)


class KafkaConsumerWorker:
    """Background worker consuming warehouse-events with manual synchronous commits."""

    def __init__(
        self,
        config: ConsumerConfig,
        processor: WarehouseEventProcessor,
        metrics: ConsumerMetrics,
    ) -> None:
        self.config = config
        self.metrics = metrics
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._admin_lock = threading.Lock()
        self._admin_client: Any = None
        self._kafka_connected = False
        self._assigned_partitions: list[Any] = []

        self.deserializer = SchemaRegistryAvroDeserializer(
            schema_registry_url=config.schema_registry_url,
            subject=config.schema_subject,
        )
        self.dlq_publisher = KafkaDLQPublisher(
            bootstrap_servers=config.kafka_bootstrap_servers,
            dlq_topic=config.kafka_dlq_topic,
        )
        self.handler = MessageHandler(
            deserializer=self.deserializer,
            processor=processor,
            dlq_publisher=self.dlq_publisher,
            metrics=metrics,
            max_cassandra_retries=config.max_cassandra_retries,
            retry_backoff_seconds=config.retry_backoff_seconds,
        )

    def start(self) -> None:
        from confluent_kafka.admin import AdminClient

        self._admin_client = AdminClient(
            {"bootstrap.servers": self.config.kafka_bootstrap_servers}
        )
        self._thread = threading.Thread(
            target=self._run_loop,
            name="warehouse-kafka-consumer",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=15.0)
        self.dlq_publisher.close()

    def is_kafka_healthy(self) -> bool:
        if self._admin_client is None:
            return False
        with self._admin_lock:
            try:
                md = self._admin_client.list_topics(timeout=2.0)
                return self.config.kafka_topic in md.topics
            except Exception as exc:
                logger.warning("Kafka health check failed: %s", exc)
                return False

    def _update_consumer_lag(self, consumer: Any) -> None:
        if not self._assigned_partitions:
            return
        try:
            committed = consumer.committed(self._assigned_partitions, timeout=3.0)
            for tp in committed:
                low, high = consumer.get_watermark_offsets(tp, timeout=3.0, cached=False)
                if high < 0:
                    lag = 0
                elif tp.offset < 0:
                    lag = max(0, high - max(0, low))
                else:
                    lag = max(0, high - tp.offset)
                self.metrics.set_partition_lag(tp.partition, lag)
        except Exception as exc:
            logger.debug("Lag metric refresh skipped: %s", exc)

    def _run_loop(self) -> None:
        from confluent_kafka import Consumer, KafkaError, TopicPartition

        consumer = Consumer(
            {
                "bootstrap.servers": self.config.kafka_bootstrap_servers,
                "group.id": self.config.kafka_group_id,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "session.timeout.ms": 15000,
                "max.poll.interval.ms": 300000,
            }
        )

        def _on_assign(_consumer: Any, partitions: list[Any]) -> None:
            self._assigned_partitions = list(partitions)
            for tp in partitions:
                self.metrics.set_partition_lag(tp.partition, 0)
            logger.info(
                "Assigned Kafka partitions: %s",
                [tp.partition for tp in partitions],
            )

        def _on_revoke(_consumer: Any, partitions: list[Any]) -> None:
            logger.info("Revoked Kafka partitions: %s", [tp.partition for tp in partitions])
            self._assigned_partitions = []

        consumer.subscribe(
            [self.config.kafka_topic],
            on_assign=_on_assign,
            on_revoke=_on_revoke,
        )
        self._kafka_connected = True
        last_lag_poll = 0.0

        try:
            while not self._stop_event.is_set():
                now = time.monotonic()
                if now - last_lag_poll >= self.config.lag_poll_interval_seconds:
                    self._update_consumer_lag(consumer)
                    last_lag_poll = now

                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error("Kafka consumer error: %s", msg.error())
                    self._kafka_connected = False
                    time.sleep(1.0)
                    continue

                self._kafka_connected = True
                raw_key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
                decision = self.handler.handle_record(
                    raw_value=msg.value(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    raw_key=raw_key,
                )

                if decision.should_commit:
                    consumer.commit(message=msg, asynchronous=False)
                    # Fast non-blocking lag update using local cached watermarks
                    try:
                        low, high = consumer.get_watermark_offsets(
                            TopicPartition(msg.topic(), msg.partition()),
                            cached=True,
                        )
                        if high >= 0:
                            self.metrics.set_partition_lag(
                                msg.partition(), max(0, high - (msg.offset() + 1))
                            )
                    except Exception:
                        pass
                else:
                    # Rewind partition cursor to retry the uncommitted record without data loss
                    consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                    time.sleep(2.0)
        finally:
            try:
                consumer.close()
            except Exception:
                pass
            self._kafka_connected = False
