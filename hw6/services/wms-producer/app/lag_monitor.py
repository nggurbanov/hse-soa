from __future__ import annotations

import logging
import threading
from typing import Any, Optional

logger = logging.getLogger("wms.lag_monitor")


def compute_partition_lag(low_watermark: int, high_watermark: int, committed_offset: int) -> int:
    """Compute exact partition lag given broker watermarks and consumer-group committed offset."""
    if high_watermark <= 0:
        return 0
    if committed_offset < 0:
        # Consumer group has never committed on this partition yet
        return max(0, high_watermark - max(0, low_watermark))
    return max(0, high_watermark - committed_offset)


class ConsumerGroupLagMonitor:
    """Polls Kafka broker watermarks vs committed offsets for warehouse-state-consumer.

    Because this exporter runs inside wms-producer (independent of warehouse-consumer),
    Prometheus & Grafana continue to observe rising consumer lag and fire ConsumerLagHigh
    even when warehouse-consumer is intentionally stopped (E2E Scenario 7).
    """

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        lag_gauge: Any,
        poll_interval_seconds: float = 5.0,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id
        self.lag_gauge = lag_gauge
        self.poll_interval_seconds = poll_interval_seconds
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._run_loop,
            name="kafka-group-lag-monitor",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=10.0)

    def _poll_once(self, consumer: Any) -> None:
        from confluent_kafka import TopicPartition

        metadata = consumer.list_topics(topic=self.topic, timeout=3.0)
        topic_meta = metadata.topics.get(self.topic)
        if topic_meta is None or topic_meta.error is not None:
            return

        tps = [
            TopicPartition(self.topic, pid)
            for pid in sorted(topic_meta.partitions.keys())
        ]
        if not tps:
            return

        committed_tps = consumer.committed(tps, timeout=3.0)
        for tp in committed_tps:
            low, high = consumer.get_watermark_offsets(tp, timeout=3.0, cached=False)
            lag = compute_partition_lag(low, high, tp.offset)
            self.lag_gauge.labels(
                group=self.group_id,
                partition=str(tp.partition),
            ).set(lag)

    def _run_loop(self) -> None:
        from confluent_kafka import Consumer

        # Unsubscribed consumer: queries committed offsets & watermarks without joining the group
        consumer = Consumer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "group.id": self.group_id,
                "enable.auto.commit": False,
            }
        )
        try:
            while not self._stop_event.is_set():
                try:
                    self._poll_once(consumer)
                except Exception as exc:
                    logger.debug("Kafka group lag poll skipped: %s", exc)
                self._stop_event.wait(self.poll_interval_seconds)
        finally:
            try:
                consumer.close()
            except Exception:
                pass
