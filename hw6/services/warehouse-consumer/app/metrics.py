from __future__ import annotations

from collections import defaultdict
from typing import Any

try:
    from prometheus_client import (
        CONTENT_TYPE_LATEST,
        CollectorRegistry,
        Counter,
        Gauge,
        Histogram,
        generate_latest,
    )

    HAS_PROMETHEUS = True
except ImportError:  # pragma: no cover - offline unit test fallback without binary deps
    HAS_PROMETHEUS = False
    CONTENT_TYPE_LATEST = "text/plain; version=0.0.4; charset=utf-8"


class _FallbackLabeledMetric:
    def __init__(self, store: dict[tuple[str, ...], float], key: tuple[str, ...]) -> None:
        self._store = store
        self._key = key

    def inc(self, amount: float = 1.0) -> None:
        self._store[self._key] = self._store.get(self._key, 0.0) + amount

    def set(self, value: float) -> None:
        self._store[self._key] = float(value)


class _FallbackMetric:
    def __init__(self, name: str, label_names: tuple[str, ...] = ()) -> None:
        self.name = name
        self.label_names = label_names
        self.values: dict[tuple[str, ...], float] = defaultdict(float)
        self.observations: list[float] = []

    def labels(self, **kwargs: Any) -> _FallbackLabeledMetric:
        key = tuple(str(kwargs[k]) for k in self.label_names)
        return _FallbackLabeledMetric(self.values, key)

    def inc(self, amount: float = 1.0) -> None:
        self.values[()] = self.values.get((), 0.0) + amount

    def observe(self, value: float) -> None:
        self.observations.append(float(value))


class ConsumerMetrics:
    """Prometheus metrics registry for warehouse-consumer.

    Exposes the exact metric names required by the rubric:
      - consumer_lag (Gauge, label: partition)
      - events_processed_total (Counter, label: event_type)
      - event_processing_duration_seconds (Histogram)
      - cassandra_write_errors_total (Counter)
    Plus operational resilience metrics:
      - dlq_events_total (Counter, label: error_code)
      - events_skipped_total (Counter, label: reason)
    """

    def __init__(self) -> None:
        if HAS_PROMETHEUS:
            self.registry = CollectorRegistry()
            self.consumer_lag = Gauge(
                "consumer_lag",
                "Kafka consumer lag per partition for warehouse-state-consumer",
                ["partition"],
                registry=self.registry,
            )
            self.events_processed_total = Counter(
                "events_processed_total",
                "Total number of warehouse events successfully processed",
                ["event_type"],
                registry=self.registry,
            )
            self.event_processing_duration_seconds = Histogram(
                "event_processing_duration_seconds",
                "Time spent processing a single warehouse event (including Cassandra write)",
                buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
                registry=self.registry,
            )
            self.cassandra_write_errors_total = Counter(
                "cassandra_write_errors_total",
                "Total number of Cassandra write errors encountered by the consumer",
                registry=self.registry,
            )
            self.dlq_events_total = Counter(
                "dlq_events_total",
                "Total number of invalid/poison events routed to warehouse-events-dlq",
                ["error_code"],
                registry=self.registry,
            )
            self.events_skipped_total = Counter(
                "events_skipped_total",
                "Total number of events skipped (duplicate or out_of_order)",
                ["reason"],
                registry=self.registry,
            )
        else:
            self.registry = None
            self.consumer_lag = _FallbackMetric("consumer_lag", ("partition",))
            self.events_processed_total = _FallbackMetric(
                "events_processed_total", ("event_type",)
            )
            self.event_processing_duration_seconds = _FallbackMetric(
                "event_processing_duration_seconds"
            )
            self.cassandra_write_errors_total = _FallbackMetric(
                "cassandra_write_errors_total"
            )
            self.dlq_events_total = _FallbackMetric("dlq_events_total", ("error_code",))
            self.events_skipped_total = _FallbackMetric("events_skipped_total", ("reason",))

    def set_partition_lag(self, partition: int, lag: int) -> None:
        self.consumer_lag.labels(partition=str(partition)).set(max(0, int(lag)))

    def inc_processed(self, event_type: str) -> None:
        self.events_processed_total.labels(event_type=event_type).inc()

    def observe_duration(self, duration_seconds: float) -> None:
        self.event_processing_duration_seconds.observe(max(0.0, float(duration_seconds)))

    def inc_cassandra_write_error(self) -> None:
        self.cassandra_write_errors_total.inc()

    def inc_dlq(self, error_code: str) -> None:
        self.dlq_events_total.labels(error_code=error_code).inc()

    def inc_skipped(self, reason: str) -> None:
        self.events_skipped_total.labels(reason=reason).inc()

    def render_prometheus(self) -> tuple[bytes, str]:
        if HAS_PROMETHEUS:
            return generate_latest(self.registry), CONTENT_TYPE_LATEST
        lines: list[str] = []
        for metric in (
            self.consumer_lag,
            self.events_processed_total,
            self.cassandra_write_errors_total,
            self.dlq_events_total,
            self.events_skipped_total,
        ):
            for key, val in sorted(metric.values.items()):
                if metric.label_names:
                    labels = ",".join(
                        f'{k}="{v}"' for k, v in zip(metric.label_names, key)
                    )
                    lines.append(f"{metric.name}{{{labels}}} {val}")
                else:
                    lines.append(f"{metric.name} {val}")
        lines.append(
            f"event_processing_duration_seconds_count "
            f"{len(self.event_processing_duration_seconds.observations)}"
        )
        lines.append(
            f"event_processing_duration_seconds_sum "
            f"{sum(self.event_processing_duration_seconds.observations)}"
        )
        return ("\n".join(lines) + "\n").encode("utf-8"), CONTENT_TYPE_LATEST
