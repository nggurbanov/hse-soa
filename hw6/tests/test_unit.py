from __future__ import annotations

import copy
import importlib.util
import json
import struct
import sys
import unittest
from pathlib import Path
from typing import Any, Optional

HW6_ROOT = Path(__file__).resolve().parent.parent
CONSUMER_ROOT = HW6_ROOT / "services" / "warehouse-consumer"
PRODUCER_ROOT = HW6_ROOT / "services" / "wms-producer"

# Import warehouse-consumer packages cleanly
sys.path.insert(0, str(CONSUMER_ROOT))
from app.avro_codec import (  # noqa: E402
    DecodedAvroMessage,
    infer_schema_version_from_schema,
    unpack_confluent_wire_format,
)
from app.consumer_loop import MessageHandler  # noqa: E402
from app.http_server import evaluate_health  # noqa: E402
from app.metrics import ConsumerMetrics  # noqa: E402
from app.models import (  # noqa: E402
    EventDeserializationError,
    EventType,
    EventValidationError,
    OrderItem,
    OrderState,
    ProductTotalState,
    ProductZoneState,
    StateBatchMutation,
    TransientStorageError,
    ZoneProductState,
    build_dlq_envelope,
    normalize_utc,
)
from app.processor import WarehouseEventProcessor, validate_and_parse_event  # noqa: E402


def _load_module(name: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


producer_avro = _load_module("producer_avro_codec", PRODUCER_ROOT / "app" / "avro_codec.py")
producer_lag = _load_module("producer_lag_monitor", PRODUCER_ROOT / "app" / "lag_monitor.py")


class InMemoryCassandraRepo:
    """Offline mock of CassandraWarehouseRepository preserving atomic Logged BATCH semantics."""

    def __init__(self) -> None:
        self.inventory_by_product_zone: dict[tuple[str, str], ProductZoneState] = {}
        self.inventory_by_product: dict[str, ProductTotalState] = {}
        self.inventory_by_zone: dict[tuple[str, str], ZoneProductState] = {}
        self.orders_by_id: dict[str, OrderState] = {}
        self.processed_events: dict[str, str] = {}
        self.event_history: list[Any] = []
        self.batch_count: int = 0
        self.fail_next_batches: int = 0

    def is_event_processed(self, event_id: str) -> bool:
        return event_id in self.processed_events

    def get_product_zones(self, product_id: str) -> dict[str, ProductZoneState]:
        return {
            zid: copy.deepcopy(st)
            for (pid, zid), st in self.inventory_by_product_zone.items()
            if pid == product_id
        }

    def get_order(self, order_id: str) -> Optional[OrderState]:
        order = self.orders_by_id.get(order_id)
        return copy.deepcopy(order) if order is not None else None

    def apply_mutation_batch(self, mutation: StateBatchMutation) -> None:
        if self.fail_next_batches > 0:
            self.fail_next_batches -= 1
            raise TransientStorageError("Simulated Cassandra Unavailable / WriteTimeout")

        self.batch_count += 1
        for pz in mutation.product_zone_updates:
            self.inventory_by_product_zone[(pz.product_id, pz.zone_id)] = copy.deepcopy(pz)
        for pt in mutation.product_total_updates:
            self.inventory_by_product[pt.product_id] = copy.deepcopy(pt)
        for zp in mutation.zone_product_updates:
            self.inventory_by_zone[(zp.zone_id, zp.product_id)] = copy.deepcopy(zp)
        if mutation.order_update is not None:
            self.orders_by_id[mutation.order_update.order_id] = copy.deepcopy(
                mutation.order_update
            )
        self.event_history.extend(mutation.history_entries)
        self.processed_events[mutation.processed_event_id] = mutation.processed_event_type


class FakeWireDeserializer:
    """Offline Avro-wire-format deserializer using JSON inside Confluent 5-byte framing."""

    def deserialize(self, raw_bytes: bytes) -> DecodedAvroMessage:
        schema_id, body = unpack_confluent_wire_format(raw_bytes)
        try:
            payload = json.loads(body.decode("utf-8"))
        except Exception as exc:
            raise EventDeserializationError(f"Corrupt payload: {exc}") from exc
        if not isinstance(payload, dict):
            raise EventDeserializationError("Decoded payload is not a JSON object")
        version = 1 if schema_id == 1 else 2
        if version == 1:
            payload.pop("supplier_id", None)
        return DecodedAvroMessage(schema_id=schema_id, schema_version=version, payload=payload)


def pack_fake_wire(payload: dict[str, Any], schema_id: int = 1) -> bytes:
    return struct.pack(">bI", 0, schema_id) + json.dumps(payload).encode("utf-8")


class RecordingDLQPublisher:
    def __init__(self, should_fail: bool = False) -> None:
        self.messages: list[tuple[Optional[str], dict[str, Any]]] = []
        self.should_fail = should_fail

    def publish_dlq(self, key: Optional[str], envelope: dict[str, Any]) -> None:
        if self.should_fail:
            raise RuntimeError("Simulated Kafka DLQ broker unreachable")
        self.messages.append((key, envelope))


class TestWarehouseEventProcessor(unittest.TestCase):
    def setUp(self) -> None:
        self.repo = InMemoryCassandraRepo()
        self.processor = WarehouseEventProcessor(self.repo)

    def _apply(self, payload: dict[str, Any], schema_version: int = 1) -> Any:
        event = validate_and_parse_event(payload, schema_version=schema_version)
        return self.processor.process(event)

    def test_scenario1_all_8_event_types_lifecycle(self) -> None:
        # 1. PRODUCT_RECEIVED: +100 in ZONE-A
        r1 = self._apply(
            {
                "event_id": "e1",
                "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T10:00:00Z",
                "product_id": "SKU-1",
                "zone_id": "ZONE-A",
                "quantity": 100,
            }
        )
        self.assertEqual(r1.status, "APPLIED")
        self.assertEqual(self.repo.inventory_by_product["SKU-1"].total_available, 100)

        # 2. PRODUCT_MOVED: 30 from ZONE-A -> ZONE-B (total unchanged)
        self._apply(
            {
                "event_id": "e2",
                "event_type": "PRODUCT_MOVED",
                "timestamp": "2026-04-01T10:01:00Z",
                "product_id": "SKU-1",
                "zone_id": "ZONE-A",
                "to_zone_id": "ZONE-B",
                "quantity": 30,
            }
        )
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-A")].available_quantity, 70)
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-B")].available_quantity, 30)
        self.assertEqual(self.repo.inventory_by_product["SKU-1"].total_available, 100)

        # 3. PRODUCT_RESERVED: reserve 20 in ZONE-A
        self._apply(
            {
                "event_id": "e3",
                "event_type": "PRODUCT_RESERVED",
                "timestamp": "2026-04-01T10:02:00Z",
                "product_id": "SKU-1",
                "zone_id": "ZONE-A",
                "quantity": 20,
            }
        )
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-A")].available_quantity, 50)
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-A")].reserved_quantity, 20)
        self.assertEqual(self.repo.inventory_by_product["SKU-1"].total_available, 80)
        self.assertEqual(self.repo.inventory_by_product["SKU-1"].total_reserved, 20)

        # 4. PRODUCT_RELEASED: release 5 in ZONE-A
        self._apply(
            {
                "event_id": "e4",
                "event_type": "PRODUCT_RELEASED",
                "timestamp": "2026-04-01T10:03:00Z",
                "product_id": "SKU-1",
                "zone_id": "ZONE-A",
                "quantity": 5,
            }
        )
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-A")].available_quantity, 55)
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-A")].reserved_quantity, 15)

        # 5. ORDER_CREATED: reserve 10 in ZONE-B
        self._apply(
            {
                "event_id": "e5",
                "event_type": "ORDER_CREATED",
                "timestamp": "2026-04-01T10:04:00Z",
                "order_id": "ORD-1",
                "items": [{"product_id": "SKU-1", "zone_id": "ZONE-B", "quantity": 10}],
            }
        )
        self.assertEqual(self.repo.orders_by_id["ORD-1"].status, "CREATED")
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-B")].available_quantity, 20)
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-B")].reserved_quantity, 10)
        self.assertEqual(self.repo.inventory_by_product["SKU-1"].total_available, 75)
        self.assertEqual(self.repo.inventory_by_product["SKU-1"].total_reserved, 25)

        # 6. ORDER_COMPLETED: deduct reserved by 10 in ZONE-B, available unchanged!
        self._apply(
            {
                "event_id": "e6",
                "event_type": "ORDER_COMPLETED",
                "timestamp": "2026-04-01T10:05:00Z",
                "order_id": "ORD-1",
            }
        )
        self.assertEqual(self.repo.orders_by_id["ORD-1"].status, "COMPLETED")
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-B")].available_quantity, 20)
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-B")].reserved_quantity, 0)
        self.assertEqual(self.repo.inventory_by_product["SKU-1"].total_available, 75)
        self.assertEqual(self.repo.inventory_by_product["SKU-1"].total_reserved, 15)

        # 7. PRODUCT_SHIPPED: ship 10 from ZONE-A
        self._apply(
            {
                "event_id": "e7",
                "event_type": "PRODUCT_SHIPPED",
                "timestamp": "2026-04-01T10:06:00Z",
                "product_id": "SKU-1",
                "zone_id": "ZONE-A",
                "quantity": 10,
            }
        )
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-A")].available_quantity, 45)
        self.assertEqual(self.repo.inventory_by_product["SKU-1"].total_available, 65)

        # 8. INVENTORY_COUNTED: adjust ZONE-B available from 20 -> 18 (delta -2)
        self._apply(
            {
                "event_id": "e8",
                "event_type": "INVENTORY_COUNTED",
                "timestamp": "2026-04-01T10:07:00Z",
                "product_id": "SKU-1",
                "zone_id": "ZONE-B",
                "counted_quantity": 18,
            }
        )
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-1", "ZONE-B")].available_quantity, 18)
        self.assertEqual(self.repo.inventory_by_product["SKU-1"].total_available, 63)
        self.assertEqual(self.repo.inventory_by_product["SKU-1"].total_reserved, 15)
        self.assertEqual(self.repo.batch_count, 8)

    def test_scenario2_idempotency_duplicate_ignored(self) -> None:
        payload = {
            "event_id": "dup-event-1",
            "event_type": "PRODUCT_RECEIVED",
            "timestamp": "2026-04-01T11:00:00Z",
            "product_id": "SKU-2",
            "zone_id": "ZONE-A",
            "quantity": 50,
        }
        first = self._apply(payload)
        second = self._apply(payload)

        self.assertEqual(first.status, "APPLIED")
        self.assertEqual(second.status, "DUPLICATE")
        self.assertEqual(self.repo.inventory_by_product["SKU-2"].total_available, 50)
        self.assertEqual(self.repo.batch_count, 1)
        self.assertIn("dup-event-1", self.repo.processed_events)

    def test_scenario3_denormalized_tables_always_consistent(self) -> None:
        self._apply(
            {
                "event_id": "c1",
                "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T10:00:00Z",
                "product_id": "SKU-3",
                "zone_id": "ZONE-A",
                "quantity": 60,
            }
        )
        self._apply(
            {
                "event_id": "c2",
                "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T10:01:00Z",
                "product_id": "SKU-3",
                "zone_id": "ZONE-B",
                "quantity": 40,
            }
        )
        self._apply(
            {
                "event_id": "c3",
                "event_type": "ORDER_CREATED",
                "timestamp": "2026-04-01T10:02:00Z",
                "order_id": "ORD-MULTI",
                "items": [
                    {"product_id": "SKU-3", "zone_id": "ZONE-A", "quantity": 10},
                    {"product_id": "SKU-3", "zone_id": "ZONE-B", "quantity": 15},
                ],
            }
        )

        # Verify all 3 denormalized inventory tables match
        pz_a = self.repo.inventory_by_product_zone[("SKU-3", "ZONE-A")]
        pz_b = self.repo.inventory_by_product_zone[("SKU-3", "ZONE-B")]
        zp_a = self.repo.inventory_by_zone[("ZONE-A", "SKU-3")]
        zp_b = self.repo.inventory_by_zone[("ZONE-B", "SKU-3")]
        pt = self.repo.inventory_by_product["SKU-3"]

        self.assertEqual((pz_a.available_quantity, pz_a.reserved_quantity), (50, 10))
        self.assertEqual((pz_b.available_quantity, pz_b.reserved_quantity), (25, 15))
        self.assertEqual((zp_a.available_quantity, zp_a.reserved_quantity), (50, 10))
        self.assertEqual((zp_b.available_quantity, zp_b.reserved_quantity), (25, 15))
        self.assertEqual(pt.total_available, pz_a.available_quantity + pz_b.available_quantity)
        self.assertEqual(pt.total_reserved, pz_a.reserved_quantity + pz_b.reserved_quantity)

    def test_scenario4_out_of_order_timestamp_ignored(self) -> None:
        # Newer event arrives first at T2 = 12:10:00Z
        r_new = self._apply(
            {
                "event_id": "ooo-new",
                "event_type": "INVENTORY_COUNTED",
                "timestamp": "2026-04-01T12:10:00Z",
                "product_id": "SKU-4",
                "zone_id": "ZONE-A",
                "counted_quantity": 80,
            }
        )
        self.assertEqual(r_new.status, "APPLIED")

        # Older stale event arrives later at T1 = 12:00:00Z (< T2)
        r_stale = self._apply(
            {
                "event_id": "ooo-stale",
                "event_type": "INVENTORY_COUNTED",
                "timestamp": "2026-04-01T12:00:00Z",
                "product_id": "SKU-4",
                "zone_id": "ZONE-A",
                "counted_quantity": 15,
            }
        )
        self.assertEqual(r_stale.status, "OUT_OF_ORDER")
        self.assertEqual(self.repo.inventory_by_product_zone[("SKU-4", "ZONE-A")].available_quantity, 80)
        self.assertEqual(self.repo.inventory_by_product["SKU-4"].total_available, 80)
        self.assertEqual(self.repo.batch_count, 1)

        # Equal timestamp (T2 == T2) is NOT stale and applies cleanly
        r_eq = self._apply(
            {
                "event_id": "ooo-equal",
                "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T12:10:00Z",
                "product_id": "SKU-4",
                "zone_id": "ZONE-A",
                "quantity": 5,
            }
        )
        self.assertEqual(r_eq.status, "APPLIED")
        self.assertEqual(self.repo.inventory_by_product["SKU-4"].total_available, 85)

    def test_scenario8_v1_and_v2_schema_evolution_handling(self) -> None:
        # V1 event without supplier_id
        self._apply(
            {
                "event_id": "v1-evt",
                "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T16:00:00Z",
                "product_id": "SKU-V1",
                "zone_id": "ZONE-A",
                "quantity": 10,
            },
            schema_version=1,
        )
        # V2 event with supplier_id="SUP-001"
        self._apply(
            {
                "event_id": "v2-evt",
                "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T16:01:00Z",
                "product_id": "SKU-V2",
                "zone_id": "ZONE-A",
                "quantity": 20,
                "supplier_id": "SUP-001",
            },
            schema_version=2,
        )

        self.assertIsNone(self.repo.inventory_by_product_zone[("SKU-V1", "ZONE-A")].last_supplier_id)
        self.assertEqual(
            self.repo.inventory_by_product_zone[("SKU-V2", "ZONE-A")].last_supplier_id,
            "SUP-001",
        )
        self.assertEqual(
            self.repo.inventory_by_zone[("ZONE-A", "SKU-V2")].last_supplier_id,
            "SUP-001",
        )
        self.assertEqual(self.repo.event_history[0].schema_version, 1)
        self.assertIsNone(self.repo.event_history[0].supplier_id)
        self.assertEqual(self.repo.event_history[1].schema_version, 2)
        self.assertEqual(self.repo.event_history[1].supplier_id, "SUP-001")

    def test_validation_errors_raise_for_invalid_inputs(self) -> None:
        invalid_payloads = [
            # Negative quantity
            {
                "event_id": "bad1",
                "event_type": "PRODUCT_SHIPPED",
                "timestamp": "2026-04-01T10:00:00Z",
                "product_id": "SKU-X",
                "zone_id": "ZONE-A",
                "quantity": -5,
            },
            # Zero quantity
            {
                "event_id": "bad2",
                "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T10:00:00Z",
                "product_id": "SKU-X",
                "zone_id": "ZONE-A",
                "quantity": 0,
            },
            # Negative counted_quantity
            {
                "event_id": "bad3",
                "event_type": "INVENTORY_COUNTED",
                "timestamp": "2026-04-01T10:00:00Z",
                "product_id": "SKU-X",
                "zone_id": "ZONE-A",
                "counted_quantity": -1,
            },
            # Unknown event_type
            {
                "event_id": "bad4",
                "event_type": "NOT_A_REAL_EVENT",
                "timestamp": "2026-04-01T10:00:00Z",
                "product_id": "SKU-X",
                "zone_id": "ZONE-A",
                "quantity": 1,
            },
            # Missing zone_id
            {
                "event_id": "bad5",
                "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T10:00:00Z",
                "product_id": "SKU-X",
                "quantity": 10,
            },
            # Same source and destination zone on move
            {
                "event_id": "bad6",
                "event_type": "PRODUCT_MOVED",
                "timestamp": "2026-04-01T10:00:00Z",
                "product_id": "SKU-X",
                "zone_id": "ZONE-A",
                "to_zone_id": "ZONE-A",
                "quantity": 5,
            },
        ]
        for payload in invalid_payloads:
            with self.assertRaises(EventValidationError):
                validate_and_parse_event(payload, schema_version=2)

    def test_insufficient_stock_and_missing_order_rejected(self) -> None:
        # Shipping from empty stock
        with self.assertRaises(EventValidationError) as ctx:
            self._apply(
                {
                    "event_id": "insuff-1",
                    "event_type": "PRODUCT_SHIPPED",
                    "timestamp": "2026-04-01T10:00:00Z",
                    "product_id": "SKU-EMPTY",
                    "zone_id": "ZONE-A",
                    "quantity": 5,
                }
            )
        self.assertEqual(ctx.exception.error_code, "INSUFFICIENT_STOCK")

        # Completing unknown order
        with self.assertRaises(EventValidationError) as ctx2:
            self._apply(
                {
                    "event_id": "no-ord-1",
                    "event_type": "ORDER_COMPLETED",
                    "timestamp": "2026-04-01T10:00:00Z",
                    "order_id": "ORD-MISSING",
                }
            )
        self.assertEqual(ctx2.exception.error_code, "ORDER_NOT_FOUND")


class TestMessageHandlerDLQAndRetries(unittest.TestCase):
    def setUp(self) -> None:
        self.repo = InMemoryCassandraRepo()
        self.processor = WarehouseEventProcessor(self.repo)
        self.dlq = RecordingDLQPublisher()
        self.metrics = ConsumerMetrics()
        self.handler = MessageHandler(
            deserializer=FakeWireDeserializer(),
            processor=self.processor,
            dlq_publisher=self.dlq,
            metrics=self.metrics,
            max_cassandra_retries=3,
            retry_backoff_seconds=0.0,
            sleep_fn=lambda _s: None,
        )

    def test_scenario5_dlq_routing_and_recovery(self) -> None:
        # 1. Invalid negative quantity -> DLQ + commit offset
        bad_bytes = pack_fake_wire(
            {
                "event_id": "bad-qty",
                "event_type": "PRODUCT_SHIPPED",
                "timestamp": "2026-04-01T13:00:00Z",
                "product_id": "SKU-5",
                "zone_id": "ZONE-A",
                "quantity": -5,
            },
            schema_id=2,
        )
        d1 = self.handler.handle_record(bad_bytes, partition=2, offset=101, raw_key="SKU-5")
        self.assertTrue(d1.should_commit)
        self.assertEqual(d1.outcome, "DLQ")
        self.assertEqual(len(self.dlq.messages), 1)

        _, env1 = self.dlq.messages[0]
        self.assertEqual(env1["error_code"], "VALIDATION_ERROR")
        self.assertIn("-5", env1["error_reason"])
        self.assertEqual(env1["kafka_metadata"], {"partition": 2, "offset": 101})
        self.assertEqual(env1["original_event"]["event_id"], "bad-qty")
        self.assertIn("failed_at", env1)

        # 2. Corrupt bytes -> DESERIALIZATION_ERROR -> DLQ + commit offset
        d2 = self.handler.handle_record(b"\x01not-confluent", partition=1, offset=55)
        self.assertTrue(d2.should_commit)
        self.assertEqual(d2.outcome, "DLQ")
        self.assertEqual(self.dlq.messages[1][1]["error_code"], "DESERIALIZATION_ERROR")
        self.assertEqual(self.dlq.messages[1][1]["kafka_metadata"], {"partition": 1, "offset": 55})

        # 3. Subsequent valid event still processes cleanly!
        good_bytes = pack_fake_wire(
            {
                "event_id": "good-after-dlq",
                "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T13:01:00Z",
                "product_id": "SKU-5",
                "zone_id": "ZONE-A",
                "quantity": 33,
                "supplier_id": "SUP-001",
            },
            schema_id=2,
        )
        d3 = self.handler.handle_record(good_bytes, partition=2, offset=102, raw_key="SKU-5")
        self.assertTrue(d3.should_commit)
        self.assertEqual(d3.outcome, "APPLIED")
        self.assertEqual(self.repo.inventory_by_product["SKU-5"].total_available, 33)

    def test_at_least_once_no_commit_on_cassandra_outage(self) -> None:
        self.repo.fail_next_batches = 5  # More than max_cassandra_retries=3
        good_bytes = pack_fake_wire(
            {
                "event_id": "retry-evt-1",
                "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T14:00:00Z",
                "product_id": "SKU-R",
                "zone_id": "ZONE-A",
                "quantity": 10,
            },
            schema_id=1,
        )
        decision = self.handler.handle_record(good_bytes, partition=0, offset=7)
        self.assertFalse(decision.should_commit)
        self.assertEqual(decision.outcome, "RETRY_LATER")

        # Verify cassandra_write_errors_total metric incremented 3 times
        text, _ = self.metrics.render_prometheus()
        rendered = text.decode("utf-8")
        self.assertIn("cassandra_write_errors_total", rendered)
        self.assertIn("3.0", rendered)

    def test_transient_cassandra_error_recovers_on_retry(self) -> None:
        self.repo.fail_next_batches = 2  # Fails twice, succeeds on 3rd attempt
        good_bytes = pack_fake_wire(
            {
                "event_id": "retry-evt-2",
                "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T14:01:00Z",
                "product_id": "SKU-R2",
                "zone_id": "ZONE-A",
                "quantity": 12,
            },
            schema_id=1,
        )
        decision = self.handler.handle_record(good_bytes, partition=0, offset=8)
        self.assertTrue(decision.should_commit)
        self.assertEqual(decision.outcome, "APPLIED")
        self.assertEqual(self.repo.inventory_by_product["SKU-R2"].total_available, 12)


class TestHealthMetricsAndSchemas(unittest.TestCase):
    def test_health_endpoint_200_vs_503(self) -> None:
        code, body = evaluate_health(kafka_ok=True, cassandra_ok=True)
        self.assertEqual(code, 200)
        self.assertEqual(body["status"], "ok")

        for k_ok, c_ok in [(False, True), (True, False), (False, False)]:
            code, body = evaluate_health(kafka_ok=k_ok, cassandra_ok=c_ok)
            self.assertEqual(code, 503)
            self.assertEqual(body["status"], "degraded")

    def test_prometheus_metric_names_exact(self) -> None:
        metrics = ConsumerMetrics()
        metrics.set_partition_lag(0, 4)
        metrics.inc_processed("PRODUCT_RECEIVED")
        metrics.observe_duration(0.025)
        metrics.inc_cassandra_write_error()
        rendered = metrics.render_prometheus()[0].decode("utf-8")
        for expected_name in (
            "consumer_lag",
            "events_processed_total",
            "event_processing_duration_seconds",
            "cassandra_write_errors_total",
        ):
            self.assertIn(expected_name, rendered)

    def test_avro_v1_v2_schemas_backward_compatible(self) -> None:
        v1 = json.loads((HW6_ROOT / "schemas" / "warehouse_event_v1.avsc").read_text())
        v2 = json.loads((HW6_ROOT / "schemas" / "warehouse_event_v2.avsc").read_text())

        v1_fields = {f["name"]: f for f in v1["fields"]}
        v2_fields = {f["name"]: f for f in v2["fields"]}

        self.assertEqual(infer_schema_version_from_schema(v1), 1)
        self.assertEqual(infer_schema_version_from_schema(v2), 2)
        self.assertNotIn("supplier_id", v1_fields)
        self.assertIn("supplier_id", v2_fields)
        self.assertEqual(v2_fields["supplier_id"]["type"], ["null", "string"])
        self.assertIsNone(v2_fields["supplier_id"]["default"])
        # Every V1 field must still exist unchanged in V2
        for fname, fdef in v1_fields.items():
            self.assertIn(fname, v2_fields)
            self.assertEqual(v2_fields[fname]["type"], fdef["type"])

    def test_producer_helpers_and_lag_math(self) -> None:
        rec_v1 = producer_avro.build_event_record(
            {
                "event_type": "PRODUCT_RECEIVED",
                "product_id": "SKU-P1",
                "zone_id": "ZONE-A",
                "quantity": 10,
                "supplier_id": "IGNORED-IN-V1",
            },
            schema_version=1,
        )
        self.assertNotIn("supplier_id", rec_v1)
        self.assertEqual(producer_avro.select_partition_key(rec_v1), "SKU-P1")

        rec_v2 = producer_avro.build_event_record(
            {
                "event_type": "PRODUCT_RECEIVED",
                "product_id": "SKU-P2",
                "zone_id": "ZONE-A",
                "quantity": 10,
                "supplier_id": "SUP-001",
            },
            schema_version=2,
        )
        self.assertEqual(rec_v2["supplier_id"], "SUP-001")

        wire = producer_avro.pack_confluent_wire_format(2, b"abc")
        sid, body = unpack_confluent_wire_format(wire)
        self.assertEqual(sid, 2)
        self.assertEqual(body, b"abc")

        # Lag calculation checks (Scenario 7)
        self.assertEqual(producer_lag.compute_partition_lag(0, 10, 10), 0)
        self.assertEqual(producer_lag.compute_partition_lag(0, 22, 10), 12)
        self.assertEqual(producer_lag.compute_partition_lag(0, 15, -1001), 15)
        self.assertEqual(producer_lag.compute_partition_lag(0, 0, -1001), 0)


if __name__ == "__main__":
    unittest.main()
