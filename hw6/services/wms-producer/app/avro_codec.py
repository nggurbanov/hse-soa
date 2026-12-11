from __future__ import annotations

import io
import json
import logging
import struct
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger("wms.avro")

CONFLUENT_MAGIC_BYTE = 0x00
CONFLUENT_HEADER_FMT = ">bI"

VALID_EVENT_TYPES = {
    "PRODUCT_RECEIVED",
    "PRODUCT_SHIPPED",
    "PRODUCT_MOVED",
    "PRODUCT_RESERVED",
    "PRODUCT_RELEASED",
    "INVENTORY_COUNTED",
    "ORDER_CREATED",
    "ORDER_COMPLETED",
}


def utc_now_iso() -> str:
    now = datetime.now(timezone.utc)
    now = now.replace(microsecond=(now.microsecond // 1000) * 1000)
    return now.isoformat().replace("+00:00", "Z")


def pack_confluent_wire_format(schema_id: int, avro_payload: bytes) -> bytes:
    """Wrap raw Avro bytes in Confluent Wire Format: 0x00 + 4-byte big-endian schema_id."""
    return struct.pack(CONFLUENT_HEADER_FMT, CONFLUENT_MAGIC_BYTE, schema_id) + avro_payload


def build_event_record(
    payload: dict[str, Any],
    schema_version: int = 1,
) -> dict[str, Any]:
    """Normalize an incoming HTTP JSON event dict into an Avro-ready record for V1 or V2."""
    event_id = payload.get("event_id") or str(uuid.uuid4())
    timestamp = payload.get("timestamp") or utc_now_iso()
    to_zone_id = payload.get("to_zone_id")
    if to_zone_id is None and payload.get("target_zone_id") is not None:
        to_zone_id = payload.get("target_zone_id")

    raw_items = payload.get("items")
    items = None
    if isinstance(raw_items, list):
        items = [
            {
                "product_id": str(item["product_id"]),
                "zone_id": str(item["zone_id"]),
                "quantity": int(item["quantity"]),
            }
            for item in raw_items
            if isinstance(item, dict)
        ]

    record: dict[str, Any] = {
        "event_id": str(event_id),
        "event_type": str(payload.get("event_type", "")),
        "timestamp": str(timestamp),
        "product_id": payload.get("product_id"),
        "zone_id": payload.get("zone_id"),
        "to_zone_id": to_zone_id,
        "quantity": payload.get("quantity"),
        "counted_quantity": payload.get("counted_quantity"),
        "order_id": payload.get("order_id"),
        "items": items,
    }

    if schema_version >= 2:
        record["supplier_id"] = payload.get("supplier_id")

    return record


def validate_producer_event(record: dict[str, Any]) -> None:
    """Lightweight producer-side validation for standard /events, /events/v1, /events/v2 routes."""
    event_type = record.get("event_type")
    if event_type not in VALID_EVENT_TYPES:
        raise ValueError(
            f"Unsupported event_type {event_type!r}; expected one of {sorted(VALID_EVENT_TYPES)}"
        )

    if event_type in (
        "PRODUCT_RECEIVED",
        "PRODUCT_SHIPPED",
        "PRODUCT_RESERVED",
        "PRODUCT_RELEASED",
    ):
        if not record.get("product_id") or not record.get("zone_id"):
            raise ValueError(f"{event_type} requires 'product_id' and 'zone_id'")
        qty = record.get("quantity")
        if isinstance(qty, bool) or not isinstance(qty, int) or qty <= 0:
            raise ValueError(f"{event_type} requires positive integer 'quantity'")

    elif event_type == "PRODUCT_MOVED":
        if not record.get("product_id") or not record.get("zone_id") or not record.get("to_zone_id"):
            raise ValueError("PRODUCT_MOVED requires 'product_id', 'zone_id', and 'to_zone_id'")
        if record["zone_id"] == record["to_zone_id"]:
            raise ValueError("PRODUCT_MOVED requires 'zone_id' != 'to_zone_id'")
        qty = record.get("quantity")
        if isinstance(qty, bool) or not isinstance(qty, int) or qty <= 0:
            raise ValueError("PRODUCT_MOVED requires positive integer 'quantity'")

    elif event_type == "INVENTORY_COUNTED":
        if not record.get("product_id") or not record.get("zone_id"):
            raise ValueError("INVENTORY_COUNTED requires 'product_id' and 'zone_id'")
        counted = (
            record.get("counted_quantity")
            if record.get("counted_quantity") is not None
            else record.get("quantity")
        )
        if isinstance(counted, bool) or not isinstance(counted, int) or counted < 0:
            raise ValueError("INVENTORY_COUNTED requires non-negative integer 'counted_quantity'")

    elif event_type == "ORDER_CREATED":
        if not record.get("order_id"):
            raise ValueError("ORDER_CREATED requires 'order_id'")
        items = record.get("items")
        if not isinstance(items, list) or not items:
            raise ValueError("ORDER_CREATED requires non-empty 'items'")
        for item in items:
            if item["quantity"] <= 0:
                raise ValueError("ORDER_CREATED item quantity must be > 0")

    elif event_type == "ORDER_COMPLETED":
        if not record.get("order_id"):
            raise ValueError("ORDER_COMPLETED requires 'order_id'")


def select_partition_key(record: dict[str, Any]) -> str:
    """Choose deterministic Kafka partition key: product_id -> order_id -> event_id."""
    if record.get("product_id"):
        return str(record["product_id"])
    if record.get("order_id"):
        return str(record["order_id"])
    return str(record.get("event_id", "unknown"))


class SchemaRegistryAvroSerializer:
    """Registers V1 (version 1) and V2 (version 2, BACKWARD) and serializes Avro payloads."""

    def __init__(
        self,
        schema_registry_url: str,
        subject: str,
        schema_v1_path: str,
        schema_v2_path: str,
    ) -> None:
        self.schema_registry_url = schema_registry_url.rstrip("/")
        self.subject = subject
        self.schema_v1_raw = Path(schema_v1_path).read_text(encoding="utf-8")
        self.schema_v2_raw = Path(schema_v2_path).read_text(encoding="utf-8")
        self.schema_v1_dict = json.loads(self.schema_v1_raw)
        self.schema_v2_dict = json.loads(self.schema_v2_raw)
        self._parsed_v1: Any = None
        self._parsed_v2: Any = None
        self.v1_schema_id: Optional[int] = None
        self.v2_schema_id: Optional[int] = None

    def initialize(self, max_attempts: int = 30, delay_seconds: float = 2.0) -> None:
        import fastavro
        import requests

        self._parsed_v1 = fastavro.parse_schema(self.schema_v1_dict)
        self._parsed_v2 = fastavro.parse_schema(self.schema_v2_dict)

        headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
        last_exc: Optional[Exception] = None

        for attempt in range(1, max_attempts + 1):
            try:
                existing_resp = requests.get(
                    f"{self.schema_registry_url}/subjects/{self.subject}/versions",
                    timeout=5,
                )
                existing_versions: list[int] = (
                    existing_resp.json() if existing_resp.status_code == 200 else []
                )

                # 1. Ensure V1 is registered as Version 1
                if 1 in existing_versions:
                    v1_meta = requests.get(
                        f"{self.schema_registry_url}/subjects/{self.subject}/versions/1",
                        timeout=5,
                    )
                    v1_meta.raise_for_status()
                    self.v1_schema_id = int(v1_meta.json()["id"])
                else:
                    r1 = requests.post(
                        f"{self.schema_registry_url}/subjects/{self.subject}/versions",
                        headers=headers,
                        json={"schema": json.dumps(self.schema_v1_dict)},
                        timeout=5,
                    )
                    r1.raise_for_status()
                    self.v1_schema_id = int(r1.json()["id"])

                # 2. Enforce BACKWARD compatibility on the subject
                rc = requests.put(
                    f"{self.schema_registry_url}/config/{self.subject}",
                    headers=headers,
                    json={"compatibility": "BACKWARD"},
                    timeout=5,
                )
                rc.raise_for_status()

                # 3. Verify V2 BACKWARD compatibility and ensure V2 is registered as Version 2
                if 2 in existing_versions:
                    v2_meta = requests.get(
                        f"{self.schema_registry_url}/subjects/{self.subject}/versions/2",
                        timeout=5,
                    )
                    v2_meta.raise_for_status()
                    self.v2_schema_id = int(v2_meta.json()["id"])
                else:
                    rcompat = requests.post(
                        f"{self.schema_registry_url}/compatibility/subjects/{self.subject}/versions/latest",
                        headers=headers,
                        json={"schema": json.dumps(self.schema_v2_dict)},
                        timeout=5,
                    )
                    rcompat.raise_for_status()
                    if not rcompat.json().get("is_compatible", False):
                        raise RuntimeError(
                            f"Schema V2 failed BACKWARD compatibility check: {rcompat.text}"
                        )

                    r2 = requests.post(
                        f"{self.schema_registry_url}/subjects/{self.subject}/versions",
                        headers=headers,
                        json={"schema": json.dumps(self.schema_v2_dict)},
                        timeout=5,
                    )
                    r2.raise_for_status()
                    self.v2_schema_id = int(r2.json()["id"])

                logger.info(
                    "Registered Avro schemas on subject=%s (BACKWARD): V1 id=%d, V2 id=%d",
                    self.subject,
                    self.v1_schema_id,
                    self.v2_schema_id,
                )
                return
            except Exception as exc:
                last_exc = exc
                logger.warning(
                    "Schema Registry init attempt %d/%d failed: %s",
                    attempt,
                    max_attempts,
                    exc,
                )
                time.sleep(delay_seconds)

        raise RuntimeError(
            f"Could not register V1/V2 schemas after {max_attempts} attempts: {last_exc}"
        )

    def serialize(self, record: dict[str, Any], schema_version: int) -> tuple[bytes, int]:
        import fastavro

        if schema_version == 1:
            if self.v1_schema_id is None or self._parsed_v1 is None:
                raise RuntimeError("V1 schema is not initialized")
            clean_record = {k: v for k, v in record.items() if k != "supplier_id"}
            buf = io.BytesIO()
            fastavro.schemaless_writer(buf, self._parsed_v1, clean_record)
            return pack_confluent_wire_format(self.v1_schema_id, buf.getvalue()), self.v1_schema_id

        if schema_version == 2:
            if self.v2_schema_id is None or self._parsed_v2 is None:
                raise RuntimeError("V2 schema is not initialized")
            clean_record = dict(record)
            clean_record.setdefault("supplier_id", None)
            buf = io.BytesIO()
            fastavro.schemaless_writer(buf, self._parsed_v2, clean_record)
            return pack_confluent_wire_format(self.v2_schema_id, buf.getvalue()), self.v2_schema_id

        raise ValueError(f"Unsupported schema_version: {schema_version} (expected 1 or 2)")

    def is_healthy(self) -> bool:
        import requests

        try:
            resp = requests.get(f"{self.schema_registry_url}/subjects", timeout=2)
            return resp.status_code == 200
        except Exception:
            return False

    def describe_subject(self) -> dict[str, Any]:
        import requests

        versions_resp = requests.get(
            f"{self.schema_registry_url}/subjects/{self.subject}/versions",
            timeout=5,
        )
        versions_resp.raise_for_status()
        versions = versions_resp.json()

        cfg_resp = requests.get(
            f"{self.schema_registry_url}/config/{self.subject}",
            timeout=5,
        )
        compatibility = cfg_resp.json().get("compatibilityLevel") if cfg_resp.ok else "UNKNOWN"

        return {
            "subject": self.subject,
            "compatibility": compatibility,
            "versions": versions,
            "v1_schema_id": self.v1_schema_id,
            "v2_schema_id": self.v2_schema_id,
        }
