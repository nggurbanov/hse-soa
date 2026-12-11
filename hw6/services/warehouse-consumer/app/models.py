from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional


class EventType(str, Enum):
    PRODUCT_RECEIVED = "PRODUCT_RECEIVED"
    PRODUCT_SHIPPED = "PRODUCT_SHIPPED"
    PRODUCT_MOVED = "PRODUCT_MOVED"
    PRODUCT_RESERVED = "PRODUCT_RESERVED"
    PRODUCT_RELEASED = "PRODUCT_RELEASED"
    INVENTORY_COUNTED = "INVENTORY_COUNTED"
    ORDER_CREATED = "ORDER_CREATED"
    ORDER_COMPLETED = "ORDER_COMPLETED"


class EventValidationError(Exception):
    """Non-retriable domain or schema validation failure routed to DLQ."""

    def __init__(self, error_code: str, error_reason: str) -> None:
        super().__init__(error_reason)
        self.error_code = error_code
        self.error_reason = error_reason


class EventDeserializationError(EventValidationError):
    """Raised when a Kafka record cannot be deserialized from Avro / wire format."""

    def __init__(self, error_reason: str) -> None:
        super().__init__(error_code="DESERIALIZATION_ERROR", error_reason=error_reason)


class TransientStorageError(Exception):
    """Retriable Cassandra availability / timeout failure."""


def normalize_utc(dt: datetime) -> datetime:
    """Return a timezone-aware UTC datetime truncated to Cassandra millisecond precision."""
    if dt.tzinfo is None:
        aware = dt.replace(tzinfo=timezone.utc)
    else:
        aware = dt.astimezone(timezone.utc)
    ms_microsecond = (aware.microsecond // 1000) * 1000
    return aware.replace(microsecond=ms_microsecond)


def to_cassandra_timestamp(dt: datetime) -> datetime:
    """Convert to naive UTC datetime with millisecond precision for cassandra-driver."""
    return normalize_utc(dt).replace(tzinfo=None)


def utc_now() -> datetime:
    return normalize_utc(datetime.now(timezone.utc))


def format_iso_utc(dt: datetime) -> str:
    return normalize_utc(dt).isoformat().replace("+00:00", "Z")


def parse_iso_timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        return normalize_utc(value)
    if not isinstance(value, str) or not value.strip():
        raise EventValidationError("VALIDATION_ERROR", "Missing or empty event timestamp")
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise EventValidationError(
            "VALIDATION_ERROR", f"Invalid ISO-8601 timestamp: {value!r}"
        ) from exc
    return normalize_utc(parsed)


@dataclass(frozen=True)
class OrderItem:
    product_id: str
    zone_id: str
    quantity: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "product_id": self.product_id,
            "zone_id": self.zone_id,
            "quantity": self.quantity,
        }


@dataclass(frozen=True)
class WarehouseEvent:
    event_id: str
    event_type: EventType
    timestamp: datetime
    product_id: Optional[str] = None
    zone_id: Optional[str] = None
    to_zone_id: Optional[str] = None
    quantity: Optional[int] = None
    counted_quantity: Optional[int] = None
    order_id: Optional[str] = None
    items: tuple[OrderItem, ...] = ()
    supplier_id: Optional[str] = None
    schema_version: int = 1
    raw_payload: dict[str, Any] = field(default_factory=dict)


@dataclass
class ProductZoneState:
    product_id: str
    zone_id: str
    available_quantity: int
    reserved_quantity: int
    last_event_timestamp: Optional[datetime]
    last_supplier_id: Optional[str]
    updated_at: datetime


@dataclass
class ProductTotalState:
    product_id: str
    total_available: int
    total_reserved: int
    last_event_timestamp: Optional[datetime]
    updated_at: datetime


@dataclass
class ZoneProductState:
    zone_id: str
    product_id: str
    available_quantity: int
    reserved_quantity: int
    last_supplier_id: Optional[str]
    updated_at: datetime


@dataclass
class OrderState:
    order_id: str
    status: str
    items: list[OrderItem]
    last_event_timestamp: datetime
    updated_at: datetime


@dataclass
class EventHistoryEntry:
    product_id: str
    event_timestamp: datetime
    event_id: str
    event_type: str
    zone_id: Optional[str]
    to_zone_id: Optional[str]
    quantity: Optional[int]
    order_id: Optional[str]
    supplier_id: Optional[str]
    schema_version: int


@dataclass
class StateBatchMutation:
    product_zone_updates: list[ProductZoneState]
    product_total_updates: list[ProductTotalState]
    zone_product_updates: list[ZoneProductState]
    order_update: Optional[OrderState]
    history_entries: list[EventHistoryEntry]
    processed_event_id: str
    processed_event_type: str
    processed_at: datetime


@dataclass(frozen=True)
class ProcessingOutcome:
    status: str  # "APPLIED" | "DUPLICATE" | "OUT_OF_ORDER"
    event_id: str
    event_type: str
    schema_version: int
    detail: str = ""


def build_dlq_envelope(
    original_event: Any,
    error_reason: str,
    error_code: str,
    partition: int,
    offset: int,
    failed_at: Optional[datetime] = None,
) -> dict[str, Any]:
    """Construct the exact DLQ JSON payload required by the specification."""
    ts = format_iso_utc(failed_at or utc_now())
    return {
        "original_event": original_event,
        "error_reason": error_reason,
        "error_code": error_code,
        "failed_at": ts,
        "kafka_metadata": {
            "partition": partition,
            "offset": offset,
        },
    }
