from __future__ import annotations

import copy
import logging
from typing import Any, Optional, Protocol

from .models import (
    EventHistoryEntry,
    EventType,
    EventValidationError,
    OrderItem,
    OrderState,
    ProcessingOutcome,
    ProductTotalState,
    ProductZoneState,
    StateBatchMutation,
    WarehouseEvent,
    ZoneProductState,
    normalize_utc,
    parse_iso_timestamp,
    utc_now,
)

logger = logging.getLogger("warehouse.processor")


class WarehouseRepository(Protocol):
    def is_event_processed(self, event_id: str) -> bool: ...

    def get_product_zones(self, product_id: str) -> dict[str, ProductZoneState]: ...

    def get_order(self, order_id: str) -> Optional[OrderState]: ...

    def apply_mutation_batch(self, mutation: StateBatchMutation) -> None: ...


def _require_non_empty_str(raw: dict[str, Any], field_name: str) -> str:
    value = raw.get(field_name)
    if not isinstance(value, str) or not value.strip():
        raise EventValidationError(
            "VALIDATION_ERROR",
            f"Missing or empty required field '{field_name}'",
        )
    return value.strip()


def _require_positive_int(raw: dict[str, Any], field_name: str) -> int:
    value = raw.get(field_name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise EventValidationError(
            "VALIDATION_ERROR",
            f"Field '{field_name}' must be an integer, got {value!r}",
        )
    if value <= 0:
        raise EventValidationError(
            "VALIDATION_ERROR",
            f"Invalid {field_name}: {value} (must be > 0)",
        )
    return value


def _require_non_negative_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise EventValidationError(
            "VALIDATION_ERROR",
            f"Field '{field_name}' must be an integer, got {value!r}",
        )
    if value < 0:
        raise EventValidationError(
            "VALIDATION_ERROR",
            f"Invalid {field_name}: {value} (must be >= 0)",
        )
    return value


def validate_and_parse_event(
    raw: dict[str, Any],
    schema_version: int = 1,
) -> WarehouseEvent:
    """Validate raw decoded event dict and return a typed WarehouseEvent.

    Explicitly supports both Avro V1 (no supplier_id -> None) and
    Avro V2 (optional supplier_id preserved).
    """
    if not isinstance(raw, dict):
        raise EventValidationError(
            "VALIDATION_ERROR",
            f"Event payload must be a JSON/Avro object, got {type(raw).__name__}",
        )

    event_id = _require_non_empty_str(raw, "event_id")
    raw_type = _require_non_empty_str(raw, "event_type")
    try:
        event_type = EventType(raw_type)
    except ValueError as exc:
        raise EventValidationError(
            "VALIDATION_ERROR",
            f"Unsupported event_type: {raw_type!r}",
        ) from exc

    timestamp = parse_iso_timestamp(raw.get("timestamp"))

    # Explicit Avro Schema Evolution handling (V1 vs V2):
    # - V1 schema does not define `supplier_id`, so it is explicitly None.
    # - V2 schema adds optional `supplier_id` (default null).
    if schema_version == 1:
        supplier_id: Optional[str] = None
    else:
        raw_supplier = raw.get("supplier_id")
        if raw_supplier is None:
            supplier_id = None
        elif isinstance(raw_supplier, str):
            supplier_id = raw_supplier.strip() or None
        else:
            raise EventValidationError(
                "VALIDATION_ERROR",
                f"Field 'supplier_id' must be a string or null, got {raw_supplier!r}",
            )

    product_id: Optional[str] = None
    zone_id: Optional[str] = None
    to_zone_id: Optional[str] = None
    quantity: Optional[int] = None
    counted_quantity: Optional[int] = None
    order_id: Optional[str] = None
    items: list[OrderItem] = []

    if event_type in (
        EventType.PRODUCT_RECEIVED,
        EventType.PRODUCT_SHIPPED,
        EventType.PRODUCT_RESERVED,
        EventType.PRODUCT_RELEASED,
    ):
        product_id = _require_non_empty_str(raw, "product_id")
        zone_id = _require_non_empty_str(raw, "zone_id")
        quantity = _require_positive_int(raw, "quantity")

    elif event_type == EventType.PRODUCT_MOVED:
        product_id = _require_non_empty_str(raw, "product_id")
        zone_id = _require_non_empty_str(raw, "zone_id")
        # Accept to_zone_id (canonical) or target_zone_id (alias)
        raw_to_zone = raw.get("to_zone_id") or raw.get("target_zone_id")
        if not isinstance(raw_to_zone, str) or not raw_to_zone.strip():
            raise EventValidationError(
                "VALIDATION_ERROR",
                "Missing or empty required field 'to_zone_id' for PRODUCT_MOVED",
            )
        to_zone_id = raw_to_zone.strip()
        if to_zone_id == zone_id:
            raise EventValidationError(
                "VALIDATION_ERROR",
                f"Source zone_id and destination to_zone_id must differ ({zone_id!r})",
            )
        quantity = _require_positive_int(raw, "quantity")

    elif event_type == EventType.INVENTORY_COUNTED:
        product_id = _require_non_empty_str(raw, "product_id")
        zone_id = _require_non_empty_str(raw, "zone_id")
        raw_counted = (
            raw.get("counted_quantity")
            if raw.get("counted_quantity") is not None
            else raw.get("quantity")
        )
        counted_quantity = _require_non_negative_int(raw_counted, "counted_quantity")
        quantity = counted_quantity

    elif event_type == EventType.ORDER_CREATED:
        order_id = _require_non_empty_str(raw, "order_id")
        raw_items = raw.get("items")
        if not isinstance(raw_items, list) or len(raw_items) == 0:
            raise EventValidationError(
                "VALIDATION_ERROR",
                "ORDER_CREATED requires a non-empty 'items' list",
            )
        for idx, item in enumerate(raw_items):
            if not isinstance(item, dict):
                raise EventValidationError(
                    "VALIDATION_ERROR",
                    f"Order item #{idx} must be an object",
                )
            item_pid = _require_non_empty_str(item, "product_id")
            item_zid = _require_non_empty_str(item, "zone_id")
            item_qty = _require_positive_int(item, "quantity")
            items.append(OrderItem(product_id=item_pid, zone_id=item_zid, quantity=item_qty))

    elif event_type == EventType.ORDER_COMPLETED:
        order_id = _require_non_empty_str(raw, "order_id")

    return WarehouseEvent(
        event_id=event_id,
        event_type=event_type,
        timestamp=timestamp,
        product_id=product_id,
        zone_id=zone_id,
        to_zone_id=to_zone_id,
        quantity=quantity,
        counted_quantity=counted_quantity,
        order_id=order_id,
        items=tuple(items),
        supplier_id=supplier_id,
        schema_version=schema_version,
        raw_payload=dict(raw),
    )


class WarehouseEventProcessor:
    """Deterministic event processor maintaining denormalized Cassandra tables."""

    def __init__(self, repo: WarehouseRepository) -> None:
        self.repo = repo

    @staticmethod
    def _is_stale(existing_ts: Any, incoming_ts: Any) -> bool:
        if existing_ts is None:
            return False
        return normalize_utc(incoming_ts) < normalize_utc(existing_ts)

    @staticmethod
    def _build_product_total(
        product_id: str,
        zones: dict[str, ProductZoneState],
        now: Any,
    ) -> ProductTotalState:
        total_available = sum(z.available_quantity for z in zones.values())
        total_reserved = sum(z.reserved_quantity for z in zones.values())
        timestamps = [
            normalize_utc(z.last_event_timestamp)
            for z in zones.values()
            if z.last_event_timestamp is not None
        ]
        max_ts = max(timestamps) if timestamps else None
        return ProductTotalState(
            product_id=product_id,
            total_available=total_available,
            total_reserved=total_reserved,
            last_event_timestamp=max_ts,
            updated_at=now,
        )

    @staticmethod
    def _to_zone_product(state: ProductZoneState) -> ZoneProductState:
        return ZoneProductState(
            zone_id=state.zone_id,
            product_id=state.product_id,
            available_quantity=state.available_quantity,
            reserved_quantity=state.reserved_quantity,
            last_supplier_id=state.last_supplier_id,
            updated_at=state.updated_at,
        )

    def process(self, event: WarehouseEvent) -> ProcessingOutcome:
        # 1. Idempotency check (at-least-once deduplication)
        if self.repo.is_event_processed(event.event_id):
            return ProcessingOutcome(
                status="DUPLICATE",
                event_id=event.event_id,
                event_type=event.event_type.value,
                schema_version=event.schema_version,
                detail="Event already present in processed_events",
            )

        now = utc_now()

        if event.event_type in (
            EventType.PRODUCT_RECEIVED,
            EventType.PRODUCT_SHIPPED,
            EventType.PRODUCT_RESERVED,
            EventType.PRODUCT_RELEASED,
            EventType.INVENTORY_COUNTED,
        ):
            mutation = self._process_single_zone_event(event, now)
        elif event.event_type == EventType.PRODUCT_MOVED:
            mutation = self._process_move_event(event, now)
        elif event.event_type == EventType.ORDER_CREATED:
            mutation = self._process_order_created(event, now)
        elif event.event_type == EventType.ORDER_COMPLETED:
            mutation = self._process_order_completed(event, now)
        else:
            raise EventValidationError(
                "VALIDATION_ERROR",
                f"Unhandled event_type: {event.event_type}",
            )

        if mutation is None:
            return ProcessingOutcome(
                status="OUT_OF_ORDER",
                event_id=event.event_id,
                event_type=event.event_type.value,
                schema_version=event.schema_version,
                detail="Stale event timestamp < last_event_timestamp; ignored without mutation",
            )

        self.repo.apply_mutation_batch(mutation)
        return ProcessingOutcome(
            status="APPLIED",
            event_id=event.event_id,
            event_type=event.event_type.value,
            schema_version=event.schema_version,
            detail="Applied atomically via Logged BATCH",
        )

    def _process_single_zone_event(
        self,
        event: WarehouseEvent,
        now: Any,
    ) -> Optional[StateBatchMutation]:
        assert event.product_id is not None and event.zone_id is not None
        zones = {
            zid: copy.copy(st)
            for zid, st in self.repo.get_product_zones(event.product_id).items()
        }
        cur = zones.get(event.zone_id) or ProductZoneState(
            product_id=event.product_id,
            zone_id=event.zone_id,
            available_quantity=0,
            reserved_quantity=0,
            last_event_timestamp=None,
            last_supplier_id=None,
            updated_at=now,
        )

        # Out-of-order protection via timestamp comparison
        if self._is_stale(cur.last_event_timestamp, event.timestamp):
            return None

        available = cur.available_quantity
        reserved = cur.reserved_quantity
        supplier = cur.last_supplier_id

        if event.event_type == EventType.PRODUCT_RECEIVED:
            assert event.quantity is not None
            available += event.quantity
            # Explicit V1 vs V2 supplier_id tracking:
            # V2 carries supplier_id -> saved; V1 has supplier_id=None -> preserves existing (None for new product)
            if event.schema_version >= 2 and event.supplier_id is not None:
                supplier = event.supplier_id

        elif event.event_type == EventType.PRODUCT_SHIPPED:
            assert event.quantity is not None
            if available < event.quantity:
                raise EventValidationError(
                    "INSUFFICIENT_STOCK",
                    f"Cannot ship {event.quantity} of {event.product_id} from {event.zone_id}: "
                    f"only {available} available",
                )
            available -= event.quantity

        elif event.event_type == EventType.PRODUCT_RESERVED:
            assert event.quantity is not None
            if available < event.quantity:
                raise EventValidationError(
                    "INSUFFICIENT_STOCK",
                    f"Cannot reserve {event.quantity} of {event.product_id} in {event.zone_id}: "
                    f"only {available} available",
                )
            available -= event.quantity
            reserved += event.quantity

        elif event.event_type == EventType.PRODUCT_RELEASED:
            assert event.quantity is not None
            if reserved < event.quantity:
                raise EventValidationError(
                    "INSUFFICIENT_RESERVED_STOCK",
                    f"Cannot release {event.quantity} of {event.product_id} in {event.zone_id}: "
                    f"only {reserved} reserved",
                )
            reserved -= event.quantity
            available += event.quantity

        elif event.event_type == EventType.INVENTORY_COUNTED:
            assert event.counted_quantity is not None
            available = event.counted_quantity

        updated_zone = ProductZoneState(
            product_id=event.product_id,
            zone_id=event.zone_id,
            available_quantity=available,
            reserved_quantity=reserved,
            last_event_timestamp=event.timestamp,
            last_supplier_id=supplier,
            updated_at=now,
        )
        zones[event.zone_id] = updated_zone
        product_total = self._build_product_total(event.product_id, zones, now)

        history = EventHistoryEntry(
            product_id=event.product_id,
            event_timestamp=event.timestamp,
            event_id=event.event_id,
            event_type=event.event_type.value,
            zone_id=event.zone_id,
            to_zone_id=None,
            quantity=event.counted_quantity
            if event.event_type == EventType.INVENTORY_COUNTED
            else event.quantity,
            order_id=None,
            supplier_id=event.supplier_id if event.schema_version >= 2 else None,
            schema_version=event.schema_version,
        )

        return StateBatchMutation(
            product_zone_updates=[updated_zone],
            product_total_updates=[product_total],
            zone_product_updates=[self._to_zone_product(updated_zone)],
            order_update=None,
            history_entries=[history],
            processed_event_id=event.event_id,
            processed_event_type=event.event_type.value,
            processed_at=now,
        )

    def _process_move_event(
        self,
        event: WarehouseEvent,
        now: Any,
    ) -> Optional[StateBatchMutation]:
        assert (
            event.product_id is not None
            and event.zone_id is not None
            and event.to_zone_id is not None
            and event.quantity is not None
        )
        zones = {
            zid: copy.copy(st)
            for zid, st in self.repo.get_product_zones(event.product_id).items()
        }
        src = zones.get(event.zone_id) or ProductZoneState(
            product_id=event.product_id,
            zone_id=event.zone_id,
            available_quantity=0,
            reserved_quantity=0,
            last_event_timestamp=None,
            last_supplier_id=None,
            updated_at=now,
        )
        dst = zones.get(event.to_zone_id) or ProductZoneState(
            product_id=event.product_id,
            zone_id=event.to_zone_id,
            available_quantity=0,
            reserved_quantity=0,
            last_event_timestamp=None,
            last_supplier_id=None,
            updated_at=now,
        )

        if self._is_stale(src.last_event_timestamp, event.timestamp) or self._is_stale(
            dst.last_event_timestamp, event.timestamp
        ):
            return None

        if src.available_quantity < event.quantity:
            raise EventValidationError(
                "INSUFFICIENT_STOCK",
                f"Cannot move {event.quantity} of {event.product_id} from {event.zone_id} "
                f"to {event.to_zone_id}: only {src.available_quantity} available",
            )

        updated_src = ProductZoneState(
            product_id=event.product_id,
            zone_id=event.zone_id,
            available_quantity=src.available_quantity - event.quantity,
            reserved_quantity=src.reserved_quantity,
            last_event_timestamp=event.timestamp,
            last_supplier_id=src.last_supplier_id,
            updated_at=now,
        )
        updated_dst = ProductZoneState(
            product_id=event.product_id,
            zone_id=event.to_zone_id,
            available_quantity=dst.available_quantity + event.quantity,
            reserved_quantity=dst.reserved_quantity,
            last_event_timestamp=event.timestamp,
            last_supplier_id=dst.last_supplier_id or src.last_supplier_id,
            updated_at=now,
        )
        zones[event.zone_id] = updated_src
        zones[event.to_zone_id] = updated_dst
        product_total = self._build_product_total(event.product_id, zones, now)

        history = EventHistoryEntry(
            product_id=event.product_id,
            event_timestamp=event.timestamp,
            event_id=event.event_id,
            event_type=event.event_type.value,
            zone_id=event.zone_id,
            to_zone_id=event.to_zone_id,
            quantity=event.quantity,
            order_id=None,
            supplier_id=event.supplier_id if event.schema_version >= 2 else None,
            schema_version=event.schema_version,
        )

        return StateBatchMutation(
            product_zone_updates=[updated_src, updated_dst],
            product_total_updates=[product_total],
            zone_product_updates=[
                self._to_zone_product(updated_src),
                self._to_zone_product(updated_dst),
            ],
            order_update=None,
            history_entries=[history],
            processed_event_id=event.event_id,
            processed_event_type=event.event_type.value,
            processed_at=now,
        )

    def _process_order_created(
        self,
        event: WarehouseEvent,
        now: Any,
    ) -> Optional[StateBatchMutation]:
        assert event.order_id is not None
        existing_order = self.repo.get_order(event.order_id)
        if existing_order is not None:
            if self._is_stale(existing_order.last_event_timestamp, event.timestamp):
                return None
            raise EventValidationError(
                "ORDER_ALREADY_EXISTS",
                f"Order {event.order_id} already exists with status {existing_order.status}",
            )

        # Load all referenced products' zones
        zones_by_product: dict[str, dict[str, ProductZoneState]] = {}
        for item in event.items:
            if item.product_id not in zones_by_product:
                zones_by_product[item.product_id] = {
                    zid: copy.copy(st)
                    for zid, st in self.repo.get_product_zones(item.product_id).items()
                }

        # Out-of-order check across all referenced (product_id, zone_id)
        for item in event.items:
            cur = zones_by_product[item.product_id].get(item.zone_id)
            if cur is not None and self._is_stale(cur.last_event_timestamp, event.timestamp):
                return None

        touched_zone_keys: set[tuple[str, str]] = set()
        history_agg: dict[str, tuple[list[str], int]] = {}

        # Apply all reservations in-memory (all-or-nothing validation)
        for item in event.items:
            p_zones = zones_by_product[item.product_id]
            cur = p_zones.get(item.zone_id) or ProductZoneState(
                product_id=item.product_id,
                zone_id=item.zone_id,
                available_quantity=0,
                reserved_quantity=0,
                last_event_timestamp=None,
                last_supplier_id=None,
                updated_at=now,
            )
            if cur.available_quantity < item.quantity:
                raise EventValidationError(
                    "INSUFFICIENT_STOCK",
                    f"Order {event.order_id}: cannot reserve {item.quantity} of "
                    f"{item.product_id} in {item.zone_id}: only {cur.available_quantity} available",
                )
            cur.available_quantity -= item.quantity
            cur.reserved_quantity += item.quantity
            cur.last_event_timestamp = event.timestamp
            cur.updated_at = now
            p_zones[item.zone_id] = cur
            touched_zone_keys.add((item.product_id, item.zone_id))

            z_list, qty_sum = history_agg.get(item.product_id, ([], 0))
            if item.zone_id not in z_list:
                z_list.append(item.zone_id)
            history_agg[item.product_id] = (z_list, qty_sum + item.quantity)

        product_zone_updates = [
            zones_by_product[pid][zid] for pid, zid in sorted(touched_zone_keys)
        ]
        zone_product_updates = [self._to_zone_product(st) for st in product_zone_updates]
        product_total_updates = [
            self._build_product_total(pid, p_zones, now)
            for pid, p_zones in sorted(zones_by_product.items())
        ]
        history_entries = [
            EventHistoryEntry(
                product_id=pid,
                event_timestamp=event.timestamp,
                event_id=event.event_id,
                event_type=event.event_type.value,
                zone_id=",".join(z_list),
                to_zone_id=None,
                quantity=qty_sum,
                order_id=event.order_id,
                supplier_id=event.supplier_id if event.schema_version >= 2 else None,
                schema_version=event.schema_version,
            )
            for pid, (z_list, qty_sum) in sorted(history_agg.items())
        ]

        order_state = OrderState(
            order_id=event.order_id,
            status="CREATED",
            items=list(event.items),
            last_event_timestamp=event.timestamp,
            updated_at=now,
        )

        return StateBatchMutation(
            product_zone_updates=product_zone_updates,
            product_total_updates=product_total_updates,
            zone_product_updates=zone_product_updates,
            order_update=order_state,
            history_entries=history_entries,
            processed_event_id=event.event_id,
            processed_event_type=event.event_type.value,
            processed_at=now,
        )

    def _process_order_completed(
        self,
        event: WarehouseEvent,
        now: Any,
    ) -> Optional[StateBatchMutation]:
        assert event.order_id is not None
        order = self.repo.get_order(event.order_id)
        if order is None:
            raise EventValidationError(
                "ORDER_NOT_FOUND",
                f"Cannot complete order {event.order_id}: order does not exist",
            )
        if self._is_stale(order.last_event_timestamp, event.timestamp):
            return None
        if order.status == "COMPLETED":
            raise EventValidationError(
                "INVALID_ORDER_STATE",
                f"Order {event.order_id} is already COMPLETED",
            )

        zones_by_product: dict[str, dict[str, ProductZoneState]] = {}
        for item in order.items:
            if item.product_id not in zones_by_product:
                zones_by_product[item.product_id] = {
                    zid: copy.copy(st)
                    for zid, st in self.repo.get_product_zones(item.product_id).items()
                }

        for item in order.items:
            cur = zones_by_product[item.product_id].get(item.zone_id)
            if cur is not None and self._is_stale(cur.last_event_timestamp, event.timestamp):
                return None

        touched_zone_keys: set[tuple[str, str]] = set()
        history_agg: dict[str, tuple[list[str], int]] = {}

        # Deduct reserved_quantity ONLY (available_quantity remains unchanged)
        for item in order.items:
            p_zones = zones_by_product[item.product_id]
            cur = p_zones.get(item.zone_id)
            if cur is None or cur.reserved_quantity < item.quantity:
                actual_res = 0 if cur is None else cur.reserved_quantity
                raise EventValidationError(
                    "INSUFFICIENT_RESERVED_STOCK",
                    f"Order {event.order_id}: cannot deduct {item.quantity} reserved of "
                    f"{item.product_id} in {item.zone_id}: only {actual_res} reserved",
                )
            cur.reserved_quantity -= item.quantity
            cur.last_event_timestamp = event.timestamp
            cur.updated_at = now
            p_zones[item.zone_id] = cur
            touched_zone_keys.add((item.product_id, item.zone_id))

            z_list, qty_sum = history_agg.get(item.product_id, ([], 0))
            if item.zone_id not in z_list:
                z_list.append(item.zone_id)
            history_agg[item.product_id] = (z_list, qty_sum + item.quantity)

        product_zone_updates = [
            zones_by_product[pid][zid] for pid, zid in sorted(touched_zone_keys)
        ]
        zone_product_updates = [self._to_zone_product(st) for st in product_zone_updates]
        product_total_updates = [
            self._build_product_total(pid, p_zones, now)
            for pid, p_zones in sorted(zones_by_product.items())
        ]
        history_entries = [
            EventHistoryEntry(
                product_id=pid,
                event_timestamp=event.timestamp,
                event_id=event.event_id,
                event_type=event.event_type.value,
                zone_id=",".join(z_list),
                to_zone_id=None,
                quantity=qty_sum,
                order_id=event.order_id,
                supplier_id=event.supplier_id if event.schema_version >= 2 else None,
                schema_version=event.schema_version,
            )
            for pid, (z_list, qty_sum) in sorted(history_agg.items())
        ]

        updated_order = OrderState(
            order_id=order.order_id,
            status="COMPLETED",
            items=list(order.items),
            last_event_timestamp=event.timestamp,
            updated_at=now,
        )

        return StateBatchMutation(
            product_zone_updates=product_zone_updates,
            product_total_updates=product_total_updates,
            zone_product_updates=zone_product_updates,
            order_update=updated_order,
            history_entries=history_entries,
            processed_event_id=event.event_id,
            processed_event_type=event.event_type.value,
            processed_at=now,
        )
