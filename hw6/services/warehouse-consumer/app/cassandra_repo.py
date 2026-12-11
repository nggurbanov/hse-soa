from __future__ import annotations

import json
import logging
import time
from typing import Any, Optional

from .config import ConsumerConfig
from .models import (
    OrderItem,
    OrderState,
    ProductTotalState,
    ProductZoneState,
    StateBatchMutation,
    TransientStorageError,
    ZoneProductState,
    normalize_utc,
    to_cassandra_timestamp,
    utc_now,
)

logger = logging.getLogger("warehouse.cassandra")


def resolve_consistency_level(name: str) -> Any:
    from cassandra import ConsistencyLevel

    mapping = {
        "ANY": ConsistencyLevel.ANY,
        "ONE": ConsistencyLevel.ONE,
        "TWO": ConsistencyLevel.TWO,
        "THREE": ConsistencyLevel.THREE,
        "QUORUM": ConsistencyLevel.QUORUM,
        "ALL": ConsistencyLevel.ALL,
        "LOCAL_QUORUM": ConsistencyLevel.LOCAL_QUORUM,
        "EACH_QUORUM": ConsistencyLevel.EACH_QUORUM,
        "LOCAL_ONE": ConsistencyLevel.LOCAL_ONE,
    }
    key = name.strip().upper()
    if key not in mapping:
        raise ValueError(f"Unsupported Cassandra consistency level: {name!r}")
    return mapping[key]


class CassandraWarehouseRepository:
    """Cassandra repository enforcing QUORUM reads/writes and atomic LOGGED BATCH mutations."""

    def __init__(self, config: ConsumerConfig) -> None:
        self.config = config
        self.cluster: Any = None
        self.session: Any = None
        self.read_cl: Any = None
        self.write_cl: Any = None
        self._stmts: dict[str, Any] = {}

    def connect(self, max_attempts: int = 30, delay_seconds: float = 3.0) -> None:
        from cassandra.cluster import Cluster
        from cassandra.policies import DCAwareRoundRobinPolicy, RetryPolicy

        self.read_cl = resolve_consistency_level(self.config.cassandra_read_cl)
        self.write_cl = resolve_consistency_level(self.config.cassandra_write_cl)

        last_exc: Optional[Exception] = None
        for attempt in range(1, max_attempts + 1):
            try:
                self.cluster = Cluster(
                    contact_points=self.config.cassandra_hosts,
                    port=self.config.cassandra_port,
                    load_balancing_policy=DCAwareRoundRobinPolicy(
                        local_dc=self.config.cassandra_dc
                    ),
                    default_retry_policy=RetryPolicy(),
                    protocol_version=4,
                    connect_timeout=5.0,
                )
                self.session = self.cluster.connect(self.config.cassandra_keyspace)
                self.session.default_timeout = 10.0
                self._prepare_statements()
                logger.info(
                    "Connected to Cassandra cluster hosts=%s dc=%s keyspace=%s read_cl=%s write_cl=%s",
                    self.config.cassandra_hosts,
                    self.config.cassandra_dc,
                    self.config.cassandra_keyspace,
                    self.config.cassandra_read_cl,
                    self.config.cassandra_write_cl,
                )
                return
            except Exception as exc:
                last_exc = exc
                logger.warning(
                    "Cassandra connection attempt %d/%d failed: %s",
                    attempt,
                    max_attempts,
                    exc,
                )
                self.close()
                time.sleep(delay_seconds)

        raise RuntimeError(
            f"Could not connect to Cassandra after {max_attempts} attempts: {last_exc}"
        )

    def _prepare_statements(self) -> None:
        assert self.session is not None
        self._stmts = {
            "select_processed": self.session.prepare(
                "SELECT event_id FROM processed_events WHERE event_id = ?"
            ),
            "select_product_zones": self.session.prepare(
                "SELECT product_id, zone_id, available_quantity, reserved_quantity, "
                "last_event_timestamp, last_supplier_id, updated_at "
                "FROM inventory_by_product_zone WHERE product_id = ?"
            ),
            "select_product_total": self.session.prepare(
                "SELECT product_id, total_available, total_reserved, last_event_timestamp, updated_at "
                "FROM inventory_by_product WHERE product_id = ?"
            ),
            "select_zone_products": self.session.prepare(
                "SELECT zone_id, product_id, available_quantity, reserved_quantity, "
                "last_supplier_id, updated_at "
                "FROM inventory_by_zone WHERE zone_id = ?"
            ),
            "select_order": self.session.prepare(
                "SELECT order_id, status, items_json, last_event_timestamp, updated_at "
                "FROM orders_by_id WHERE order_id = ?"
            ),
            "select_history": self.session.prepare(
                "SELECT product_id, event_timestamp, event_id, event_type, zone_id, to_zone_id, "
                "quantity, order_id, supplier_id, schema_version "
                "FROM event_history WHERE product_id = ? LIMIT ?"
            ),
            "upsert_product_zone": self.session.prepare(
                "INSERT INTO inventory_by_product_zone "
                "(product_id, zone_id, available_quantity, reserved_quantity, "
                "last_event_timestamp, last_supplier_id, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)"
            ),
            "upsert_product_total": self.session.prepare(
                "INSERT INTO inventory_by_product "
                "(product_id, total_available, total_reserved, last_event_timestamp, updated_at) "
                "VALUES (?, ?, ?, ?, ?)"
            ),
            "upsert_zone_product": self.session.prepare(
                "INSERT INTO inventory_by_zone "
                "(zone_id, product_id, available_quantity, reserved_quantity, "
                "last_supplier_id, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?)"
            ),
            "upsert_order": self.session.prepare(
                "INSERT INTO orders_by_id "
                "(order_id, status, items_json, last_event_timestamp, updated_at) "
                "VALUES (?, ?, ?, ?, ?)"
            ),
            "insert_history": self.session.prepare(
                "INSERT INTO event_history "
                "(product_id, event_timestamp, event_id, event_type, zone_id, to_zone_id, "
                "quantity, order_id, supplier_id, schema_version) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            "insert_processed": self.session.prepare(
                "INSERT INTO processed_events (event_id, event_type, processed_at) "
                "VALUES (?, ?, ?)"
            ),
            "upsert_probe": self.session.prepare(
                "INSERT INTO consistency_probe (probe_id, value, updated_at) VALUES (?, ?, ?)"
            ),
            "select_probe": self.session.prepare(
                "SELECT probe_id, value, updated_at FROM consistency_probe WHERE probe_id = ?"
            ),
        }

    def close(self) -> None:
        if self.cluster is not None:
            try:
                self.cluster.shutdown()
            except Exception:
                pass
            self.cluster = None
            self.session = None

    def ping(self) -> bool:
        if self.session is None:
            return False
        try:
            self.session.execute("SELECT now() FROM system.local", timeout=2.0)
            return True
        except Exception as exc:
            logger.warning("Cassandra health ping failed: %s", exc)
            return False

    def is_event_processed(self, event_id: str) -> bool:
        assert self.session is not None
        try:
            bound = self._stmts["select_processed"].bind((event_id,))
            bound.consistency_level = self.read_cl
            row = self.session.execute(bound).one()
            return row is not None
        except Exception as exc:
            raise TransientStorageError(f"Cassandra read failed (processed_events): {exc}") from exc

    def get_product_zones(
        self,
        product_id: str,
        cl_name: Optional[str] = None,
    ) -> dict[str, ProductZoneState]:
        assert self.session is not None
        try:
            bound = self._stmts["select_product_zones"].bind((product_id,))
            bound.consistency_level = (
                resolve_consistency_level(cl_name) if cl_name else self.read_cl
            )
            rows = self.session.execute(bound)
            result: dict[str, ProductZoneState] = {}
            for row in rows:
                result[row.zone_id] = ProductZoneState(
                    product_id=row.product_id,
                    zone_id=row.zone_id,
                    available_quantity=row.available_quantity,
                    reserved_quantity=row.reserved_quantity,
                    last_event_timestamp=(
                        normalize_utc(row.last_event_timestamp)
                        if row.last_event_timestamp is not None
                        else None
                    ),
                    last_supplier_id=row.last_supplier_id,
                    updated_at=normalize_utc(row.updated_at) if row.updated_at else utc_now(),
                )
            return result
        except Exception as exc:
            raise TransientStorageError(
                f"Cassandra read failed (inventory_by_product_zone): {exc}"
            ) from exc

    def get_product_total(
        self,
        product_id: str,
        cl_name: Optional[str] = None,
    ) -> Optional[ProductTotalState]:
        assert self.session is not None
        try:
            bound = self._stmts["select_product_total"].bind((product_id,))
            bound.consistency_level = (
                resolve_consistency_level(cl_name) if cl_name else self.read_cl
            )
            row = self.session.execute(bound).one()
            if row is None:
                return None
            return ProductTotalState(
                product_id=row.product_id,
                total_available=row.total_available,
                total_reserved=row.total_reserved,
                last_event_timestamp=(
                    normalize_utc(row.last_event_timestamp)
                    if row.last_event_timestamp is not None
                    else None
                ),
                updated_at=normalize_utc(row.updated_at) if row.updated_at else utc_now(),
            )
        except Exception as exc:
            raise TransientStorageError(
                f"Cassandra read failed (inventory_by_product): {exc}"
            ) from exc

    def get_zone_products(
        self,
        zone_id: str,
        cl_name: Optional[str] = None,
    ) -> list[ZoneProductState]:
        assert self.session is not None
        try:
            bound = self._stmts["select_zone_products"].bind((zone_id,))
            bound.consistency_level = (
                resolve_consistency_level(cl_name) if cl_name else self.read_cl
            )
            rows = self.session.execute(bound)
            return [
                ZoneProductState(
                    zone_id=row.zone_id,
                    product_id=row.product_id,
                    available_quantity=row.available_quantity,
                    reserved_quantity=row.reserved_quantity,
                    last_supplier_id=row.last_supplier_id,
                    updated_at=normalize_utc(row.updated_at) if row.updated_at else utc_now(),
                )
                for row in rows
            ]
        except Exception as exc:
            raise TransientStorageError(
                f"Cassandra read failed (inventory_by_zone): {exc}"
            ) from exc

    def get_order(
        self,
        order_id: str,
        cl_name: Optional[str] = None,
    ) -> Optional[OrderState]:
        assert self.session is not None
        try:
            bound = self._stmts["select_order"].bind((order_id,))
            bound.consistency_level = (
                resolve_consistency_level(cl_name) if cl_name else self.read_cl
            )
            row = self.session.execute(bound).one()
            if row is None:
                return None
            raw_items = json.loads(row.items_json) if row.items_json else []
            items = [
                OrderItem(
                    product_id=item["product_id"],
                    zone_id=item["zone_id"],
                    quantity=int(item["quantity"]),
                )
                for item in raw_items
            ]
            return OrderState(
                order_id=row.order_id,
                status=row.status,
                items=items,
                last_event_timestamp=normalize_utc(row.last_event_timestamp),
                updated_at=normalize_utc(row.updated_at) if row.updated_at else utc_now(),
            )
        except Exception as exc:
            raise TransientStorageError(f"Cassandra read failed (orders_by_id): {exc}") from exc

    def get_event_history(
        self,
        product_id: str,
        limit: int = 50,
        cl_name: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        assert self.session is not None
        try:
            bound = self._stmts["select_history"].bind((product_id, limit))
            bound.consistency_level = (
                resolve_consistency_level(cl_name) if cl_name else self.read_cl
            )
            rows = self.session.execute(bound)
            return [
                {
                    "product_id": r.product_id,
                    "event_timestamp": normalize_utc(r.event_timestamp)
                    .isoformat()
                    .replace("+00:00", "Z"),
                    "event_id": r.event_id,
                    "event_type": r.event_type,
                    "zone_id": r.zone_id,
                    "to_zone_id": r.to_zone_id,
                    "quantity": r.quantity,
                    "order_id": r.order_id,
                    "supplier_id": r.supplier_id,
                    "schema_version": r.schema_version,
                }
                for r in rows
            ]
        except Exception as exc:
            raise TransientStorageError(f"Cassandra read failed (event_history): {exc}") from exc

    def apply_mutation_batch(self, mutation: StateBatchMutation) -> None:
        """Apply all denormalized table updates + processed_events in one LOGGED BATCH (QUORUM)."""
        assert self.session is not None
        from cassandra.query import BatchStatement, BatchType

        batch = BatchStatement(
            batch_type=BatchType.LOGGED,
            consistency_level=self.write_cl,
        )

        for pz in mutation.product_zone_updates:
            batch.add(
                self._stmts["upsert_product_zone"],
                (
                    pz.product_id,
                    pz.zone_id,
                    pz.available_quantity,
                    pz.reserved_quantity,
                    to_cassandra_timestamp(pz.last_event_timestamp)
                    if pz.last_event_timestamp is not None
                    else None,
                    pz.last_supplier_id,
                    to_cassandra_timestamp(pz.updated_at),
                ),
            )

        for pt in mutation.product_total_updates:
            batch.add(
                self._stmts["upsert_product_total"],
                (
                    pt.product_id,
                    pt.total_available,
                    pt.total_reserved,
                    to_cassandra_timestamp(pt.last_event_timestamp)
                    if pt.last_event_timestamp is not None
                    else None,
                    to_cassandra_timestamp(pt.updated_at),
                ),
            )

        for zp in mutation.zone_product_updates:
            batch.add(
                self._stmts["upsert_zone_product"],
                (
                    zp.zone_id,
                    zp.product_id,
                    zp.available_quantity,
                    zp.reserved_quantity,
                    zp.last_supplier_id,
                    to_cassandra_timestamp(zp.updated_at),
                ),
            )

        if mutation.order_update is not None:
            order = mutation.order_update
            batch.add(
                self._stmts["upsert_order"],
                (
                    order.order_id,
                    order.status,
                    json.dumps([item.to_dict() for item in order.items]),
                    to_cassandra_timestamp(order.last_event_timestamp),
                    to_cassandra_timestamp(order.updated_at),
                ),
            )

        for h in mutation.history_entries:
            batch.add(
                self._stmts["insert_history"],
                (
                    h.product_id,
                    to_cassandra_timestamp(h.event_timestamp),
                    h.event_id,
                    h.event_type,
                    h.zone_id,
                    h.to_zone_id,
                    h.quantity,
                    h.order_id,
                    h.supplier_id,
                    h.schema_version,
                ),
            )

        batch.add(
            self._stmts["insert_processed"],
            (
                mutation.processed_event_id,
                mutation.processed_event_type,
                to_cassandra_timestamp(mutation.processed_at),
            ),
        )

        try:
            self.session.execute(batch)
        except Exception as exc:
            raise TransientStorageError(f"Cassandra LOGGED BATCH failed: {exc}") from exc

    def run_consistency_probe(self, levels: tuple[str, ...] = ("ONE", "QUORUM", "ALL")) -> dict[str, Any]:
        """Execute write & read probes for ONE, QUORUM, ALL to demonstrate RF=3 fault tolerance."""
        assert self.session is not None
        results: dict[str, Any] = {}
        now = to_cassandra_timestamp(utc_now())

        for level_name in levels:
            cl = resolve_consistency_level(level_name)
            probe_id = f"cl-probe-{level_name.lower()}"
            probe_val = f"ok-{int(time.time())}"
            entry: dict[str, Any] = {"write_ok": False, "read_ok": False}

            try:
                w_bound = self._stmts["upsert_probe"].bind((probe_id, probe_val, now))
                w_bound.consistency_level = cl
                self.session.execute(w_bound, timeout=5.0)
                entry["write_ok"] = True
            except Exception as exc:
                entry["write_error"] = f"{type(exc).__name__}: {exc}"

            try:
                r_bound = self._stmts["select_probe"].bind((probe_id,))
                r_bound.consistency_level = cl
                row = self.session.execute(r_bound, timeout=5.0).one()
                entry["read_ok"] = True
                entry["read_value"] = row.value if row else None
            except Exception as exc:
                entry["read_error"] = f"{type(exc).__name__}: {exc}"

            results[level_name] = entry

        return results
