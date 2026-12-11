from __future__ import annotations

from typing import Any, Callable, Optional

from .metrics import ConsumerMetrics
from .models import format_iso_utc


def evaluate_health(kafka_ok: bool, cassandra_ok: bool) -> tuple[int, dict[str, Any]]:
    """Pure health check evaluator: 200 OK only when both Kafka and Cassandra are reachable."""
    status_code = 200 if (kafka_ok and cassandra_ok) else 503
    payload = {
        "status": "ok" if status_code == 200 else "degraded",
        "service": "warehouse-consumer",
        "dependencies": {
            "kafka": "up" if kafka_ok else "down",
            "cassandra": "up" if cassandra_ok else "down",
        },
    }
    return status_code, payload


def create_http_app(
    repo: Any,
    metrics: ConsumerMetrics,
    kafka_health_fn: Callable[[], bool],
    cassandra_health_fn: Callable[[], bool],
) -> Any:
    """Create FastAPI app exposing /health, /metrics, and read-only state inspection endpoints."""
    from fastapi import FastAPI, HTTPException, Query
    from fastapi.responses import JSONResponse, Response

    app = FastAPI(
        title="Smart Warehouse Consumer Service",
        version="1.0.0",
    )

    @app.get("/health")
    def health() -> JSONResponse:
        kafka_ok = bool(kafka_health_fn())
        cassandra_ok = bool(cassandra_health_fn())
        status_code, body = evaluate_health(kafka_ok=kafka_ok, cassandra_ok=cassandra_ok)
        return JSONResponse(status_code=status_code, content=body)

    @app.get("/metrics")
    def prometheus_metrics() -> Response:
        body, content_type = metrics.render_prometheus()
        return Response(content=body, media_type=content_type)

    @app.get("/inventory/product/{product_id}")
    def get_product_inventory(
        product_id: str,
        cl: Optional[str] = Query(default=None, description="Optional Cassandra CL: ONE|QUORUM|ALL"),
    ) -> dict[str, Any]:
        try:
            total = repo.get_product_total(product_id, cl_name=cl)
            zones = repo.get_product_zones(product_id, cl_name=cl)
        except Exception as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        if total is None and not zones:
            raise HTTPException(status_code=404, detail=f"Product {product_id!r} not found")

        return {
            "product_id": product_id,
            "consistency_level": (cl or repo.config.cassandra_read_cl).upper(),
            "total_available": total.total_available if total else 0,
            "total_reserved": total.total_reserved if total else 0,
            "last_event_timestamp": (
                format_iso_utc(total.last_event_timestamp)
                if total and total.last_event_timestamp
                else None
            ),
            "zones": [
                {
                    "zone_id": z.zone_id,
                    "available_quantity": z.available_quantity,
                    "reserved_quantity": z.reserved_quantity,
                    "last_supplier_id": z.last_supplier_id,
                    "last_event_timestamp": (
                        format_iso_utc(z.last_event_timestamp)
                        if z.last_event_timestamp
                        else None
                    ),
                }
                for z in sorted(zones.values(), key=lambda x: x.zone_id)
            ],
        }

    @app.get("/inventory/zone/{zone_id}")
    def get_zone_inventory(
        zone_id: str,
        cl: Optional[str] = Query(default=None, description="Optional Cassandra CL: ONE|QUORUM|ALL"),
    ) -> dict[str, Any]:
        try:
            products = repo.get_zone_products(zone_id, cl_name=cl)
        except Exception as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        return {
            "zone_id": zone_id,
            "consistency_level": (cl or repo.config.cassandra_read_cl).upper(),
            "products": [
                {
                    "product_id": p.product_id,
                    "available_quantity": p.available_quantity,
                    "reserved_quantity": p.reserved_quantity,
                    "last_supplier_id": p.last_supplier_id,
                }
                for p in products
            ],
        }

    @app.get("/orders/{order_id}")
    def get_order(
        order_id: str,
        cl: Optional[str] = Query(default=None, description="Optional Cassandra CL: ONE|QUORUM|ALL"),
    ) -> dict[str, Any]:
        try:
            order = repo.get_order(order_id, cl_name=cl)
        except Exception as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        if order is None:
            raise HTTPException(status_code=404, detail=f"Order {order_id!r} not found")

        return {
            "order_id": order.order_id,
            "status": order.status,
            "items": [item.to_dict() for item in order.items],
            "last_event_timestamp": format_iso_utc(order.last_event_timestamp),
        }

    @app.get("/history/{product_id}")
    def get_history(
        product_id: str,
        limit: int = Query(default=50, ge=1, le=500),
        cl: Optional[str] = Query(default=None),
    ) -> dict[str, Any]:
        try:
            entries = repo.get_event_history(product_id, limit=limit, cl_name=cl)
        except Exception as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        return {
            "product_id": product_id,
            "consistency_level": (cl or repo.config.cassandra_read_cl).upper(),
            "events": entries,
        }

    @app.post("/debug/consistency-check")
    def consistency_check() -> dict[str, Any]:
        """Run ONE vs QUORUM vs ALL read+write probes against the 3-node Cassandra cluster."""
        return {
            "keyspace": repo.config.cassandra_keyspace,
            "default_read_cl": repo.config.cassandra_read_cl,
            "default_write_cl": repo.config.cassandra_write_cl,
            "results": repo.run_consistency_probe(("ONE", "QUORUM", "ALL")),
        }

    return app
