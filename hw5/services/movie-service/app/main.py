from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import FastAPI, HTTPException

from .config import Settings, load_settings
from .generator import LiveEventGenerator, generate_cohort_history
from .models import (
    AvroValidationError,
    EventPublishResponse,
    LiveGeneratorStartRequest,
    MovieEventIn,
    SeedRequest,
    validate_record_against_avsc,
)
from .producer import KafkaEventProducer, KafkaPublishError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("movie-service")


def create_app(
    settings: Optional[Settings] = None,
    producer: Optional[KafkaEventProducer] = None,
) -> FastAPI:
    cfg = settings or load_settings()
    event_producer = producer or KafkaEventProducer(cfg)
    live_generator = LiveEventGenerator(event_producer)
    state: dict[str, Any] = {
        "auto_seed_task": None,
        "auto_seed_status": "disabled",
        "auto_seed_events": 0,
    }

    async def _run_startup_seed() -> None:
        state["auto_seed_status"] = "running"
        try:
            if cfg.auto_seed_delay_seconds > 0:
                await asyncio.sleep(cfg.auto_seed_delay_seconds)
            t0 = time.perf_counter()
            events = generate_cohort_history(
                days=cfg.auto_seed_days,
                users_per_day=cfg.auto_seed_users_per_day,
                seed=42,
            )
            count = await asyncio.to_thread(event_producer.publish_batch, events)
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
            state["auto_seed_events"] = count
            state["auto_seed_status"] = "completed"
            logger.info(
                "Startup historical seed complete | days=%d users_per_day=%d events=%d duration_ms=%.1f",
                cfg.auto_seed_days,
                cfg.auto_seed_users_per_day,
                count,
                elapsed_ms,
            )
        except Exception as exc:
            state["auto_seed_status"] = f"failed: {exc}"
            logger.exception("Startup historical seed failed: %s", exc)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        logging.getLogger().setLevel(cfg.log_level.upper())
        if not event_producer.is_ready():
            await asyncio.to_thread(event_producer.startup)
        if cfg.auto_seed_days > 0:
            state["auto_seed_task"] = asyncio.create_task(_run_startup_seed())
        try:
            yield
        finally:
            await live_generator.stop()
            seed_task = state.get("auto_seed_task")
            if seed_task is not None and not seed_task.done():
                seed_task.cancel()
            event_producer.shutdown()

    app = FastAPI(
        title="Online Cinema — Movie Event Producer Service",
        version="1.0.0",
        lifespan=lifespan,
    )

    @app.get("/health")
    def health() -> dict[str, Any]:
        reg = event_producer.registered_schema
        return {
            "status": "ok" if event_producer.is_ready() else "degraded",
            "service": cfg.service_name,
            "topic": cfg.kafka_topic,
            "kafka_brokers": cfg.kafka_bootstrap_servers,
            "schema_id": reg.schema_id if reg else None,
            "schema_version": reg.version if reg else None,
            "auto_seed_status": state["auto_seed_status"],
            "auto_seed_events": state["auto_seed_events"],
        }

    @app.post("/events", response_model=EventPublishResponse)
    def ingest_event(event: MovieEventIn) -> EventPublishResponse:
        try:
            validate_record_against_avsc(
                event.to_avro_record(), event_producer.schema_dict
            )
        except AvroValidationError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        try:
            meta = event_producer.publish_event(event)
        except KafkaPublishError as exc:
            logger.error("Failed to publish event %s: %s", event.event_id, exc)
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        return EventPublishResponse(
            event_id=event.event_id,
            status="published",
            topic=meta.topic,
            partition_key=meta.partition_key,
            timestamp=event.timestamp_iso(),
        )

    @app.post("/generator/seed")
    def seed_events(req: Optional[SeedRequest] = None) -> dict[str, Any]:
        params = req or SeedRequest()
        t0 = time.perf_counter()
        events = generate_cohort_history(
            days=params.days,
            users_per_day=params.users_per_day,
            seed=params.seed,
        )
        try:
            published = event_producer.publish_batch(events)
        except KafkaPublishError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        duration_ms = round((time.perf_counter() - t0) * 1000, 1)
        logger.info(
            "Manual seed completed | days=%d users_per_day=%d events=%d duration_ms=%.1f",
            params.days,
            params.users_per_day,
            published,
            duration_ms,
        )
        return {
            "status": "seeded",
            "days": params.days,
            "users_per_day": params.users_per_day,
            "cohorts_created": params.days,
            "events_published": published,
            "duration_ms": duration_ms,
        }

    @app.post("/generator/start")
    async def start_live_generator(
        req: Optional[LiveGeneratorStartRequest] = None,
    ) -> dict[str, Any]:
        params = req or LiveGeneratorStartRequest()
        started = live_generator.start(events_per_second=params.events_per_second)
        return {
            "status": "started" if started else "already_running",
            "events_per_second": live_generator.events_per_second,
            "total_emitted": live_generator.total_emitted,
        }

    @app.post("/generator/stop")
    async def stop_live_generator() -> dict[str, Any]:
        stopped = await live_generator.stop()
        return {
            "status": "stopped" if stopped else "not_running",
            "total_emitted": live_generator.total_emitted,
        }

    @app.get("/generator/status")
    def generator_status() -> dict[str, Any]:
        return {
            "live_running": live_generator.is_running,
            "events_per_second": live_generator.events_per_second,
            "total_live_emitted": live_generator.total_emitted,
            "auto_seed_status": state["auto_seed_status"],
            "auto_seed_events": state["auto_seed_events"],
        }

    return app


app = create_app()
