from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query

from .aggregator import AggregationPipeline
from .clickhouse_repo import ClickHouseRepository
from .config import Settings, load_settings
from .postgres_repo import PostgresRepository
from .s3_exporter import S3ExportError, S3ParquetExporter

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("aggregation-service")


def _parse_iso_date(value: Optional[str]) -> date:
    if not value:
        return datetime.now(timezone.utc).date()
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid date '{value}'. Expected YYYY-MM-DD.",
        ) from exc


def create_app(
    settings: Optional[Settings] = None,
    clickhouse_repo: Optional[ClickHouseRepository] = None,
    postgres_repo: Optional[PostgresRepository] = None,
    s3_exporter: Optional[S3ParquetExporter] = None,
    enable_scheduler: bool = True,
    run_startup_tasks: bool = True,
) -> FastAPI:
    cfg = settings or load_settings()
    ch_repo = clickhouse_repo or ClickHouseRepository(cfg)
    pg_repo = postgres_repo or PostgresRepository(cfg)
    exporter = s3_exporter or S3ParquetExporter(cfg, pg_repo)
    pipeline = AggregationPipeline(cfg, ch_repo, pg_repo, exporter)

    state: dict[str, Any] = {
        "scheduler": None,
        "bootstrap_task": None,
        "bootstrap_status": "disabled",
    }

    async def _startup_bootstrap() -> None:
        """Wait briefly for seeded events to land in ClickHouse, then backfill and export to S3."""
        state["bootstrap_status"] = "waiting_for_events"
        try:
            if cfg.startup_wait_seconds > 0:
                await asyncio.sleep(cfg.startup_wait_seconds)

            # Poll ClickHouse up to 45s until movie-service startup seed has been consumed
            raw_count = 0
            for _ in range(15):
                raw_count = await asyncio.to_thread(ch_repo.count_raw_events)
                if raw_count >= 100:
                    break
                await asyncio.sleep(3)

            state["bootstrap_status"] = "running_backfill"
            await asyncio.to_thread(pipeline.run_backfill, cfg.auto_backfill_days)

            today = datetime.now(timezone.utc).date()
            yesterday = today - timedelta(days=1)
            for export_day in (yesterday, today):
                try:
                    await asyncio.to_thread(exporter.export_date, export_day)
                except Exception as exc:
                    logger.warning(
                        "Startup S3 export skipped for %s: %s",
                        export_day.isoformat(),
                        exc,
                    )
            state["bootstrap_status"] = f"completed (raw_events={raw_count})"
            logger.info("Startup backfill + S3 export completed cleanly")
        except Exception as exc:
            state["bootstrap_status"] = f"failed: {exc}"
            logger.exception("Startup bootstrap failed: %s", exc)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        logging.getLogger().setLevel(cfg.log_level.upper())

        if run_startup_tasks:
            await asyncio.to_thread(pg_repo.run_migrations)

        if enable_scheduler:
            from apscheduler.schedulers.background import BackgroundScheduler  # type: ignore
            from apscheduler.triggers.cron import CronTrigger  # type: ignore
            from apscheduler.triggers.interval import IntervalTrigger  # type: ignore

            scheduler = BackgroundScheduler(timezone="UTC")
            scheduler.add_job(
                pipeline.run_scheduled_cycle,
                trigger=IntervalTrigger(seconds=cfg.aggregation_interval_seconds),
                id="periodic_aggregation",
                replace_existing=True,
                max_instances=1,
            )
            scheduler.add_job(
                pipeline.run_scheduled_export,
                trigger=CronTrigger(
                    hour=cfg.export_cron_hour,
                    minute=cfg.export_cron_minute,
                    timezone="UTC",
                ),
                id="daily_s3_parquet_export",
                replace_existing=True,
                max_instances=1,
            )
            scheduler.start()
            state["scheduler"] = scheduler
            logger.info(
                "APScheduler started | aggregation_interval=%ds daily_export=%02d:%02d UTC",
                cfg.aggregation_interval_seconds,
                cfg.export_cron_hour,
                cfg.export_cron_minute,
            )

        if run_startup_tasks and cfg.auto_backfill_on_startup:
            state["bootstrap_task"] = asyncio.create_task(_startup_bootstrap())

        try:
            yield
        finally:
            boot_task = state.get("bootstrap_task")
            if boot_task is not None and not boot_task.done():
                boot_task.cancel()
            sched = state.get("scheduler")
            if sched is not None:
                sched.shutdown(wait=False)

    app = FastAPI(
        title="Online Cinema — Aggregation & S3 Parquet Export Service",
        version="1.0.0",
        lifespan=lifespan,
    )

    @app.get("/health")
    def health() -> dict[str, Any]:
        ch_ok = ch_repo.ping()
        pg_ok = pg_repo.ping()
        sched = state.get("scheduler")
        overall = "ok" if (ch_ok and pg_ok) else "degraded"
        return {
            "status": overall,
            "service": cfg.service_name,
            "clickhouse": "ok" if ch_ok else "error",
            "postgres": "ok" if pg_ok else "error",
            "scheduler_running": bool(sched and sched.running),
            "aggregation_interval_seconds": cfg.aggregation_interval_seconds,
            "bootstrap_status": state["bootstrap_status"],
        }

    @app.post("/aggregate")
    def trigger_aggregation(
        target_date: Optional[str] = Query(default=None, alias="date"),
    ) -> dict[str, Any]:
        parsed_date = _parse_iso_date(target_date)
        try:
            result = pipeline.run_for_date(parsed_date, update_cohorts=True)
            return result.to_dict()
        except Exception as exc:
            logger.exception("Manual aggregation failed for %s: %s", parsed_date, exc)
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.post("/aggregate/backfill")
    def trigger_backfill(
        days: int = Query(default=14, ge=1, le=90),
        end_date: Optional[str] = Query(default=None),
    ) -> dict[str, Any]:
        parsed_end = _parse_iso_date(end_date) if end_date else None
        try:
            return pipeline.run_backfill(days=days, end_date=parsed_end)
        except Exception as exc:
            logger.exception("Backfill aggregation failed: %s", exc)
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.post("/export")
    def trigger_export(
        target_date: Optional[str] = Query(default=None, alias="date"),
    ) -> dict[str, Any]:
        parsed_date = _parse_iso_date(target_date)
        try:
            result = exporter.export_date(parsed_date)
            return result.to_dict()
        except S3ExportError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Exception as exc:
            logger.exception("S3 Parquet export failed for %s: %s", parsed_date, exc)
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.get("/metrics/daily")
    def get_daily_metrics(
        target_date: Optional[str] = Query(default=None, alias="date"),
    ) -> dict[str, Any]:
        parsed_date = _parse_iso_date(target_date)
        try:
            return pg_repo.fetch_daily_metrics_view(parsed_date)
        except Exception as exc:
            logger.exception("Failed fetching daily metrics for %s: %s", parsed_date, exc)
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    return app


app = create_app()
