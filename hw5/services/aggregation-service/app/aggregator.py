from __future__ import annotations

import logging
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional

from .clickhouse_repo import ClickHouseRepository
from .config import Settings
from .models import DailyAggregationResult
from .postgres_repo import PostgresRepository
from .s3_exporter import S3ParquetExporter

logger = logging.getLogger(__name__)


class AggregationPipeline:
    """Orchestrates ClickHouse raw -> ClickHouse aggregates + PostgreSQL upserts + S3 Parquet export."""

    def __init__(
        self,
        settings: Settings,
        clickhouse_repo: ClickHouseRepository,
        postgres_repo: PostgresRepository,
        s3_exporter: S3ParquetExporter,
    ) -> None:
        self.settings = settings
        self.clickhouse_repo = clickhouse_repo
        self.postgres_repo = postgres_repo
        self.s3_exporter = s3_exporter

    def run_for_date(
        self,
        metric_date: date,
        update_cohorts: bool = True,
        cohort_as_of_date: Optional[date] = None,
    ) -> DailyAggregationResult:
        started_at = datetime.now(timezone.utc)
        t0 = time.perf_counter()
        logger.info(
            "Aggregation cycle started | date=%s start=%s",
            metric_date.isoformat(),
            started_at.isoformat(),
        )

        computed_at = datetime.now(timezone.utc)
        daily_metrics = self.clickhouse_repo.compute_daily_metrics(
            metric_date, computed_at=computed_at
        )
        top_movies = self.clickhouse_repo.compute_top_movies(
            metric_date,
            top_n=self.settings.top_movies_limit,
            computed_at=computed_at,
        )

        # Materialize daily aggregates into ClickHouse (for Grafana dashboards)
        self.clickhouse_repo.write_daily_metrics(daily_metrics)
        self.clickhouse_repo.write_top_movies(top_movies)

        cohorts_count = 0
        if update_cohorts:
            ref_date = cohort_as_of_date or max(
                metric_date, datetime.now(timezone.utc).date()
            )
            cohorts = self.clickhouse_repo.compute_retention_cohorts(
                as_of_date=ref_date, computed_at=computed_at
            )
            self.clickhouse_repo.write_retention_cohorts(cohorts)
            self.postgres_repo.upsert_retention_cohorts(cohorts)
            cohorts_count = len(cohorts)

        duration_ms = (time.perf_counter() - t0) * 1000.0
        result = DailyAggregationResult(
            metrics=daily_metrics,
            top_movies=top_movies,
            cohorts_updated=cohorts_count,
            records_processed=daily_metrics.total_events,
            duration_ms=duration_ms,
        )

        # Idempotent upsert into PostgreSQL
        self.postgres_repo.upsert_daily_result(result)

        ended_at = datetime.now(timezone.utc)
        logger.info(
            "Aggregation cycle finished | date=%s start=%s end=%s records_processed=%d "
            "dau=%d conversion_pct=%.2f avg_watch_s=%.2f retention_d1=%.2f retention_d7=%.2f "
            "top_movies=%d cohorts_updated=%d duration_ms=%.1f",
            metric_date.isoformat(),
            started_at.isoformat(),
            ended_at.isoformat(),
            result.records_processed,
            daily_metrics.dau,
            daily_metrics.view_conversion_rate,
            daily_metrics.avg_watch_time_seconds,
            daily_metrics.retention_d1_pct,
            daily_metrics.retention_d7_pct,
            len(top_movies),
            cohorts_count,
            duration_ms,
        )
        return result

    def run_backfill(
        self, days: int = 14, end_date: Optional[date] = None
    ) -> dict[str, Any]:
        target_end = end_date or datetime.now(timezone.utc).date()
        start_day = target_end - timedelta(days=days - 1)
        t0 = time.perf_counter()
        logger.info(
            "Backfill aggregation started | start_date=%s end_date=%s days=%d",
            start_day.isoformat(),
            target_end.isoformat(),
            days,
        )

        total_records = 0
        days_processed: list[str] = []
        for idx in range(days):
            current = start_day + timedelta(days=idx)
            res = self.run_for_date(current, update_cohorts=False)
            total_records += res.records_processed
            days_processed.append(current.isoformat())

        computed_at = datetime.now(timezone.utc)
        cohorts = self.clickhouse_repo.compute_retention_cohorts(
            as_of_date=target_end, computed_at=computed_at
        )
        self.clickhouse_repo.write_retention_cohorts(cohorts)
        self.postgres_repo.upsert_retention_cohorts(cohorts)

        duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        logger.info(
            "Backfill aggregation finished | days=%d total_records=%d cohort_cells=%d duration_ms=%.1f",
            days,
            total_records,
            len(cohorts),
            duration_ms,
        )
        return {
            "status": "backfilled",
            "start_date": start_day.isoformat(),
            "end_date": target_end.isoformat(),
            "days": days,
            "dates_processed": days_processed,
            "total_records_processed": total_records,
            "cohort_cells_updated": len(cohorts),
            "duration_ms": duration_ms,
        }

    def run_scheduled_cycle(self) -> None:
        today = datetime.now(timezone.utc).date()
        yesterday = today - timedelta(days=1)
        try:
            self.run_for_date(yesterday, update_cohorts=False)
            self.run_for_date(today, update_cohorts=True, cohort_as_of_date=today)
        except Exception as exc:
            logger.error("Scheduled aggregation cycle failed (will retry next interval): %s", exc)

    def run_scheduled_export(self) -> None:
        yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
        try:
            self.s3_exporter.export_date(yesterday)
        except Exception as exc:
            logger.error(
                "Scheduled S3 Parquet export for %s failed (will retry on next run): %s",
                yesterday.isoformat(),
                exc,
            )
