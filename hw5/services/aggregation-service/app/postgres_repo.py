from __future__ import annotations

import json
import logging
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, Optional

from .config import Settings
from .models import DailyAggregationResult, RetentionCohortRecord
from .retry import retry_with_backoff

logger = logging.getLogger(__name__)


UPSERT_DAILY_AGGREGATE_SQL = """
INSERT INTO daily_aggregates (metric_date, metric_name, metric_value, metadata, computed_at)
VALUES (%s, %s, %s, %s::jsonb, %s)
ON CONFLICT (metric_date, metric_name)
DO UPDATE SET
    metric_value = EXCLUDED.metric_value,
    metadata = EXCLUDED.metadata,
    computed_at = EXCLUDED.computed_at;
"""

UPSERT_TOP_MOVIE_SQL = """
INSERT INTO daily_top_movies (
    metric_date, rank, movie_id, views_count, finished_count,
    unique_viewers, avg_watch_time_seconds, computed_at
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (metric_date, rank)
DO UPDATE SET
    movie_id = EXCLUDED.movie_id,
    views_count = EXCLUDED.views_count,
    finished_count = EXCLUDED.finished_count,
    unique_viewers = EXCLUDED.unique_viewers,
    avg_watch_time_seconds = EXCLUDED.avg_watch_time_seconds,
    computed_at = EXCLUDED.computed_at;
"""

UPSERT_RETENTION_COHORT_SQL = """
INSERT INTO retention_cohorts_pg (
    cohort_date, day_offset, cohort_size, retained_users, retention_pct, computed_at
)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (cohort_date, day_offset)
DO UPDATE SET
    cohort_size = EXCLUDED.cohort_size,
    retained_users = EXCLUDED.retained_users,
    retention_pct = EXCLUDED.retention_pct,
    computed_at = EXCLUDED.computed_at;
"""


def build_daily_aggregate_rows(
    result: DailyAggregationResult,
) -> list[tuple[date, str, float, str, datetime]]:
    """Build normalized rows for idempotent upsert into PostgreSQL daily_aggregates."""
    m = result.metrics
    top_movies_payload = [
        {
            "rank": tm.rank,
            "movie_id": tm.movie_id,
            "views_count": tm.views_count,
            "finished_count": tm.finished_count,
            "unique_viewers": tm.unique_viewers,
            "avg_watch_time_seconds": tm.avg_watch_time_seconds,
        }
        for tm in result.top_movies
    ]
    return [
        (
            m.metric_date,
            "dau",
            float(m.dau),
            json.dumps({"total_events": m.total_events}),
            m.computed_at,
        ),
        (
            m.metric_date,
            "avg_watch_time_seconds",
            float(m.avg_watch_time_seconds),
            json.dumps({"view_finished_count": m.view_finished_count}),
            m.computed_at,
        ),
        (
            m.metric_date,
            "view_conversion_rate",
            float(m.view_conversion_rate),
            json.dumps(
                {
                    "view_started_count": m.view_started_count,
                    "view_finished_count": m.view_finished_count,
                }
            ),
            m.computed_at,
        ),
        (
            m.metric_date,
            "retention_d1_pct",
            float(m.retention_d1_pct),
            json.dumps(
                {
                    "prev_d1_users": m.prev_d1_users,
                    "retained_d1_users": m.retained_d1_users,
                }
            ),
            m.computed_at,
        ),
        (
            m.metric_date,
            "retention_d7_pct",
            float(m.retention_d7_pct),
            json.dumps(
                {
                    "prev_d7_users": m.prev_d7_users,
                    "retained_d7_users": m.retained_d7_users,
                }
            ),
            m.computed_at,
        ),
        (
            m.metric_date,
            "top_movies",
            float(len(result.top_movies)),
            json.dumps({"movies": top_movies_payload}),
            m.computed_at,
        ),
    ]


class PostgresRepository:
    """Manages PostgreSQL migrations, idempotent metric upserts, and S3 export reads."""

    def __init__(
        self,
        settings: Settings,
        connect_fn: Optional[Callable[[str], Any]] = None,
    ) -> None:
        self.settings = settings
        self._connect_fn = connect_fn

    def _connect(self) -> Any:
        if self._connect_fn is not None:
            return self._connect_fn(self.settings.postgres_dsn)
        import psycopg  # type: ignore

        return psycopg.connect(self.settings.postgres_dsn)

    def ping(self) -> bool:
        try:
            with self._connect() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    return cur.fetchone() is not None
        except Exception as exc:
            logger.warning("PostgreSQL health check failed: %s", exc)
            return False

    def run_migrations(self, migrations_dir: Optional[str] = None) -> list[str]:
        directory = Path(migrations_dir or self.settings.migrations_dir)
        sql_files = sorted(directory.glob("*.sql"))

        def _op() -> list[str]:
            applied: list[str] = []
            with self._connect() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS schema_migrations (
                            version VARCHAR(128) PRIMARY KEY,
                            applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                        );
                        """
                    )
                    cur.execute("SELECT version FROM schema_migrations")
                    existing = {row[0] for row in cur.fetchall()}

                    for sql_file in sql_files:
                        version = sql_file.name
                        if version in existing:
                            continue
                        ddl = sql_file.read_text(encoding="utf-8")
                        cur.execute(ddl)
                        cur.execute(
                            "INSERT INTO schema_migrations (version) VALUES (%s)",
                            (version,),
                        )
                        applied.append(version)
                conn.commit()
            return applied

        applied_versions = retry_with_backoff(
            _op,
            max_retries=max(self.settings.db_max_retries, 8),
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="postgres.run_migrations",
        )
        if applied_versions:
            logger.info("Applied PostgreSQL migrations: %s", applied_versions)
        else:
            logger.info("PostgreSQL schema migrations are already up to date")
        return applied_versions

    def upsert_daily_result(self, result: DailyAggregationResult) -> int:
        agg_rows = build_daily_aggregate_rows(result)

        def _op() -> int:
            with self._connect() as conn:
                with conn.cursor() as cur:
                    for row in agg_rows:
                        cur.execute(UPSERT_DAILY_AGGREGATE_SQL, row)

                    for tm in result.top_movies:
                        cur.execute(
                            UPSERT_TOP_MOVIE_SQL,
                            (
                                tm.metric_date,
                                tm.rank,
                                tm.movie_id,
                                tm.views_count,
                                tm.finished_count,
                                tm.unique_viewers,
                                tm.avg_watch_time_seconds,
                                tm.computed_at,
                            ),
                        )

                    cur.execute(
                        "DELETE FROM daily_top_movies WHERE metric_date = %s AND rank > %s",
                        (result.metrics.metric_date, len(result.top_movies)),
                    )
                conn.commit()
            return len(agg_rows)

        return retry_with_backoff(
            _op,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="postgres.upsert_daily_result",
        )

    def upsert_retention_cohorts(self, cohorts: list[RetentionCohortRecord]) -> int:
        if not cohorts:
            return 0

        def _op() -> int:
            with self._connect() as conn:
                with conn.cursor() as cur:
                    for item in cohorts:
                        cur.execute(
                            UPSERT_RETENTION_COHORT_SQL,
                            (
                                item.cohort_date,
                                item.day_offset,
                                item.cohort_size,
                                item.retained_users,
                                item.retention_pct,
                                item.computed_at,
                            ),
                        )
                conn.commit()
            return len(cohorts)

        return retry_with_backoff(
            _op,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="postgres.upsert_retention_cohorts",
        )

    def fetch_daily_aggregates_for_export(self, metric_date: date) -> list[dict[str, Any]]:
        """Read daily aggregates from PostgreSQL for S3 Parquet export."""

        def _op() -> list[dict[str, Any]]:
            with self._connect() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT metric_date, metric_name, metric_value, metadata, computed_at
                        FROM daily_aggregates
                        WHERE metric_date = %s
                        ORDER BY metric_name ASC
                        """,
                        (metric_date,),
                    )
                    rows = cur.fetchall()
            records: list[dict[str, Any]] = []
            for m_date, m_name, m_val, meta, computed_at in rows:
                meta_json = (
                    meta if isinstance(meta, str) else json.dumps(meta or {}, sort_keys=True)
                )
                records.append(
                    {
                        "metric_date": (
                            m_date.isoformat() if hasattr(m_date, "isoformat") else str(m_date)
                        ),
                        "metric_name": str(m_name),
                        "metric_value": float(m_val),
                        "metadata_json": meta_json,
                        "computed_at": (
                            computed_at.isoformat()
                            if hasattr(computed_at, "isoformat")
                            else str(computed_at)
                        ),
                    }
                )
            return records

        return retry_with_backoff(
            _op,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="postgres.fetch_daily_aggregates_for_export",
        )

    def fetch_daily_metrics_view(self, metric_date: date) -> dict[str, Any]:
        """Read daily metrics and top movies from PostgreSQL for HTTP API responses."""

        def _op() -> dict[str, Any]:
            with self._connect() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT metric_name, metric_value, metadata, computed_at
                        FROM daily_aggregates
                        WHERE metric_date = %s
                        ORDER BY metric_name ASC
                        """,
                        (metric_date,),
                    )
                    agg_rows = cur.fetchall()

                    cur.execute(
                        """
                        SELECT rank, movie_id, views_count, finished_count,
                               unique_viewers, avg_watch_time_seconds, computed_at
                        FROM daily_top_movies
                        WHERE metric_date = %s
                        ORDER BY rank ASC
                        """,
                        (metric_date,),
                    )
                    movie_rows = cur.fetchall()

            metrics: dict[str, Any] = {}
            for name, val, meta, computed_at in agg_rows:
                parsed_meta = json.loads(meta) if isinstance(meta, str) else (meta or {})
                metrics[str(name)] = {
                    "value": float(val),
                    "metadata": parsed_meta,
                    "computed_at": (
                        computed_at.isoformat()
                        if hasattr(computed_at, "isoformat")
                        else str(computed_at)
                    ),
                }

            top_movies = [
                {
                    "rank": int(rank),
                    "movie_id": str(movie_id),
                    "views_count": int(views),
                    "finished_count": int(finished),
                    "unique_viewers": int(uniq),
                    "avg_watch_time_seconds": float(avg_watch),
                }
                for rank, movie_id, views, finished, uniq, avg_watch, _ in movie_rows
            ]
            return {
                "date": metric_date.isoformat(),
                "metrics": metrics,
                "top_movies": top_movies,
            }

        return retry_with_backoff(
            _op,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="postgres.fetch_daily_metrics_view",
        )
