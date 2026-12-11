from __future__ import annotations

import logging
from datetime import date, datetime, timezone
from typing import Any, Optional

from .config import Settings
from .models import DailyMetricsRecord, RetentionCohortRecord, TopMovieRecord
from .retry import retry_with_backoff

logger = logging.getLogger(__name__)


# =============================================================================
# ClickHouse Analytical SQL Queries (aggregate & window functions on raw events)
# =============================================================================

DAILY_METRICS_SQL = """
SELECT
    uniqExact(user_id) AS dau,
    if(
        isFinite(avgIf(progress_seconds, event_type = 'VIEW_FINISHED')),
        round(avgIf(progress_seconds, event_type = 'VIEW_FINISHED'), 2),
        0.0
    ) AS avg_watch_time_seconds,
    countIf(event_type = 'VIEW_STARTED') AS view_started_count,
    countIf(event_type = 'VIEW_FINISHED') AS view_finished_count,
    if(
        countIf(event_type = 'VIEW_STARTED') > 0,
        round(countIf(event_type = 'VIEW_FINISHED') * 100.0 / countIf(event_type = 'VIEW_STARTED'), 2),
        0.0
    ) AS view_conversion_rate,
    count() AS total_events
FROM {db}.movie_events_raw
WHERE toDate(timestamp) = toDate(%(metric_date)s)
"""

RETENTION_D1_D7_SQL = """
WITH
    prev_d1 AS (
        SELECT DISTINCT user_id
        FROM {db}.movie_events_raw
        WHERE toDate(timestamp) = subtractDays(toDate(%(metric_date)s), 1)
    ),
    prev_d7 AS (
        SELECT DISTINCT user_id
        FROM {db}.movie_events_raw
        WHERE toDate(timestamp) = subtractDays(toDate(%(metric_date)s), 7)
    ),
    curr_day AS (
        SELECT DISTINCT user_id
        FROM {db}.movie_events_raw
        WHERE toDate(timestamp) = toDate(%(metric_date)s)
    )
SELECT
    (SELECT count() FROM prev_d1) AS prev_d1_users,
    (SELECT count() FROM prev_d1 WHERE user_id IN (SELECT user_id FROM curr_day)) AS retained_d1_users,
    (SELECT count() FROM prev_d7) AS prev_d7_users,
    (SELECT count() FROM prev_d7 WHERE user_id IN (SELECT user_id FROM curr_day)) AS retained_d7_users
"""

TOP_MOVIES_SQL = """
SELECT
    row_number() OVER (
        ORDER BY views_count DESC, unique_viewers DESC, movie_id ASC
    ) AS rank,
    movie_id,
    views_count,
    finished_count,
    unique_viewers,
    avg_watch_time_seconds
FROM (
    SELECT
        movie_id,
        countIf(event_type = 'VIEW_STARTED') AS views_count,
        countIf(event_type = 'VIEW_FINISHED') AS finished_count,
        uniqExactIf(user_id, event_type = 'VIEW_STARTED') AS unique_viewers,
        if(
            isFinite(avgIf(progress_seconds, event_type = 'VIEW_FINISHED')),
            round(avgIf(progress_seconds, event_type = 'VIEW_FINISHED'), 2),
            0.0
        ) AS avg_watch_time_seconds
    FROM {db}.movie_events_raw
    WHERE toDate(timestamp) = toDate(%(metric_date)s)
      AND event_type IN ('VIEW_STARTED', 'VIEW_FINISHED')
    GROUP BY movie_id
    HAVING views_count > 0
)
ORDER BY rank ASC
LIMIT %(top_n)s
"""

RETENTION_COHORTS_SQL = """
WITH
    user_days AS (
        SELECT DISTINCT
            user_id,
            toDate(timestamp) AS activity_date
        FROM {db}.movie_events_raw
        WHERE toDate(timestamp) <= toDate(%(as_of_date)s)
    ),
    user_cohorts AS (
        SELECT
            user_id,
            activity_date,
            min(activity_date) OVER (PARTITION BY user_id) AS cohort_date
        FROM user_days
    ),
    cohort_sizes AS (
        SELECT
            cohort_date,
            uniqExact(user_id) AS cohort_size
        FROM user_cohorts
        WHERE activity_date = cohort_date
        GROUP BY cohort_date
    ),
    retained AS (
        SELECT
            cohort_date,
            toUInt8(greatest(0, dateDiff('day', cohort_date, activity_date))) AS day_offset,
            uniqExact(user_id) AS retained_users
        FROM user_cohorts
        WHERE dateDiff('day', cohort_date, activity_date) BETWEEN 0 AND 7
        GROUP BY cohort_date, day_offset
    )
SELECT
    c.cohort_date AS cohort_date,
    d.day_offset AS day_offset,
    c.cohort_size AS cohort_size,
    coalesce(r.retained_users, 0) AS retained_users,
    round(
        if(c.cohort_size > 0, coalesce(r.retained_users, 0) * 100.0 / c.cohort_size, 0.0),
        2
    ) AS retention_pct
FROM cohort_sizes AS c
CROSS JOIN (
    SELECT toUInt8(number) AS day_offset FROM numbers(8)
) AS d
LEFT JOIN retained AS r
    ON c.cohort_date = r.cohort_date AND d.day_offset = r.day_offset
WHERE addDays(c.cohort_date, d.day_offset) <= toDate(%(as_of_date)s)
ORDER BY c.cohort_date ASC, d.day_offset ASC
"""


def build_query(template: str, db: str) -> str:
    """Substitute validated ClickHouse database identifier into an analytical query template."""
    if not db or not db.replace("_", "").isalnum():
        raise ValueError(f"Unsafe ClickHouse database identifier: {db!r}")
    return template.format(db=db)


class ClickHouseRepository:
    """Reads raw cinema events from ClickHouse and materializes aggregate tables for Grafana."""

    def __init__(self, settings: Settings, client: Optional[Any] = None) -> None:
        self.settings = settings
        self._client = client

    def _get_client(self) -> Any:
        if self._client is None:
            import clickhouse_connect  # type: ignore

            self._client = clickhouse_connect.get_client(
                host=self.settings.clickhouse_host,
                port=self.settings.clickhouse_port,
                username=self.settings.clickhouse_user,
                password=self.settings.clickhouse_password,
                database=self.settings.clickhouse_db,
            )
        return self._client

    def ping(self) -> bool:
        try:
            res = self._get_client().query("SELECT 1")
            return bool(res.result_rows)
        except Exception as exc:
            logger.warning("ClickHouse health check failed: %s", exc)
            return False

    def count_raw_events(self) -> int:
        def _op() -> int:
            sql = f"SELECT count() FROM {self.settings.clickhouse_db}.movie_events_raw"
            res = self._get_client().query(sql)
            return int(res.result_rows[0][0]) if res.result_rows else 0

        return retry_with_backoff(
            _op,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="clickhouse.count_raw_events",
        )

    def compute_daily_metrics(
        self, metric_date: date, computed_at: Optional[datetime] = None
    ) -> DailyMetricsRecord:
        now = computed_at or datetime.now(timezone.utc)
        date_str = metric_date.isoformat()

        def _op() -> DailyMetricsRecord:
            client = self._get_client()
            daily_res = client.query(
                build_query(DAILY_METRICS_SQL, self.settings.clickhouse_db),
                parameters={"metric_date": date_str},
            )
            ret_res = client.query(
                build_query(RETENTION_D1_D7_SQL, self.settings.clickhouse_db),
                parameters={"metric_date": date_str},
            )

            if daily_res.result_rows:
                (
                    dau,
                    avg_watch,
                    started,
                    finished,
                    conversion,
                    total_events,
                ) = daily_res.result_rows[0]
            else:
                dau, avg_watch, started, finished, conversion, total_events = (
                    0,
                    0.0,
                    0,
                    0,
                    0.0,
                    0,
                )

            if ret_res.result_rows:
                prev_d1, ret_d1, prev_d7, ret_d7 = ret_res.result_rows[0]
            else:
                prev_d1, ret_d1, prev_d7, ret_d7 = 0, 0, 0, 0

            prev_d1 = int(prev_d1 or 0)
            ret_d1 = int(ret_d1 or 0)
            prev_d7 = int(prev_d7 or 0)
            ret_d7 = int(ret_d7 or 0)

            retention_d1_pct = (
                round(ret_d1 * 100.0 / prev_d1, 2) if prev_d1 > 0 else 0.0
            )
            retention_d7_pct = (
                round(ret_d7 * 100.0 / prev_d7, 2) if prev_d7 > 0 else 0.0
            )

            return DailyMetricsRecord(
                metric_date=metric_date,
                dau=int(dau or 0),
                avg_watch_time_seconds=float(avg_watch or 0.0),
                view_started_count=int(started or 0),
                view_finished_count=int(finished or 0),
                view_conversion_rate=float(conversion or 0.0),
                retention_d1_pct=retention_d1_pct,
                retention_d7_pct=retention_d7_pct,
                total_events=int(total_events or 0),
                computed_at=now,
                prev_d1_users=prev_d1,
                retained_d1_users=ret_d1,
                prev_d7_users=prev_d7,
                retained_d7_users=ret_d7,
            )

        return retry_with_backoff(
            _op,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="clickhouse.compute_daily_metrics",
        )

    def compute_top_movies(
        self,
        metric_date: date,
        top_n: int = 10,
        computed_at: Optional[datetime] = None,
    ) -> list[TopMovieRecord]:
        now = computed_at or datetime.now(timezone.utc)
        date_str = metric_date.isoformat()

        def _op() -> list[TopMovieRecord]:
            res = self._get_client().query(
                build_query(TOP_MOVIES_SQL, self.settings.clickhouse_db),
                parameters={"metric_date": date_str, "top_n": int(top_n)},
            )
            records: list[TopMovieRecord] = []
            for row in res.result_rows:
                rank, movie_id, views, finished, uniq_viewers, avg_watch = row
                records.append(
                    TopMovieRecord(
                        metric_date=metric_date,
                        rank=int(rank),
                        movie_id=str(movie_id),
                        views_count=int(views),
                        finished_count=int(finished),
                        unique_viewers=int(uniq_viewers),
                        avg_watch_time_seconds=float(avg_watch or 0.0),
                        computed_at=now,
                    )
                )
            return records

        return retry_with_backoff(
            _op,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="clickhouse.compute_top_movies",
        )

    def compute_retention_cohorts(
        self, as_of_date: date, computed_at: Optional[datetime] = None
    ) -> list[RetentionCohortRecord]:
        now = computed_at or datetime.now(timezone.utc)
        date_str = as_of_date.isoformat()

        def _op() -> list[RetentionCohortRecord]:
            res = self._get_client().query(
                build_query(RETENTION_COHORTS_SQL, self.settings.clickhouse_db),
                parameters={"as_of_date": date_str},
            )
            cohorts: list[RetentionCohortRecord] = []
            for row in res.result_rows:
                cohort_dt, offset, cohort_size, retained_users, retention_pct = row
                if isinstance(cohort_dt, datetime):
                    cohort_date = cohort_dt.date()
                elif isinstance(cohort_dt, date):
                    cohort_date = cohort_dt
                else:
                    cohort_date = date.fromisoformat(str(cohort_dt))
                cohorts.append(
                    RetentionCohortRecord(
                        cohort_date=cohort_date,
                        day_offset=int(offset),
                        cohort_size=int(cohort_size),
                        retained_users=int(retained_users),
                        retention_pct=float(retention_pct),
                        computed_at=now,
                    )
                )
            return cohorts

        return retry_with_backoff(
            _op,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="clickhouse.compute_retention_cohorts",
        )

    def write_daily_metrics(self, record: DailyMetricsRecord) -> None:
        def _op() -> None:
            self._get_client().insert(
                f"{self.settings.clickhouse_db}.daily_metrics",
                [
                    [
                        record.metric_date,
                        record.dau,
                        record.avg_watch_time_seconds,
                        record.view_started_count,
                        record.view_finished_count,
                        record.view_conversion_rate,
                        record.retention_d1_pct,
                        record.retention_d7_pct,
                        record.total_events,
                        record.computed_at,
                    ]
                ],
                column_names=[
                    "metric_date",
                    "dau",
                    "avg_watch_time_seconds",
                    "view_started_count",
                    "view_finished_count",
                    "view_conversion_rate",
                    "retention_d1_pct",
                    "retention_d7_pct",
                    "total_events",
                    "computed_at",
                ],
            )

        retry_with_backoff(
            _op,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="clickhouse.write_daily_metrics",
        )

    def write_top_movies(self, records: list[TopMovieRecord]) -> None:
        if not records:
            return

        def _op() -> None:
            rows = [
                [
                    r.metric_date,
                    r.rank,
                    r.movie_id,
                    r.views_count,
                    r.finished_count,
                    r.unique_viewers,
                    r.avg_watch_time_seconds,
                    r.computed_at,
                ]
                for r in records
            ]
            self._get_client().insert(
                f"{self.settings.clickhouse_db}.daily_top_movies",
                rows,
                column_names=[
                    "metric_date",
                    "rank",
                    "movie_id",
                    "views_count",
                    "finished_count",
                    "unique_viewers",
                    "avg_watch_time_seconds",
                    "computed_at",
                ],
            )

        retry_with_backoff(
            _op,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="clickhouse.write_top_movies",
        )

    def write_retention_cohorts(self, records: list[RetentionCohortRecord]) -> None:
        if not records:
            return

        def _op() -> None:
            rows = [
                [
                    r.cohort_date,
                    r.day_offset,
                    r.cohort_size,
                    r.retained_users,
                    r.retention_pct,
                    r.computed_at,
                ]
                for r in records
            ]
            self._get_client().insert(
                f"{self.settings.clickhouse_db}.retention_cohorts",
                rows,
                column_names=[
                    "cohort_date",
                    "day_offset",
                    "cohort_size",
                    "retained_users",
                    "retention_pct",
                    "computed_at",
                ],
            )

        retry_with_backoff(
            _op,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label="clickhouse.write_retention_cohorts",
        )
