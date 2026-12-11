from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from typing import Any


@dataclass(frozen=True)
class DailyMetricsRecord:
    metric_date: date
    dau: int
    avg_watch_time_seconds: float
    view_started_count: int
    view_finished_count: int
    view_conversion_rate: float
    retention_d1_pct: float
    retention_d7_pct: float
    total_events: int
    computed_at: datetime
    prev_d1_users: int = 0
    retained_d1_users: int = 0
    prev_d7_users: int = 0
    retained_d7_users: int = 0

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["metric_date"] = self.metric_date.isoformat()
        payload["computed_at"] = self.computed_at.isoformat()
        return payload


@dataclass(frozen=True)
class TopMovieRecord:
    metric_date: date
    rank: int
    movie_id: str
    views_count: int
    finished_count: int
    unique_viewers: int
    avg_watch_time_seconds: float
    computed_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric_date": self.metric_date.isoformat(),
            "rank": self.rank,
            "movie_id": self.movie_id,
            "views_count": self.views_count,
            "finished_count": self.finished_count,
            "unique_viewers": self.unique_viewers,
            "avg_watch_time_seconds": self.avg_watch_time_seconds,
            "computed_at": self.computed_at.isoformat(),
        }


@dataclass(frozen=True)
class RetentionCohortRecord:
    cohort_date: date
    day_offset: int
    cohort_size: int
    retained_users: int
    retention_pct: float
    computed_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "cohort_date": self.cohort_date.isoformat(),
            "day_offset": self.day_offset,
            "cohort_size": self.cohort_size,
            "retained_users": self.retained_users,
            "retention_pct": self.retention_pct,
            "computed_at": self.computed_at.isoformat(),
        }


@dataclass(frozen=True)
class DailyAggregationResult:
    metrics: DailyMetricsRecord
    top_movies: list[TopMovieRecord] = field(default_factory=list)
    cohorts_updated: int = 0
    records_processed: int = 0
    duration_ms: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric_date": self.metrics.metric_date.isoformat(),
            "metrics": self.metrics.to_dict(),
            "top_movies": [m.to_dict() for m in self.top_movies],
            "cohorts_updated": self.cohorts_updated,
            "records_processed": self.records_processed,
            "duration_ms": round(self.duration_ms, 2),
        }


@dataclass(frozen=True)
class ExportResult:
    metric_date: date
    bucket: str
    key: str
    s3_uri: str
    rows: int
    size_bytes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": "exported",
            "date": self.metric_date.isoformat(),
            "bucket": self.bucket,
            "key": self.key,
            "s3_uri": self.s3_uri,
            "rows": self.rows,
            "size_bytes": self.size_bytes,
        }
