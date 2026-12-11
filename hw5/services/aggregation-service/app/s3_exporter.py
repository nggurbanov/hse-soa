from __future__ import annotations

import logging
from datetime import date
from typing import Any, Callable, Optional

from .config import Settings
from .models import ExportResult
from .postgres_repo import PostgresRepository
from .retry import retry_with_backoff

logger = logging.getLogger(__name__)


def build_s3_key(metric_date: date) -> str:
    """Build deterministic S3 object key: daily/YYYY-MM-DD/aggregates.parquet."""
    return f"daily/{metric_date.isoformat()}/aggregates.parquet"


def build_parquet_bytes(rows: list[dict[str, Any]]) -> bytes:
    """Serialize PostgreSQL daily aggregate rows into a Snappy-compressed Parquet buffer."""
    import pyarrow as pa  # type: ignore
    import pyarrow.parquet as pq  # type: ignore

    schema = pa.schema(
        [
            ("metric_date", pa.string()),
            ("metric_name", pa.string()),
            ("metric_value", pa.float64()),
            ("metadata_json", pa.string()),
            ("computed_at", pa.string()),
        ]
    )

    columns = {
        "metric_date": [str(r["metric_date"]) for r in rows],
        "metric_name": [str(r["metric_name"]) for r in rows],
        "metric_value": [float(r["metric_value"]) for r in rows],
        "metadata_json": [str(r["metadata_json"]) for r in rows],
        "computed_at": [str(r["computed_at"]) for r in rows],
    }

    table = pa.Table.from_pydict(columns, schema=schema)
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="snappy")
    return sink.getvalue().to_pybytes()


class S3ExportError(RuntimeError):
    """Raised when S3/MinIO export fails."""


class S3ParquetExporter:
    """Reads daily aggregates from PostgreSQL and writes Parquet files to MinIO S3."""

    def __init__(
        self,
        settings: Settings,
        postgres_repo: PostgresRepository,
        s3_client: Optional[Any] = None,
        parquet_builder: Callable[[list[dict[str, Any]]], bytes] = build_parquet_bytes,
    ) -> None:
        self.settings = settings
        self.postgres_repo = postgres_repo
        self._s3_client = s3_client
        self._parquet_builder = parquet_builder

    def _get_s3_client(self) -> Any:
        if self._s3_client is None:
            import boto3  # type: ignore
            from botocore.config import Config  # type: ignore

            self._s3_client = boto3.client(
                "s3",
                endpoint_url=self.settings.s3_endpoint_url,
                aws_access_key_id=self.settings.s3_access_key,
                aws_secret_access_key=self.settings.s3_secret_key,
                region_name=self.settings.s3_region,
                config=Config(
                    signature_version="s3v4",
                    s3={"addressing_style": "path"},
                    connect_timeout=5,
                    read_timeout=15,
                ),
            )
        return self._s3_client

    def _ensure_bucket(self) -> None:
        client = self._get_s3_client()
        try:
            client.head_bucket(Bucket=self.settings.s3_bucket)
        except Exception:
            try:
                client.create_bucket(Bucket=self.settings.s3_bucket)
                logger.info("Created S3 bucket '%s'", self.settings.s3_bucket)
            except Exception as exc:
                logger.debug("Bucket creation check note: %s", exc)

    def export_date(self, metric_date: date) -> ExportResult:
        """Export daily aggregates for metric_date from PostgreSQL into S3 Parquet (idempotent overwrite)."""
        rows = self.postgres_repo.fetch_daily_aggregates_for_export(metric_date)
        if not rows:
            raise S3ExportError(
                f"No aggregated metrics found in PostgreSQL for {metric_date.isoformat()}. "
                f"Run POST /aggregate?date={metric_date.isoformat()} first."
            )

        parquet_bytes = self._parquet_builder(rows)
        key = build_s3_key(metric_date)
        bucket = self.settings.s3_bucket
        s3_uri = f"s3://{bucket}/{key}"

        def _upload() -> None:
            self._ensure_bucket()
            self._get_s3_client().put_object(
                Bucket=bucket,
                Key=key,
                Body=parquet_bytes,
                ContentType="application/vnd.apache.parquet",
                Metadata={
                    "metric_date": metric_date.isoformat(),
                    "row_count": str(len(rows)),
                    "source": "postgres.daily_aggregates",
                },
            )

        retry_with_backoff(
            _upload,
            max_retries=self.settings.db_max_retries,
            base_delay=self.settings.db_retry_base_seconds,
            max_delay=self.settings.db_retry_max_seconds,
            label=f"s3.export({metric_date.isoformat()})",
        )

        logger.info(
            "Exported daily aggregates to S3 Parquet | date=%s s3_uri=%s rows=%d size_bytes=%d",
            metric_date.isoformat(),
            s3_uri,
            len(rows),
            len(parquet_bytes),
        )
        return ExportResult(
            metric_date=metric_date,
            bucket=bucket,
            key=key,
            s3_uri=s3_uri,
            rows=len(rows),
            size_bytes=len(parquet_bytes),
        )
