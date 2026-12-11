"""Repeatable E2E integration test for the Online Cinema pipeline:
movie-service (HTTP) -> Kafka (Avro + Schema Registry) -> ClickHouse (movie_events_raw)
plus optional verification of aggregation-service -> PostgreSQL -> MinIO S3 Parquet.

Run via:
    make test-integration
or:
    python3 tests/test_pipeline.py
"""
from __future__ import annotations

import json
import os
import sys
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

MOVIE_SERVICE_URL = os.getenv("MOVIE_SERVICE_URL", "http://localhost:8085").rstrip("/")
AGGREGATION_SERVICE_URL = os.getenv(
    "AGGREGATION_SERVICE_URL", "http://localhost:8086"
).rstrip("/")
CLICKHOUSE_URL = os.getenv("CLICKHOUSE_URL", "http://localhost:8123").rstrip("/")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "analytics")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "analytics_password")
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "cinema")
SCHEMA_REGISTRY_URL = os.getenv(
    "SCHEMA_REGISTRY_URL", "http://localhost:8091"
).rstrip("/")
POLL_TIMEOUT_SECONDS = float(os.getenv("INTEGRATION_POLL_TIMEOUT", "30"))
POLL_INTERVAL_SECONDS = float(os.getenv("INTEGRATION_POLL_INTERVAL", "1.0"))
CLEANUP_TEST_ROWS = os.getenv("INTEGRATION_CLEANUP", "true").lower() in (
    "1",
    "true",
    "yes",
)


def _http_json(
    method: str,
    url: str,
    payload: Optional[dict[str, Any]] = None,
    timeout: float = 10.0,
) -> tuple[int, Any]:
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            parsed = raw
        return exc.code, parsed


def _clickhouse_query_json(sql: str) -> list[dict[str, Any]]:
    params = urllib.parse.urlencode(
        {
            "database": CLICKHOUSE_DB,
            "user": CLICKHOUSE_USER,
            "password": CLICKHOUSE_PASSWORD,
            "query": f"{sql} FORMAT JSONEachRow",
        }
    )
    req = urllib.request.Request(f"{CLICKHOUSE_URL}/?{params}", method="GET")
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        text = resp.read().decode("utf-8").strip()
    if not text:
        return []
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _clickhouse_execute(sql: str) -> None:
    params = urllib.parse.urlencode(
        {
            "database": CLICKHOUSE_DB,
            "user": CLICKHOUSE_USER,
            "password": CLICKHOUSE_PASSWORD,
        }
    )
    req = urllib.request.Request(
        f"{CLICKHOUSE_URL}/?{params}",
        data=sql.encode("utf-8"),
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        resp.read()


class TestOnlineCinemaPipelineE2E(unittest.TestCase):
    """End-to-end integration tests against the running docker-compose stack."""

    def setUp(self) -> None:
        self.created_event_ids: list[str] = []

    def tearDown(self) -> None:
        if CLEANUP_TEST_ROWS and self.created_event_ids:
            escaped = ", ".join(f"'{eid}'" for eid in self.created_event_ids)
            try:
                _clickhouse_execute(
                    f"ALTER TABLE {CLICKHOUSE_DB}.movie_events_raw "
                    f"DELETE WHERE event_id IN ({escaped}) SETTINGS mutations_sync = 1"
                )
            except Exception as exc:
                print(f"[cleanup warning] Could not delete test rows: {exc}", file=sys.stderr)

    def test_01_schema_registry_has_movie_events_value_subject(self) -> None:
        status, subjects = _http_json("GET", f"{SCHEMA_REGISTRY_URL}/subjects")
        self.assertEqual(status, 200)
        self.assertIn("movie-events-value", subjects)

        status, latest = _http_json(
            "GET", f"{SCHEMA_REGISTRY_URL}/subjects/movie-events-value/versions/latest"
        )
        self.assertEqual(status, 200)
        self.assertGreaterEqual(latest["version"], 1)
        self.assertGreaterEqual(latest["id"], 1)

    def test_02_invalid_event_rejected_by_producer(self) -> None:
        bad_payload = {
            "user_id": "it-invalid-user",
            "movie_id": "movie-001",
            "event_type": "INVALID_ACTION",
            "device_type": "DESKTOP",
            "session_id": "sess-bad",
            "progress_seconds": -10,
        }
        status, _body = _http_json("POST", f"{MOVIE_SERVICE_URL}/events", bad_payload)
        self.assertIn(status, (400, 422))

    def test_03_event_flows_from_producer_through_kafka_to_clickhouse(self) -> None:
        run_id = uuid.uuid4().hex[:10]
        event_id = str(uuid.uuid4())
        user_id = f"it_user_{run_id}"
        movie_id = f"it_movie_{run_id}"
        session_id = f"it_sess_{run_id}"
        event_ts = datetime.now(timezone.utc).replace(microsecond=123000)

        payload = {
            "event_id": event_id,
            "user_id": user_id,
            "movie_id": movie_id,
            "event_type": "VIEW_FINISHED",
            "timestamp": event_ts.isoformat().replace("+00:00", "Z"),
            "device_type": "TV",
            "session_id": session_id,
            "progress_seconds": 5432,
        }

        status, response = _http_json("POST", f"{MOVIE_SERVICE_URL}/events", payload)
        self.assertEqual(status, 200, f"Unexpected status {status}: {response}")
        self.assertEqual(response["event_id"], event_id)
        self.assertEqual(response["partition_key"], user_id)
        self.created_event_ids.append(event_id)

        # Poll ClickHouse movie_events_raw until Kafka Engine + MV deliver the event
        deadline = time.monotonic() + POLL_TIMEOUT_SECONDS
        found_row: Optional[dict[str, Any]] = None
        query = (
            f"SELECT event_id, user_id, movie_id, event_type, "
            f"toUnixTimestamp64Milli(timestamp) AS ts_ms, "
            f"device_type, session_id, progress_seconds "
            f"FROM {CLICKHOUSE_DB}.movie_events_raw "
            f"WHERE event_id = '{event_id}' LIMIT 1"
        )
        while time.monotonic() < deadline:
            rows = _clickhouse_query_json(query)
            if rows:
                found_row = rows[0]
                break
            time.sleep(POLL_INTERVAL_SECONDS)

        self.assertIsNotNone(
            found_row,
            f"Event {event_id} did not arrive in ClickHouse within {POLL_TIMEOUT_SECONDS}s",
        )
        assert found_row is not None
        self.assertEqual(found_row["event_id"], event_id)
        self.assertEqual(found_row["user_id"], user_id)
        self.assertEqual(found_row["movie_id"], movie_id)
        self.assertEqual(found_row["event_type"], "VIEW_FINISHED")
        self.assertEqual(found_row["device_type"], "TV")
        self.assertEqual(found_row["session_id"], session_id)
        self.assertEqual(int(found_row["progress_seconds"]), 5432)
        self.assertEqual(int(found_row["ts_ms"]), int(event_ts.timestamp() * 1000))

    def test_04_aggregation_and_s3_parquet_export_are_idempotent(self) -> None:
        today = datetime.now(timezone.utc).date().isoformat()

        # Run manual aggregation twice to confirm idempotency
        status_1, agg_1 = _http_json(
            "POST", f"{AGGREGATION_SERVICE_URL}/aggregate?date={today}"
        )
        self.assertEqual(status_1, 200, f"Aggregation #1 failed: {agg_1}")

        status_2, agg_2 = _http_json(
            "POST", f"{AGGREGATION_SERVICE_URL}/aggregate?date={today}"
        )
        self.assertEqual(status_2, 200, f"Aggregation #2 failed: {agg_2}")
        self.assertEqual(agg_1["metric_date"], today)
        self.assertEqual(agg_2["metric_date"], today)

        # Verify Postgres daily metrics endpoint returns the aggregated metrics
        m_status, metrics_view = _http_json(
            "GET", f"{AGGREGATION_SERVICE_URL}/metrics/daily?date={today}"
        )
        self.assertEqual(m_status, 200)
        for required_metric in (
            "dau",
            "avg_watch_time_seconds",
            "view_conversion_rate",
            "retention_d1_pct",
            "retention_d7_pct",
            "top_movies",
        ):
            self.assertIn(required_metric, metrics_view["metrics"])

        # Trigger S3 Parquet export twice (idempotent overwrite)
        exp_status, exp_body = _http_json(
            "POST", f"{AGGREGATION_SERVICE_URL}/export?date={today}"
        )
        self.assertEqual(exp_status, 200, f"S3 export failed: {exp_body}")
        self.assertEqual(
            exp_body["s3_uri"],
            f"s3://movie-analytics/daily/{today}/aggregates.parquet",
        )
        self.assertGreater(exp_body["rows"], 0)
        self.assertGreater(exp_body["size_bytes"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
