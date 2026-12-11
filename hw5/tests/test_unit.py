"""Offline unit test suite for SOA Homework 5 (runs locally without Docker, Kafka, ClickHouse, or pyarrow).

Covers:
1. Avro schema contract & Confluent wire-format framing.
2. MovieEvent Pydantic + Avro validation (valid & invalid cases, timestamp normalization).
3. Kafka partition key selection (`user_id`) & exponential backoff retry.
4. Synthetic session & 14-day cohort generator invariants:
   - VIEW_STARTED always precedes VIEW_PAUSED / VIEW_RESUMED / VIEW_FINISHED
   - progress_seconds strictly increases across playback events
   - 14 distinct daily cohorts with returning users across Day 1..Day 7
5. FastAPI TestClient tests for movie-service & aggregation-service HTTP APIs.
6. ClickHouse analytical SQL templates (aggregate & window functions), Postgres idempotent
   upsert row builder, S3 Parquet key/upload idempotency, and retry logic.
7. Static verification of ClickHouse DDL, Grafana dashboard (zero raw-table queries!),
   Grafana provisioning, and docker-compose.yml structure.
"""
from __future__ import annotations

import importlib.util
import json
import random
import struct
import sys
import types
import unittest
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import yaml
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
MOVIE_SVC_DIR = ROOT / "services" / "movie-service"
AGG_SVC_DIR = ROOT / "services" / "aggregation-service"


def _load_package(alias: str, pkg_dir: Path) -> types.ModuleType:
    """Import a service `app` directory under a unique package name to avoid `app` collisions."""
    if alias in sys.modules:
        return sys.modules[alias]

    pkg = types.ModuleType(alias)
    pkg.__path__ = [str(pkg_dir)]  # type: ignore[attr-defined]
    pkg.__package__ = alias
    sys.modules[alias] = pkg

    for py_file in sorted(pkg_dir.glob("*.py")):
        if py_file.name == "__init__.py":
            continue
        mod_name = f"{alias}.{py_file.stem}"
        if mod_name in sys.modules:
            setattr(pkg, py_file.stem, sys.modules[mod_name])
            continue
        spec = importlib.util.spec_from_file_location(mod_name, py_file)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        module.__package__ = alias
        sys.modules[mod_name] = module
        spec.loader.exec_module(module)
        setattr(pkg, py_file.stem, module)
    return pkg


movie_pkg = _load_package("movie_svc_app", MOVIE_SVC_DIR / "app")
agg_pkg = _load_package("agg_svc_app", AGG_SVC_DIR / "app")


# ---------------------------------------------------------------------------
# Lightweight mocks for offline testing
# ---------------------------------------------------------------------------
class FakeKafkaMessage:
    def __init__(self, topic: str, partition: int, offset: int) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset


class FakeKafkaProducer:
    def __init__(self, fail_times: int = 0) -> None:
        self.records: list[dict[str, Any]] = []
        self.fail_times = fail_times
        self.attempts = 0

    def produce(
        self,
        topic: str,
        key: bytes,
        value: bytes,
        on_delivery: Any = None,
    ) -> None:
        self.attempts += 1
        if self.attempts <= self.fail_times:
            if on_delivery:
                on_delivery("broker temporarily unavailable", None)
            return
        self.records.append({"topic": topic, "key": key, "value": value})
        if on_delivery:
            on_delivery(None, FakeKafkaMessage(topic, partition=1, offset=len(self.records) - 1))

    def poll(self, _timeout: float = 0.0) -> int:
        return 0

    def flush(self, _timeout: float = 10.0) -> int:
        return 0


class FakeClickHouseResult:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.result_rows = rows


class FakeClickHouseClient:
    def __init__(self) -> None:
        self.queries: list[tuple[str, Any]] = []
        self.inserts: list[dict[str, Any]] = []

    def query(self, sql: str, parameters: Any = None) -> FakeClickHouseResult:
        self.queries.append((sql, parameters))
        if sql.strip() == "SELECT 1":
            return FakeClickHouseResult([(1,)])
        if "prev_d1" in sql:
            return FakeClickHouseResult([(40, 24, 30, 9)])
        if "row_number() OVER" in sql:
            return FakeClickHouseResult(
                [
                    (1, "movie-001", 120, 88, 95, 6420.5),
                    (2, "movie-002", 95, 64, 79, 5900.0),
                ]
            )
        if "user_cohorts" in sql:
            return FakeClickHouseResult(
                [
                    (date(2026, 12, 1), 0, 30, 30, 100.0),
                    (date(2026, 12, 1), 1, 30, 19, 63.33),
                    (date(2026, 12, 1), 7, 30, 8, 26.67),
                ]
            )
        if sql.strip().startswith("SELECT count()"):
            return FakeClickHouseResult([(500,)])
        # DAILY_METRICS_SQL
        return FakeClickHouseResult([(45, 6150.25, 110, 77, 70.0, 420)])

    def insert(
        self, table: str, data: list[list[Any]], column_names: list[str]
    ) -> None:
        self.inserts.append({"table": table, "rows": data, "columns": column_names})


class FakePostgresStore:
    """In-memory PostgreSQL emulator supporting migrations and idempotent ON CONFLICT upserts."""

    def __init__(self) -> None:
        self.migrations: set[str] = set()
        self.daily_aggregates: dict[tuple[date, str], tuple[float, str, datetime]] = {}
        self.daily_top_movies: dict[tuple[date, int], tuple[Any, ...]] = {}
        self.retention_cohorts: dict[tuple[date, int], tuple[Any, ...]] = {}
        self.executed_sql: list[str] = []

    def connect(self, _dsn: str) -> "FakePostgresConnection":
        return FakePostgresConnection(self)


class FakePostgresCursor:
    def __init__(self, store: FakePostgresStore) -> None:
        self.store = store
        self._rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> "FakePostgresCursor":
        return self

    def __exit__(self, *_args: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self.store.executed_sql.append(sql)
        normalized = " ".join(sql.split())
        if normalized == "SELECT 1":
            self._rows = [(1,)]
        elif normalized.startswith("SELECT version FROM schema_migrations"):
            self._rows = [(v,) for v in sorted(self.store.migrations)]
        elif normalized.startswith("INSERT INTO schema_migrations"):
            self.store.migrations.add(params[0])
        elif normalized.startswith("INSERT INTO daily_aggregates"):
            m_date, m_name, m_val, meta_json, comp_at = params
            self.store.daily_aggregates[(m_date, m_name)] = (m_val, meta_json, comp_at)
        elif normalized.startswith("INSERT INTO daily_top_movies"):
            m_date, rank = params[0], params[1]
            self.store.daily_top_movies[(m_date, rank)] = params[2:]
        elif normalized.startswith("DELETE FROM daily_top_movies"):
            m_date, max_rank = params
            for k in list(self.store.daily_top_movies.keys()):
                if k[0] == m_date and k[1] > max_rank:
                    del self.store.daily_top_movies[k]
        elif normalized.startswith("INSERT INTO retention_cohorts_pg"):
            c_date, offset = params[0], params[1]
            self.store.retention_cohorts[(c_date, offset)] = params[2:]
        elif "FROM daily_aggregates WHERE metric_date" in normalized:
            target = params[0]
            matching = sorted(
                (k[1], v) for k, v in self.store.daily_aggregates.items() if k[0] == target
            )
            if "SELECT metric_date, metric_name" in normalized:
                self._rows = [
                    (target, name, val, meta, comp_at)
                    for name, (val, meta, comp_at) in matching
                ]
            else:
                self._rows = [
                    (name, val, meta, comp_at)
                    for name, (val, meta, comp_at) in matching
                ]
        elif "FROM daily_top_movies WHERE metric_date" in normalized:
            target = params[0]
            matching = sorted(
                (k[1], v) for k, v in self.store.daily_top_movies.items() if k[0] == target
            )
            self._rows = [(rank, *vals) for rank, vals in matching]
        else:
            self._rows = []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchone(self) -> Any:
        return self._rows[0] if self._rows else None


class FakePostgresConnection:
    def __init__(self, store: FakePostgresStore) -> None:
        self.store = store
        self.committed = False

    def __enter__(self) -> "FakePostgresConnection":
        return self

    def __exit__(self, *_args: Any) -> None:
        return None

    def cursor(self) -> FakePostgresCursor:
        return FakePostgresCursor(self.store)

    def commit(self) -> None:
        self.committed = True


class FakeS3Client:
    def __init__(self) -> None:
        self.buckets: set[str] = {"movie-analytics"}
        self.objects: dict[tuple[str, str], dict[str, Any]] = {}

    def head_bucket(self, Bucket: str) -> dict[str, Any]:
        if Bucket not in self.buckets:
            raise RuntimeError("NoSuchBucket")
        return {}

    def create_bucket(self, Bucket: str) -> dict[str, Any]:
        self.buckets.add(Bucket)
        return {}

    def put_object(
        self,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str = "",
        Metadata: Optional[dict[str, str]] = None,
    ) -> dict[str, Any]:
        self.objects[(Bucket, Key)] = {
            "body": Body,
            "content_type": ContentType,
            "metadata": Metadata or {},
        }
        return {"ETag": "mock-etag"}


# ---------------------------------------------------------------------------
# Test Suites
# ---------------------------------------------------------------------------
class TestAvroAndMovieService(unittest.TestCase):
    def setUp(self) -> None:
        self.schema = movie_pkg.models.load_avro_schema(
            ROOT / "schemas" / "movie_event.avsc"
        )

    def test_avro_schema_contract_fields_and_logical_types(self) -> None:
        self.assertEqual(self.schema["type"], "record")
        self.assertEqual(self.schema["name"], "MovieEvent")
        fields_by_name = {f["name"]: f for f in self.schema["fields"]}

        expected_fields = {
            "event_id",
            "user_id",
            "movie_id",
            "event_type",
            "timestamp",
            "device_type",
            "session_id",
            "progress_seconds",
        }
        self.assertEqual(set(fields_by_name.keys()), expected_fields)
        self.assertEqual(
            fields_by_name["event_type"]["type"]["symbols"],
            [
                "VIEW_STARTED",
                "VIEW_FINISHED",
                "VIEW_PAUSED",
                "VIEW_RESUMED",
                "LIKED",
                "SEARCHED",
            ],
        )
        self.assertEqual(
            fields_by_name["device_type"]["type"]["symbols"],
            ["MOBILE", "DESKTOP", "TV", "TABLET"],
        )
        self.assertEqual(fields_by_name["timestamp"]["type"]["type"], "long")
        self.assertEqual(
            fields_by_name["timestamp"]["type"]["logicalType"], "timestamp-millis"
        )
        self.assertEqual(fields_by_name["progress_seconds"]["type"], "int")

    def test_confluent_wire_format_header_encoding(self) -> None:
        payload = b"\x01\x02\x03avro"
        frame = movie_pkg.avro_wire.encode_wire_frame(42, payload)
        self.assertEqual(frame[:5], b"\x00" + struct.pack(">I", 42))
        magic, schema_id, decoded_payload = movie_pkg.avro_wire.decode_wire_header(frame)
        self.assertEqual(magic, 0)
        self.assertEqual(schema_id, 42)
        self.assertEqual(decoded_payload, payload)

    def test_movie_event_validation_and_avro_compatibility(self) -> None:
        ev = movie_pkg.models.MovieEventIn(
            user_id="user-101",
            movie_id="movie-001",
            event_type="VIEW_STARTED",
            timestamp="2026-12-11T12:30:00Z",
            device_type="TV",
            session_id="sess-1",
            progress_seconds=0,
        )
        record = ev.to_avro_record()
        movie_pkg.models.validate_record_against_avsc(record, self.schema)
        self.assertIsInstance(record["timestamp"], int)
        self.assertEqual(record["event_type"], "VIEW_STARTED")

        # Reject invalid Avro enum value
        bad_record = dict(record, event_type="UNKNOWN")
        with self.assertRaises(movie_pkg.models.AvroValidationError):
            movie_pkg.models.validate_record_against_avsc(bad_record, self.schema)

        # Reject invalid UUID in Pydantic model
        with self.assertRaises(Exception):
            movie_pkg.models.MovieEventIn(
                event_id="not-a-uuid",
                user_id="u1",
                movie_id="m1",
                event_type="VIEW_STARTED",
                device_type="MOBILE",
                session_id="s1",
                progress_seconds=0,
            )

    def test_partition_key_is_user_id_and_retry_backoff(self) -> None:
        fake_kafka = FakeKafkaProducer(fail_times=2)
        sleeps: list[float] = []
        serializer = movie_pkg.avro_wire.ConfluentAvroSerializer(
            self.schema,
            schema_id=7,
            avro_encoder=lambda rec, _sch: json.dumps(rec).encode("utf-8"),
        )
        cfg = movie_pkg.config.Settings(
            avro_schema_path=str(ROOT / "schemas" / "movie_event.avsc"),
            producer_max_retries=4,
            producer_retry_base_seconds=0.1,
            auto_seed_days=0,
        )
        producer = movie_pkg.producer.KafkaEventProducer(
            settings=cfg,
            kafka_producer=fake_kafka,
            serializer=serializer,
            sleep_fn=sleeps.append,
        )

        event = movie_pkg.models.MovieEventIn(
            user_id="user_partition_42",
            movie_id="movie-003",
            event_type="VIEW_FINISHED",
            device_type="DESKTOP",
            session_id="sess-99",
            progress_seconds=3600,
        )
        meta = producer.publish_event(event)
        self.assertEqual(meta.partition_key, "user_partition_42")
        self.assertEqual(fake_kafka.attempts, 3)
        self.assertEqual(len(sleeps), 2)
        self.assertEqual(len(fake_kafka.records), 1)
        self.assertEqual(fake_kafka.records[0]["key"], b"user_partition_42")
        # Confluent wire header check (magic 0x00 + schema_id 7)
        self.assertEqual(fake_kafka.records[0]["value"][:5], b"\x00\x00\x00\x00\x07")

    def test_synthetic_session_invariants(self) -> None:
        rng = random.Random(12345)
        playback_types = {"VIEW_STARTED", "VIEW_PAUSED", "VIEW_RESUMED", "VIEW_FINISHED"}

        for idx in range(200):
            events = movie_pkg.generator.generate_viewing_session(
                user_id=f"u-{idx}",
                start_time=datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc),
                rng=rng,
            )
            # Validate every generated event against Avro schema
            for ev in events:
                movie_pkg.models.validate_record_against_avsc(
                    ev.to_avro_record(), self.schema
                )

            playback = [e for e in events if e.event_type.value in playback_types]
            self.assertGreaterEqual(len(playback), 1)
            self.assertEqual(playback[0].event_type.value, "VIEW_STARTED")
            self.assertEqual(playback[0].progress_seconds, 0)

            # Strictly increasing progress_seconds & timestamps across playback events
            for prev, curr in zip(playback, playback[1:]):
                self.assertLess(
                    prev.progress_seconds,
                    curr.progress_seconds,
                    f"progress_seconds must strictly increase: {prev} -> {curr}",
                )
                self.assertLess(
                    prev.timestamp,
                    curr.timestamp,
                    f"timestamp must strictly increase: {prev} -> {curr}",
                )

            # If VIEW_FINISHED exists, it must follow VIEW_STARTED
            types_seq = [e.event_type.value for e in events]
            if "VIEW_FINISHED" in types_seq:
                self.assertLess(
                    types_seq.index("VIEW_STARTED"),
                    types_seq.index("VIEW_FINISHED"),
                )

    def test_cohort_history_generates_14_days_and_real_d1_d7_retention(self) -> None:
        end_day = date(2026, 12, 11)
        events = movie_pkg.generator.generate_cohort_history(
            days=14, users_per_day=25, end_date=end_day, seed=42
        )
        self.assertGreater(len(events), 1000)

        # Compute first-seen cohort date per user and active days
        user_days: dict[str, set[date]] = {}
        for ev in events:
            user_days.setdefault(ev.user_id, set()).add(ev.timestamp.date())

        cohorts: dict[date, set[str]] = {}
        for uid, days_seen in user_days.items():
            cohorts.setdefault(min(days_seen), set()).add(uid)

        self.assertEqual(len(cohorts), 14)

        # Verify oldest cohort has realistic non-zero Day 1 and Day 7 retention
        oldest_day = date(2026, 11, 28)
        oldest_users = cohorts[oldest_day]
        self.assertEqual(len(oldest_users), 25)
        d1_retained = sum(
            1 for u in oldest_users if date(2026, 11, 29) in user_days[u]
        )
        d7_retained = sum(
            1 for u in oldest_users if date(2026, 12, 5) in user_days[u]
        )
        self.assertGreater(d1_retained, 0)
        self.assertGreater(d7_retained, 0)

    def test_movie_service_fastapi_endpoints(self) -> None:
        fake_kafka = FakeKafkaProducer()
        serializer = movie_pkg.avro_wire.ConfluentAvroSerializer(
            self.schema,
            schema_id=1,
            avro_encoder=lambda rec, _sch: json.dumps(rec).encode("utf-8"),
        )
        cfg = movie_pkg.config.Settings(
            avro_schema_path=str(ROOT / "schemas" / "movie_event.avsc"),
            auto_seed_days=0,
        )
        producer = movie_pkg.producer.KafkaEventProducer(
            settings=cfg, kafka_producer=fake_kafka, serializer=serializer
        )
        producer.registered_schema = movie_pkg.avro_wire.RegisteredSchema(
            "movie-events-value", 1, 1
        )
        app = movie_pkg.main.create_app(settings=cfg, producer=producer)

        with TestClient(app) as client:
            health = client.get("/health")
            self.assertEqual(health.status_code, 200)
            self.assertEqual(health.json()["status"], "ok")

            # Valid event
            ev_id = str(uuid.uuid4())
            resp = client.post(
                "/events",
                json={
                    "event_id": ev_id,
                    "user_id": "u-test-1",
                    "movie_id": "movie-001",
                    "event_type": "VIEW_STARTED",
                    "device_type": "MOBILE",
                    "session_id": "sess-test-1",
                    "progress_seconds": 0,
                },
            )
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.json()["event_id"], ev_id)
            self.assertEqual(resp.json()["partition_key"], "u-test-1")

            # Invalid event -> 422
            bad = client.post(
                "/events",
                json={
                    "user_id": "u-test-1",
                    "movie_id": "movie-001",
                    "event_type": "BOGUS",
                    "device_type": "MOBILE",
                    "session_id": "sess-test-1",
                    "progress_seconds": -5,
                },
            )
            self.assertEqual(bad.status_code, 422)

            # Manual seed endpoint
            seed_resp = client.post(
                "/generator/seed", json={"days": 3, "users_per_day": 10, "seed": 7}
            )
            self.assertEqual(seed_resp.status_code, 200)
            self.assertGreater(seed_resp.json()["events_published"], 20)


class TestAggregationServiceAndS3Exporter(unittest.TestCase):
    def setUp(self) -> None:
        self.settings = agg_pkg.config.Settings(
            migrations_dir=str(AGG_SVC_DIR / "migrations"),
            auto_backfill_on_startup=False,
            db_max_retries=2,
            db_retry_base_seconds=0.01,
        )
        self.fake_ch = FakeClickHouseClient()
        self.fake_pg_store = FakePostgresStore()
        self.fake_s3 = FakeS3Client()

        self.ch_repo = agg_pkg.clickhouse_repo.ClickHouseRepository(
            self.settings, client=self.fake_ch
        )
        self.pg_repo = agg_pkg.postgres_repo.PostgresRepository(
            self.settings, connect_fn=self.fake_pg_store.connect
        )
        self.exporter = agg_pkg.s3_exporter.S3ParquetExporter(
            self.settings,
            self.pg_repo,
            s3_client=self.fake_s3,
            parquet_builder=lambda rows: b"PAR1" + json.dumps(rows).encode("utf-8") + b"PAR1",
        )
        self.pipeline = agg_pkg.aggregator.AggregationPipeline(
            self.settings, self.ch_repo, self.pg_repo, self.exporter
        )

    def test_clickhouse_sql_uses_aggregate_and_window_functions(self) -> None:
        daily_sql = agg_pkg.clickhouse_repo.build_query(
            agg_pkg.clickhouse_repo.DAILY_METRICS_SQL, "cinema"
        )
        self.assertIn("uniqExact(user_id)", daily_sql)
        self.assertIn("avgIf(progress_seconds, event_type = 'VIEW_FINISHED')", daily_sql)
        self.assertIn("countIf(event_type = 'VIEW_STARTED')", daily_sql)

        top_sql = agg_pkg.clickhouse_repo.build_query(
            agg_pkg.clickhouse_repo.TOP_MOVIES_SQL, "cinema"
        )
        self.assertIn("row_number() OVER", top_sql)

        cohort_sql = agg_pkg.clickhouse_repo.build_query(
            agg_pkg.clickhouse_repo.RETENTION_COHORTS_SQL, "cinema"
        )
        self.assertIn("min(activity_date) OVER (PARTITION BY user_id)", cohort_sql)
        self.assertIn("numbers(8)", cohort_sql)

        with self.assertRaises(ValueError):
            agg_pkg.clickhouse_repo.build_query(
                agg_pkg.clickhouse_repo.DAILY_METRICS_SQL, "cinema; DROP TABLE x"
            )

    def test_migrations_and_idempotent_aggregation_and_s3_export(self) -> None:
        applied_first = self.pg_repo.run_migrations()
        self.assertEqual(applied_first, ["001_init.sql"])
        applied_second = self.pg_repo.run_migrations()
        self.assertEqual(applied_second, [])

        target = date(2026, 12, 11)
        res1 = self.pipeline.run_for_date(target, update_cohorts=True)
        res2 = self.pipeline.run_for_date(target, update_cohorts=True)

        self.assertEqual(res1.metrics.dau, 45)
        self.assertEqual(res1.metrics.retention_d1_pct, 60.0)
        self.assertEqual(res1.metrics.retention_d7_pct, 30.0)
        self.assertEqual(res2.metrics.dau, 45)

        # Idempotent PostgreSQL storage: exactly 6 metric keys for target date, no duplicates
        date_keys = [k for k in self.fake_pg_store.daily_aggregates if k[0] == target]
        self.assertEqual(len(date_keys), 6)
        self.assertEqual(len(self.fake_pg_store.daily_top_movies), 2)
        self.assertEqual(len(self.fake_pg_store.retention_cohorts), 3)

        # ClickHouse materialized aggregate writes occurred
        ch_tables_written = {ins["table"] for ins in self.fake_ch.inserts}
        self.assertEqual(
            ch_tables_written,
            {"cinema.daily_metrics", "cinema.daily_top_movies", "cinema.retention_cohorts"},
        )

        # S3 Parquet export reads from PostgreSQL and overwrites cleanly
        exp1 = self.exporter.export_date(target)
        exp2 = self.exporter.export_date(target)
        self.assertEqual(exp1.key, "daily/2026-12-11/aggregates.parquet")
        self.assertEqual(exp1.s3_uri, "s3://movie-analytics/daily/2026-12-11/aggregates.parquet")
        self.assertEqual(exp1.rows, 6)
        self.assertEqual(exp2.rows, 6)
        self.assertEqual(len(self.fake_s3.objects), 1)
        stored = self.fake_s3.objects[("movie-analytics", exp1.key)]
        self.assertTrue(stored["body"].startswith(b"PAR1"))

    def test_aggregation_service_fastapi_endpoints(self) -> None:
        app = agg_pkg.main.create_app(
            settings=self.settings,
            clickhouse_repo=self.ch_repo,
            postgres_repo=self.pg_repo,
            s3_exporter=self.exporter,
            enable_scheduler=False,
            run_startup_tasks=True,
        )
        with TestClient(app) as client:
            health = client.get("/health")
            self.assertEqual(health.status_code, 200)
            self.assertEqual(health.json()["status"], "ok")

            agg_resp = client.post("/aggregate?date=2026-12-11")
            self.assertEqual(agg_resp.status_code, 200)
            self.assertEqual(agg_resp.json()["metrics"]["dau"], 45)

            daily = client.get("/metrics/daily?date=2026-12-11")
            self.assertEqual(daily.status_code, 200)
            self.assertIn("dau", daily.json()["metrics"])
            self.assertEqual(len(daily.json()["top_movies"]), 2)

            export_resp = client.post("/export?date=2026-12-11")
            self.assertEqual(export_resp.status_code, 200)
            self.assertEqual(
                export_resp.json()["s3_uri"],
                "s3://movie-analytics/daily/2026-12-11/aggregates.parquet",
            )

            # Invalid date -> 400
            bad = client.post("/aggregate?date=not-a-date")
            self.assertEqual(bad.status_code, 400)

            # Export missing date -> 404
            missing = client.post("/export?date=2020-01-01")
            self.assertEqual(missing.status_code, 404)

            # Backfill endpoint across 5 days
            bf = client.post("/aggregate/backfill?days=5&end_date=2026-12-11")
            self.assertEqual(bf.status_code, 200)
            self.assertEqual(bf.json()["days"], 5)
            self.assertEqual(len(bf.json()["dates_processed"]), 5)
            self.assertEqual(bf.json()["cohort_cells_updated"], 3)

    def test_aggregation_retry_backoff_recovers_from_transient_error(self) -> None:
        attempts = {"n": 0}
        sleeps: list[float] = []

        def flaky() -> str:
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise RuntimeError("transient connection reset")
            return "recovered"

        res = agg_pkg.retry.retry_with_backoff(
            flaky,
            max_retries=4,
            base_delay=0.05,
            max_delay=1.0,
            sleep_fn=sleeps.append,
            jitter=False,
        )
        self.assertEqual(res, "recovered")
        self.assertEqual(attempts["n"], 3)
        self.assertEqual(sleeps, [0.05, 0.1])


class TestInfrastructureAndGrafanaContracts(unittest.TestCase):
    def test_grafana_dashboard_reads_only_aggregate_tables_never_raw(self) -> None:
        dashboard_path = ROOT / "grafana" / "dashboards" / "cinema_analytics.json"
        dashboard = json.loads(dashboard_path.read_text(encoding="utf-8"))
        panels = dashboard["panels"]
        self.assertGreaterEqual(len(panels), 5)

        titles = [p["title"] for p in panels]
        self.assertTrue(
            any("Retention Cohort Heatmap" in t for t in titles),
            "Mandatory Retention Cohort Heatmap panel is missing",
        )

        allowed_tables = (
            "cinema.retention_cohorts",
            "cinema.daily_metrics",
            "cinema.daily_top_movies",
        )
        for panel in panels:
            for target in panel.get("targets", []):
                sql = target.get("rawSql", "")
                self.assertNotIn(
                    "movie_events_raw",
                    sql,
                    f"Grafana panel '{panel['title']}' must NEVER query raw events!",
                )
                self.assertNotIn("movie_events_kafka", sql)
                self.assertTrue(
                    any(tbl in sql for tbl in allowed_tables),
                    f"Panel '{panel['title']}' does not query a known aggregate table: {sql}",
                )

    def test_docker_compose_has_all_services_healthchecks_and_isolation(self) -> None:
        compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
        self.assertEqual(compose["name"], "soa-hw5")
        services = compose["services"]

        expected_long_running = {
            "kafka-1",
            "kafka-2",
            "schema-registry",
            "clickhouse",
            "postgres",
            "minio",
            "grafana",
            "movie-service",
            "aggregation-service",
        }
        for svc in expected_long_running:
            self.assertIn(svc, services, f"Missing service '{svc}'")
            self.assertIn(
                "healthcheck",
                services[svc],
                f"Service '{svc}' must define a healthcheck",
            )

        self.assertIn("kafka-init", services)
        self.assertIn("minio-init", services)

        # Verify expected host ports
        self.assertIn("8085:8085", services["movie-service"]["ports"])
        self.assertIn("8086:8086", services["aggregation-service"]["ports"])
        self.assertIn("8091:8081", services["schema-registry"]["ports"])
        self.assertIn("5435:5432", services["postgres"]["ports"])
        self.assertIn("9010:9000", services["minio"]["ports"])
        self.assertIn("9011:9001", services["minio"]["ports"])
        self.assertIn("3005:3000", services["grafana"]["ports"])

        # Verify Grafana plugin installation & ClickHouse provisioning YAML
        self.assertEqual(
            services["grafana"]["environment"]["GF_INSTALL_PLUGINS"],
            "grafana-clickhouse-datasource",
        )
        ds_cfg = yaml.safe_load(
            (ROOT / "grafana" / "provisioning" / "datasources" / "clickhouse.yml").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(ds_cfg["datasources"][0]["uid"], "clickhouse-cinema")
        self.assertEqual(ds_cfg["datasources"][0]["type"], "grafana-clickhouse-datasource")

    def test_clickhouse_ddl_defines_kafka_mergetree_mv_and_aggregates(self) -> None:
        ddl = (ROOT / "clickhouse" / "init" / "01_init.sql").read_text(encoding="utf-8")
        for required_snippet in (
            "CREATE TABLE IF NOT EXISTS cinema.movie_events_kafka",
            "ENGINE = Kafka",
            "kafka_format = 'AvroConfluent'",
            "format_avro_schema_registry_url = 'http://schema-registry:8081'",
            "kafka_num_consumers = 3",
            "CREATE TABLE IF NOT EXISTS cinema.movie_events_raw",
            "ENGINE = MergeTree()",
            "PARTITION BY toYYYYMM(timestamp)",
            "ORDER BY (toDate(timestamp), event_type, user_id, timestamp)",
            "CREATE MATERIALIZED VIEW IF NOT EXISTS cinema.mv_movie_events_kafka_to_raw",
            "CREATE TABLE IF NOT EXISTS cinema.daily_metrics",
            "CREATE TABLE IF NOT EXISTS cinema.daily_top_movies",
            "CREATE TABLE IF NOT EXISTS cinema.retention_cohorts",
            "ENGINE = ReplacingMergeTree(computed_at)",
        ):
            self.assertIn(required_snippet, ddl)


if __name__ == "__main__":
    unittest.main(verbosity=2)
