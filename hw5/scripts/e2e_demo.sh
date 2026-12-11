#!/usr/bin/env bash
set -euo pipefail

MOVIE_URL="${MOVIE_SERVICE_URL:-http://localhost:8085}"
AGG_URL="${AGGREGATION_SERVICE_URL:-http://localhost:8086}"
SR_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8091}"
CH_URL="${CLICKHOUSE_URL:-http://localhost:8123}"
CH_USER="${CLICKHOUSE_USER:-analytics}"
CH_PASS="${CLICKHOUSE_PASSWORD:-analytics_password}"
TODAY="$(date -u +%Y-%m-%d)"

echo "====================================================================="
echo " Online Cinema Analytics (SOA HW5) — End-to-End Defense Demo"
echo "====================================================================="

echo ""
echo "[1/7] Checking service health..."
curl -sf "${MOVIE_URL}/health" | python3 -m json.tool
curl -sf "${AGG_URL}/health" | python3 -m json.tool

echo ""
echo "[2/7] Checking Avro schema registered in Confluent Schema Registry..."
curl -sf "${SR_URL}/subjects" | python3 -m json.tool
curl -sf "${SR_URL}/subjects/movie-events-value/versions/latest" | python3 -m json.tool

echo ""
echo "[3/7] Checking Kafka topic 'movie-events' partitions & replication (RF=2, ISR)..."
docker compose exec -T kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092,kafka-2:9092 \
  --describe --topic movie-events

echo ""
echo "[4/7] Publishing a fresh test event via movie-service HTTP API..."
EVENT_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
NOW_ISO="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
curl -sf -X POST "${MOVIE_URL}/events" \
  -H "Content-Type: application/json" \
  -d "{
    \"event_id\": \"${EVENT_ID}\",
    \"user_id\": \"demo_user_001\",
    \"movie_id\": \"movie-001\",
    \"event_type\": \"VIEW_FINISHED\",
    \"timestamp\": \"${NOW_ISO}\",
    \"device_type\": \"TV\",
    \"session_id\": \"demo_sess_001\",
    \"progress_seconds\": 6420
  }" | python3 -m json.tool

echo ""
echo "[5/7] Waiting 3s and verifying event landed in ClickHouse cinema.movie_events_raw..."
sleep 3
curl -sf -G "${CH_URL}/" \
  --data-urlencode "user=${CH_USER}" \
  --data-urlencode "password=${CH_PASS}" \
  --data-urlencode "query=SELECT event_id, user_id, movie_id, event_type, timestamp, device_type, progress_seconds FROM cinema.movie_events_raw WHERE event_id = '${EVENT_ID}' FORMAT PrettyCompact"

echo ""
echo "Total raw events currently in ClickHouse:"
curl -sf -G "${CH_URL}/" \
  --data-urlencode "user=${CH_USER}" \
  --data-urlencode "password=${CH_PASS}" \
  --data-urlencode "query=SELECT count() AS total_raw_events, uniqExact(user_id) AS unique_users, min(toDate(timestamp)) AS first_day, max(toDate(timestamp)) AS last_day FROM cinema.movie_events_raw FORMAT PrettyCompact"

echo ""
echo "[6/7] Triggering aggregation backfill (14 days) and inspecting daily metrics from Postgres..."
curl -sf -X POST "${AGG_URL}/aggregate/backfill?days=14" | python3 -m json.tool
curl -sf "${AGG_URL}/metrics/daily?date=${TODAY}" | python3 -m json.tool

echo ""
echo "[7/7] Triggering S3 Parquet export to MinIO and listing bucket objects..."
curl -sf -X POST "${AGG_URL}/export?date=${TODAY}" | python3 -m json.tool
docker compose exec -T aggregation-service python3 -c \
  "import boto3; s3 = boto3.client('s3', endpoint_url='http://minio:9000', aws_access_key_id='minioadmin', aws_secret_access_key='minioadmin'); [print(f\"{o['Key']} ({o['Size']} bytes)\") for o in s3.list_objects_v2(Bucket='movie-analytics', Prefix='daily/').get('Contents', [])]"

echo ""
echo "====================================================================="
echo " Demo complete!"
echo " - Grafana Dashboard (Retention Cohort Heatmap): http://localhost:3005  (admin / admin)"
echo " - MinIO Console (Parquet exports):              http://localhost:9011  (minioadmin / minioadmin)"
echo " - Schema Registry:                              http://localhost:8091/subjects"
echo "====================================================================="
