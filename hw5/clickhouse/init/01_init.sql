-- =============================================================================
-- Online Cinema Analytics — ClickHouse Initialization Script
-- =============================================================================
-- Creates:
--   1. cinema database
--   2. movie_events_kafka         (Kafka Engine reading Confluent Avro via Schema Registry)
--   3. movie_events_raw           (MergeTree partitioned by month, ordered by date/type/user/ts)
--   4. mv_movie_events_kafka_to_raw (Materialized View streaming Kafka -> raw table)
--   5. Materialized aggregate tables queried by Grafana (Grafana NEVER reads raw events):
--      - daily_metrics            (ReplacingMergeTree)
--      - daily_top_movies         (ReplacingMergeTree)
--      - retention_cohorts        (ReplacingMergeTree)
-- =============================================================================

CREATE DATABASE IF NOT EXISTS cinema;

-- 1. Kafka ingestion table (3 consumers matching 3 partitions of topic movie-events)
CREATE TABLE IF NOT EXISTS cinema.movie_events_kafka
(
    event_id String,
    user_id String,
    movie_id String,
    event_type String,
    timestamp DateTime64(3, 'UTC'),
    device_type String,
    session_id String,
    progress_seconds Int32
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka-1:9092,kafka-2:9092',
    kafka_topic_list = 'movie-events',
    kafka_group_name = 'clickhouse-movie-events',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = 'http://schema-registry:8081',
    kafka_num_consumers = 3,
    kafka_max_block_size = 65536,
    kafka_skip_broken_messages = 10;

-- 2. Raw events storage table (append-only OLAP fact table)
CREATE TABLE IF NOT EXISTS cinema.movie_events_raw
(
    event_id String,
    user_id String,
    movie_id String,
    event_type LowCardinality(String),
    timestamp DateTime64(3, 'UTC'),
    device_type LowCardinality(String),
    session_id String,
    progress_seconds Int32,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (toDate(timestamp), event_type, user_id, timestamp);

-- 3. Automatic Kafka -> MergeTree pipeline via Materialized View
CREATE MATERIALIZED VIEW IF NOT EXISTS cinema.mv_movie_events_kafka_to_raw
TO cinema.movie_events_raw
AS
SELECT
    event_id,
    user_id,
    movie_id,
    event_type,
    timestamp,
    device_type,
    session_id,
    progress_seconds
FROM cinema.movie_events_kafka;

-- 4. Materialized daily KPIs table (populated by aggregation-service, read by Grafana)
CREATE TABLE IF NOT EXISTS cinema.daily_metrics
(
    metric_date Date,
    dau UInt64,
    avg_watch_time_seconds Float64,
    view_started_count UInt64,
    view_finished_count UInt64,
    view_conversion_rate Float64,
    retention_d1_pct Float64,
    retention_d7_pct Float64,
    total_events UInt64,
    computed_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(metric_date)
ORDER BY (metric_date);

-- 5. Materialized daily top movies ranking (populated by aggregation-service, read by Grafana)
CREATE TABLE IF NOT EXISTS cinema.daily_top_movies
(
    metric_date Date,
    rank UInt16,
    movie_id String,
    views_count UInt64,
    finished_count UInt64,
    unique_viewers UInt64,
    avg_watch_time_seconds Float64,
    computed_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(metric_date)
ORDER BY (metric_date, rank);

-- 6. Materialized retention cohort matrix Day 0..Day 7 (populated by aggregation-service, read by Grafana)
CREATE TABLE IF NOT EXISTS cinema.retention_cohorts
(
    cohort_date Date,
    day_offset UInt8,
    cohort_size UInt64,
    retained_users UInt64,
    retention_pct Float64,
    computed_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(cohort_date)
ORDER BY (cohort_date, day_offset);
