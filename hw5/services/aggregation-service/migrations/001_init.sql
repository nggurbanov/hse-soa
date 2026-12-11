-- =============================================================================
-- Online Cinema Analytics — PostgreSQL Initial Migration (001_init.sql)
-- =============================================================================

CREATE TABLE IF NOT EXISTS daily_aggregates (
    metric_date DATE NOT NULL,
    metric_name VARCHAR(64) NOT NULL,
    metric_value DOUBLE PRECISION NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (metric_date, metric_name)
);

CREATE INDEX IF NOT EXISTS idx_daily_aggregates_date
    ON daily_aggregates (metric_date DESC);

CREATE TABLE IF NOT EXISTS daily_top_movies (
    metric_date DATE NOT NULL,
    rank INTEGER NOT NULL,
    movie_id VARCHAR(128) NOT NULL,
    views_count BIGINT NOT NULL,
    finished_count BIGINT NOT NULL,
    unique_viewers BIGINT NOT NULL,
    avg_watch_time_seconds DOUBLE PRECISION NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (metric_date, rank)
);

CREATE INDEX IF NOT EXISTS idx_daily_top_movies_movie
    ON daily_top_movies (movie_id, metric_date DESC);

CREATE TABLE IF NOT EXISTS retention_cohorts_pg (
    cohort_date DATE NOT NULL,
    day_offset SMALLINT NOT NULL,
    cohort_size BIGINT NOT NULL,
    retained_users BIGINT NOT NULL,
    retention_pct DOUBLE PRECISION NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (cohort_date, day_offset)
);

CREATE INDEX IF NOT EXISTS idx_retention_cohorts_date
    ON retention_cohorts_pg (cohort_date DESC);
