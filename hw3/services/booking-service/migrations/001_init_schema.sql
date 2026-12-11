-- 001_init_schema.sql
-- Strict 3NF schema for Booking Service (booking-db)

CREATE TABLE IF NOT EXISTS bookings (
    id                UUID         PRIMARY KEY,
    user_id           VARCHAR(128) NOT NULL,
    flight_id         UUID         NOT NULL,
    passenger_name    VARCHAR(200) NOT NULL,
    passenger_email   VARCHAR(255) NOT NULL,
    seat_count        INTEGER      NOT NULL CHECK (seat_count > 0),
    total_price_minor BIGINT       NOT NULL CHECK (total_price_minor > 0),
    currency          CHAR(3)      NOT NULL DEFAULT 'RUB',
    status            VARCHAR(20)  NOT NULL DEFAULT 'CONFIRMED'
                                   CHECK (status IN ('CONFIRMED', 'CANCELLED')),
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bookings_user_created
    ON bookings (user_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_bookings_flight_id
    ON bookings (flight_id);
