-- 001_init_schema.sql
-- Strict 3NF schema for Flight Service (flight-db)

CREATE TABLE IF NOT EXISTS airlines (
    code       CHAR(2)      PRIMARY KEY,
    name       VARCHAR(120) NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS airports (
    iata_code  CHAR(3)      PRIMARY KEY,
    name       VARCHAR(150) NOT NULL,
    city       VARCHAR(100) NOT NULL,
    country    VARCHAR(100) NOT NULL,
    timezone   VARCHAR(64)  NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS flights (
    id               UUID        PRIMARY KEY,
    flight_number    VARCHAR(16) NOT NULL,
    airline_code     CHAR(2)     NOT NULL REFERENCES airlines(code),
    origin_iata      CHAR(3)     NOT NULL REFERENCES airports(iata_code),
    destination_iata CHAR(3)     NOT NULL REFERENCES airports(iata_code),
    departure_time   TIMESTAMPTZ NOT NULL,
    departure_date   DATE        GENERATED ALWAYS AS ((departure_time AT TIME ZONE 'UTC')::date) STORED,
    arrival_time     TIMESTAMPTZ NOT NULL,
    total_seats      INTEGER     NOT NULL CHECK (total_seats > 0),
    available_seats  INTEGER     NOT NULL CHECK (available_seats >= 0 AND available_seats <= total_seats),
    price_minor      BIGINT      NOT NULL CHECK (price_minor > 0),
    currency         CHAR(3)     NOT NULL DEFAULT 'RUB',
    status           VARCHAR(20) NOT NULL DEFAULT 'SCHEDULED'
                                 CHECK (status IN ('SCHEDULED', 'DEPARTED', 'CANCELLED', 'COMPLETED')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_flights_distinct_airports CHECK (origin_iata <> destination_iata),
    CONSTRAINT chk_flights_arrival_after_departure CHECK (arrival_time > departure_time),
    CONSTRAINT uq_flights_number_departure_date UNIQUE (flight_number, departure_date)
);

CREATE INDEX IF NOT EXISTS idx_flights_route_date_status
    ON flights (origin_iata, destination_iata, departure_date, status);

CREATE TABLE IF NOT EXISTS seat_reservations (
    id         UUID        PRIMARY KEY,
    flight_id  UUID        NOT NULL REFERENCES flights(id) ON DELETE RESTRICT,
    booking_id UUID        NOT NULL UNIQUE,
    seat_count INTEGER     NOT NULL CHECK (seat_count > 0),
    status     VARCHAR(20) NOT NULL DEFAULT 'ACTIVE'
                           CHECK (status IN ('ACTIVE', 'RELEASED', 'EXPIRED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_seat_reservations_flight_status
    ON seat_reservations (flight_id, status);
