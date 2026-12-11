-- 002_seed_data.sql
-- Idempotent seed data for airlines, airports, and initial flights.

INSERT INTO airlines (code, name) VALUES
    ('SU', 'Aeroflot'),
    ('S7', 'S7 Airlines'),
    ('DP', 'Pobeda'),
    ('U6', 'Ural Airlines')
ON CONFLICT (code) DO NOTHING;

INSERT INTO airports (iata_code, name, city, country, timezone) VALUES
    ('SVO', 'Sheremetyevo International Airport', 'Moscow', 'Russia', 'Europe/Moscow'),
    ('VKO', 'Vnukovo International Airport', 'Moscow', 'Russia', 'Europe/Moscow'),
    ('LED', 'Pulkovo Airport', 'Saint Petersburg', 'Russia', 'Europe/Moscow'),
    ('AER', 'Sochi International Airport', 'Sochi', 'Russia', 'Europe/Moscow'),
    ('KZN', 'Kazan International Airport', 'Kazan', 'Russia', 'Europe/Moscow')
ON CONFLICT (iata_code) DO NOTHING;

INSERT INTO flights (
    id, flight_number, airline_code, origin_iata, destination_iata,
    departure_time, arrival_time, total_seats, available_seats,
    price_minor, currency, status
) VALUES
    -- SVO -> LED (2026-06-15)
    (
        '11111111-1111-1111-1111-111111111101',
        'SU-1001', 'SU', 'SVO', 'LED',
        '2026-06-15T08:00:00Z', '2026-06-15T09:30:00Z',
        150, 150, 550000, 'RUB', 'SCHEDULED'
    ),
    (
        '11111111-1111-1111-1111-111111111102',
        'S7-1024', 'S7', 'SVO', 'LED',
        '2026-06-15T14:30:00Z', '2026-06-15T16:00:00Z',
        120, 120, 490000, 'RUB', 'SCHEDULED'
    ),
    -- VKO -> LED (2026-06-15)
    (
        '11111111-1111-1111-1111-111111111103',
        'DP-201', 'DP', 'VKO', 'LED',
        '2026-06-15T10:15:00Z', '2026-06-15T11:45:00Z',
        189, 189, 320000, 'RUB', 'SCHEDULED'
    ),
    -- SVO -> AER (2026-06-16)
    (
        '11111111-1111-1111-1111-111111111104',
        'SU-1122', 'SU', 'SVO', 'AER',
        '2026-06-16T07:00:00Z', '2026-06-16T10:45:00Z',
        180, 180, 890000, 'RUB', 'SCHEDULED'
    ),
    -- SVO -> AER with only 3 seats for RESOURCE_EXHAUSTED demo
    (
        '11111111-1111-1111-1111-111111111105',
        'U6-305', 'U6', 'SVO', 'AER',
        '2026-06-16T18:00:00Z', '2026-06-16T21:40:00Z',
        3, 3, 760000, 'RUB', 'SCHEDULED'
    ),
    -- SVO -> KZN (2026-06-17)
    (
        '11111111-1111-1111-1111-111111111106',
        'SU-1270', 'SU', 'SVO', 'KZN',
        '2026-06-17T12:00:00Z', '2026-06-17T13:40:00Z',
        100, 100, 420000, 'RUB', 'SCHEDULED'
    ),
    -- CANCELLED flight on SVO -> LED to verify SearchFlights filters SCHEDULED only
    (
        '11111111-1111-1111-1111-111111111107',
        'DP-999', 'DP', 'SVO', 'LED',
        '2026-06-15T22:00:00Z', '2026-06-15T23:30:00Z',
        180, 180, 290000, 'RUB', 'CANCELLED'
    )
ON CONFLICT (id) DO NOTHING;
