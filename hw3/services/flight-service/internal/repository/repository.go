package repository

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"soa-hw3/services/flight-service/internal/model"
)

type FlightRepository interface {
	SearchFlights(ctx context.Context, origin, destination string, date *time.Time) ([]model.Flight, error)
	GetFlight(ctx context.Context, flightID uuid.UUID) (*model.Flight, error)
	ReserveSeats(ctx context.Context, flightID, bookingID uuid.UUID, seatCount int32) (*model.ReserveResult, error)
	ReleaseReservation(ctx context.Context, bookingID uuid.UUID) (*model.ReleaseResult, error)
	UpdateFlight(ctx context.Context, flightID uuid.UUID, priceMinor *int64, status *model.FlightStatus) (*model.Flight, error)
}

type PostgresFlightRepository struct {
	pool *pgxpool.Pool
}

func NewPostgresFlightRepository(pool *pgxpool.Pool) *PostgresFlightRepository {
	return &PostgresFlightRepository{pool: pool}
}

const flightSelectBase = `
SELECT
	f.id,
	f.flight_number,
	TRIM(f.airline_code),
	a.name,
	TRIM(f.origin_iata),
	orig.city,
	TRIM(f.destination_iata),
	dest.city,
	f.departure_time,
	f.arrival_time,
	f.total_seats,
	f.available_seats,
	f.price_minor,
	TRIM(f.currency),
	f.status
FROM flights f
JOIN airlines a    ON a.code = f.airline_code
JOIN airports orig ON orig.iata_code = f.origin_iata
JOIN airports dest ON dest.iata_code = f.destination_iata
`

func scanFlight(row pgx.Row) (model.Flight, error) {
	var f model.Flight
	var statusStr string
	err := row.Scan(
		&f.ID,
		&f.FlightNumber,
		&f.AirlineCode,
		&f.AirlineName,
		&f.OriginIATA,
		&f.OriginCity,
		&f.DestinationIATA,
		&f.DestinationCity,
		&f.DepartureTime,
		&f.ArrivalTime,
		&f.TotalSeats,
		&f.AvailableSeats,
		&f.PriceMinor,
		&f.Currency,
		&statusStr,
	)
	if err != nil {
		return model.Flight{}, err
	}
	f.Status = model.FlightStatus(statusStr)
	return f, nil
}

func (r *PostgresFlightRepository) SearchFlights(ctx context.Context, origin, destination string, date *time.Time) ([]model.Flight, error) {
	origin = strings.ToUpper(strings.TrimSpace(origin))
	destination = strings.ToUpper(strings.TrimSpace(destination))

	var (
		rows pgx.Rows
		err  error
	)

	if date != nil {
		dateStr := date.UTC().Format("2006-01-02")
		query := flightSelectBase + `
			WHERE f.origin_iata = $1
			  AND f.destination_iata = $2
			  AND f.departure_date = $3::date
			  AND f.status = 'SCHEDULED'
			ORDER BY f.departure_time ASC`
		rows, err = r.pool.Query(ctx, query, origin, destination, dateStr)
	} else {
		query := flightSelectBase + `
			WHERE f.origin_iata = $1
			  AND f.destination_iata = $2
			  AND f.status = 'SCHEDULED'
			ORDER BY f.departure_time ASC`
		rows, err = r.pool.Query(ctx, query, origin, destination)
	}
	if err != nil {
		return nil, fmt.Errorf("query search flights: %w", err)
	}
	defer rows.Close()

	flights := make([]model.Flight, 0)
	for rows.Next() {
		f, err := scanFlight(rows)
		if err != nil {
			return nil, fmt.Errorf("scan flight: %w", err)
		}
		flights = append(flights, f)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate flights: %w", err)
	}
	return flights, nil
}

func (r *PostgresFlightRepository) GetFlight(ctx context.Context, flightID uuid.UUID) (*model.Flight, error) {
	query := flightSelectBase + `WHERE f.id = $1`
	f, err := scanFlight(r.pool.QueryRow(ctx, query, flightID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrNotFound
		}
		return nil, fmt.Errorf("get flight: %w", err)
	}
	return &f, nil
}

func (r *PostgresFlightRepository) ReserveSeats(ctx context.Context, flightID, bookingID uuid.UUID, seatCount int32) (*model.ReserveResult, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin reserve tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Consistent lock order across all write transactions: lock flights row FIRST, then seat_reservations.
	var (
		originIATA      string
		destinationIATA string
		availableSeats  int32
		flightStatusStr string
	)
	err = tx.QueryRow(ctx, `
		SELECT TRIM(origin_iata), TRIM(destination_iata), available_seats, status
		FROM flights
		WHERE id = $1
		FOR UPDATE`, flightID).Scan(&originIATA, &destinationIATA, &availableSeats, &flightStatusStr)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrNotFound
		}
		return nil, fmt.Errorf("lock flight for reserve: %w", err)
	}

	// Idempotency check BEFORE seat/status checks so retries of a succeeded reservation
	// always return the existing ACTIVE reservation even if remaining seats reached 0.
	var existing model.SeatReservation
	var existingStatus string
	err = tx.QueryRow(ctx, `
		SELECT id, flight_id, booking_id, seat_count, status, created_at, updated_at
		FROM seat_reservations
		WHERE booking_id = $1
		FOR UPDATE`, bookingID).Scan(
		&existing.ID,
		&existing.FlightID,
		&existing.BookingID,
		&existing.SeatCount,
		&existingStatus,
		&existing.CreatedAt,
		&existing.UpdatedAt,
	)
	if err == nil {
		existing.Status = model.ReservationStatus(existingStatus)
		if existing.Status == model.ReservationStatusActive &&
			existing.FlightID == flightID &&
			existing.SeatCount == seatCount {
			if err := tx.Commit(ctx); err != nil {
				return nil, fmt.Errorf("commit idempotent reserve tx: %w", err)
			}
			return &model.ReserveResult{
				Reservation:     existing,
				RemainingSeats:  availableSeats,
				OriginIATA:      originIATA,
				DestinationIATA: destinationIATA,
				IdempotentHit:   true,
			}, nil
		}
		return nil, model.ErrReservationConflict
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("check existing reservation: %w", err)
	}

	if model.FlightStatus(flightStatusStr) != model.FlightStatusScheduled {
		return nil, model.ErrFlightNotScheduled
	}
	if availableSeats < seatCount {
		return nil, model.ErrInsufficientSeats
	}

	var remainingSeats int32
	err = tx.QueryRow(ctx, `
		UPDATE flights
		SET available_seats = available_seats - $1,
		    updated_at = NOW()
		WHERE id = $2
		RETURNING available_seats`, seatCount, flightID).Scan(&remainingSeats)
	if err != nil {
		return nil, fmt.Errorf("decrement available seats: %w", err)
	}

	reservationID := uuid.New()
	var created model.SeatReservation
	var createdStatus string
	err = tx.QueryRow(ctx, `
		INSERT INTO seat_reservations (id, flight_id, booking_id, seat_count, status)
		VALUES ($1, $2, $3, $4, 'ACTIVE')
		RETURNING id, flight_id, booking_id, seat_count, status, created_at, updated_at`,
		reservationID, flightID, bookingID, seatCount).Scan(
		&created.ID,
		&created.FlightID,
		&created.BookingID,
		&created.SeatCount,
		&createdStatus,
		&created.CreatedAt,
		&created.UpdatedAt,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, model.ErrReservationConflict
		}
		return nil, fmt.Errorf("insert seat reservation: %w", err)
	}
	created.Status = model.ReservationStatus(createdStatus)

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit reserve tx: %w", err)
	}

	return &model.ReserveResult{
		Reservation:     created,
		RemainingSeats:  remainingSeats,
		OriginIATA:      originIATA,
		DestinationIATA: destinationIATA,
		IdempotentHit:   false,
	}, nil
}

func (r *PostgresFlightRepository) ReleaseReservation(ctx context.Context, bookingID uuid.UUID) (*model.ReleaseResult, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin release tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// First resolve flight_id without locking so we can lock flights BEFORE seat_reservations
	// (identical lock ordering to ReserveSeats -> deadlock-free).
	var flightID uuid.UUID
	err = tx.QueryRow(ctx, `SELECT flight_id FROM seat_reservations WHERE booking_id = $1`, bookingID).Scan(&flightID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrNotFound
		}
		return nil, fmt.Errorf("lookup reservation flight_id: %w", err)
	}

	var (
		originIATA      string
		destinationIATA string
		availableSeats  int32
	)
	err = tx.QueryRow(ctx, `
		SELECT TRIM(origin_iata), TRIM(destination_iata), available_seats
		FROM flights
		WHERE id = $1
		FOR UPDATE`, flightID).Scan(&originIATA, &destinationIATA, &availableSeats)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrNotFound
		}
		return nil, fmt.Errorf("lock flight for release: %w", err)
	}

	var res model.SeatReservation
	var statusStr string
	err = tx.QueryRow(ctx, `
		SELECT id, flight_id, booking_id, seat_count, status, created_at, updated_at
		FROM seat_reservations
		WHERE booking_id = $1
		FOR UPDATE`, bookingID).Scan(
		&res.ID,
		&res.FlightID,
		&res.BookingID,
		&res.SeatCount,
		&statusStr,
		&res.CreatedAt,
		&res.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrNotFound
		}
		return nil, fmt.Errorf("lock reservation for release: %w", err)
	}
	res.Status = model.ReservationStatus(statusStr)

	// Idempotent release: already RELEASED returns success without double-restoring seats.
	if res.Status == model.ReservationStatusReleased {
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit idempotent release tx: %w", err)
		}
		return &model.ReleaseResult{
			Reservation:     res,
			RemainingSeats:  availableSeats,
			FlightID:        flightID,
			OriginIATA:      originIATA,
			DestinationIATA: destinationIATA,
			IdempotentHit:   true,
		}, nil
	}

	if res.Status != model.ReservationStatusActive {
		return nil, model.ErrInvalidTransition
	}

	var remainingSeats int32
	err = tx.QueryRow(ctx, `
		UPDATE flights
		SET available_seats = available_seats + $1,
		    updated_at = NOW()
		WHERE id = $2
		RETURNING available_seats`, res.SeatCount, flightID).Scan(&remainingSeats)
	if err != nil {
		return nil, fmt.Errorf("restore available seats: %w", err)
	}

	err = tx.QueryRow(ctx, `
		UPDATE seat_reservations
		SET status = 'RELEASED',
		    updated_at = NOW()
		WHERE id = $1
		RETURNING updated_at`, res.ID).Scan(&res.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("mark reservation released: %w", err)
	}
	res.Status = model.ReservationStatusReleased

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit release tx: %w", err)
	}

	return &model.ReleaseResult{
		Reservation:     res,
		RemainingSeats:  remainingSeats,
		FlightID:        flightID,
		OriginIATA:      originIATA,
		DestinationIATA: destinationIATA,
		IdempotentHit:   false,
	}, nil
}

func (r *PostgresFlightRepository) UpdateFlight(ctx context.Context, flightID uuid.UUID, priceMinor *int64, status *model.FlightStatus) (*model.Flight, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin update flight tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var currentPrice int64
	var currentStatus string
	err = tx.QueryRow(ctx, `SELECT price_minor, status FROM flights WHERE id = $1 FOR UPDATE`, flightID).
		Scan(&currentPrice, &currentStatus)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrNotFound
		}
		return nil, fmt.Errorf("lock flight for update: %w", err)
	}

	newPrice := currentPrice
	if priceMinor != nil {
		newPrice = *priceMinor
	}
	newStatus := currentStatus
	if status != nil {
		newStatus = string(*status)
	}

	_, err = tx.Exec(ctx, `
		UPDATE flights
		SET price_minor = $1,
		    status = $2,
		    updated_at = NOW()
		WHERE id = $3`, newPrice, newStatus, flightID)
	if err != nil {
		return nil, fmt.Errorf("update flight: %w", err)
	}

	updated, err := scanFlight(tx.QueryRow(ctx, flightSelectBase+`WHERE f.id = $1`, flightID))
	if err != nil {
		return nil, fmt.Errorf("reload updated flight: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit update flight tx: %w", err)
	}

	return &updated, nil
}
