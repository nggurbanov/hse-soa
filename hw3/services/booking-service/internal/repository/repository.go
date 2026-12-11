package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"soa-hw3/services/booking-service/internal/model"
)

type BookingRepository interface {
	Create(ctx context.Context, booking model.Booking) (*model.Booking, error)
	GetByID(ctx context.Context, id uuid.UUID) (*model.Booking, error)
	ListByUserID(ctx context.Context, userID string) ([]model.Booking, error)
	MarkCancelled(ctx context.Context, id uuid.UUID) (*model.Booking, error)
	Ping(ctx context.Context) error
}

type PostgresBookingRepository struct {
	pool *pgxpool.Pool
}

func NewPostgresBookingRepository(pool *pgxpool.Pool) *PostgresBookingRepository {
	return &PostgresBookingRepository{pool: pool}
}

func scanBooking(row pgx.Row) (model.Booking, error) {
	var b model.Booking
	var statusStr string
	err := row.Scan(
		&b.ID,
		&b.UserID,
		&b.FlightID,
		&b.PassengerName,
		&b.PassengerEmail,
		&b.SeatCount,
		&b.TotalPriceMinor,
		&b.Currency,
		&statusStr,
		&b.CreatedAt,
		&b.UpdatedAt,
	)
	if err != nil {
		return model.Booking{}, err
	}
	b.Status = model.BookingStatus(statusStr)
	return b, nil
}

func (r *PostgresBookingRepository) Create(ctx context.Context, booking model.Booking) (*model.Booking, error) {
	const query = `
		INSERT INTO bookings (
			id, user_id, flight_id, passenger_name, passenger_email,
			seat_count, total_price_minor, currency, status
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		RETURNING
			id, user_id, flight_id, passenger_name, passenger_email,
			seat_count, total_price_minor, TRIM(currency), status, created_at, updated_at`

	created, err := scanBooking(r.pool.QueryRow(ctx, query,
		booking.ID,
		booking.UserID,
		booking.FlightID,
		booking.PassengerName,
		booking.PassengerEmail,
		booking.SeatCount,
		booking.TotalPriceMinor,
		booking.Currency,
		string(booking.Status),
	))
	if err != nil {
		return nil, fmt.Errorf("insert booking: %w", err)
	}
	return &created, nil
}

func (r *PostgresBookingRepository) GetByID(ctx context.Context, id uuid.UUID) (*model.Booking, error) {
	const query = `
		SELECT
			id, user_id, flight_id, passenger_name, passenger_email,
			seat_count, total_price_minor, TRIM(currency), status, created_at, updated_at
		FROM bookings
		WHERE id = $1`

	b, err := scanBooking(r.pool.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrNotFound
		}
		return nil, fmt.Errorf("get booking: %w", err)
	}
	return &b, nil
}

func (r *PostgresBookingRepository) ListByUserID(ctx context.Context, userID string) ([]model.Booking, error) {
	const query = `
		SELECT
			id, user_id, flight_id, passenger_name, passenger_email,
			seat_count, total_price_minor, TRIM(currency), status, created_at, updated_at
		FROM bookings
		WHERE user_id = $1
		ORDER BY created_at DESC`

	rows, err := r.pool.Query(ctx, query, userID)
	if err != nil {
		return nil, fmt.Errorf("list bookings: %w", err)
	}
	defer rows.Close()

	bookings := make([]model.Booking, 0)
	for rows.Next() {
		b, err := scanBooking(rows)
		if err != nil {
			return nil, fmt.Errorf("scan booking: %w", err)
		}
		bookings = append(bookings, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate bookings: %w", err)
	}
	return bookings, nil
}

func (r *PostgresBookingRepository) MarkCancelled(ctx context.Context, id uuid.UUID) (*model.Booking, error) {
	const query = `
		UPDATE bookings
		SET status = 'CANCELLED',
		    updated_at = NOW()
		WHERE id = $1 AND status = 'CONFIRMED'
		RETURNING
			id, user_id, flight_id, passenger_name, passenger_email,
			seat_count, total_price_minor, TRIM(currency), status, created_at, updated_at`

	updated, err := scanBooking(r.pool.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Distinguish between missing row and already-cancelled row.
			existing, getErr := r.GetByID(ctx, id)
			if getErr != nil {
				return nil, getErr
			}
			if existing.Status == model.BookingStatusCancelled {
				return nil, model.ErrAlreadyCancelled
			}
			return nil, model.ErrAlreadyCancelled
		}
		return nil, fmt.Errorf("cancel booking: %w", err)
	}
	return &updated, nil
}

func (r *PostgresBookingRepository) Ping(ctx context.Context) error {
	return r.pool.Ping(ctx)
}
