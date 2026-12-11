package service

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	flightv1 "soa-hw3/gen/flight/v1"
	"soa-hw3/services/booking-service/internal/model"
	"soa-hw3/services/booking-service/internal/repository"
)

type BookingService struct {
	repo         repository.BookingRepository
	flightClient flightv1.FlightServiceClient
	logger       *slog.Logger
}

func NewBookingService(repo repository.BookingRepository, flightClient flightv1.FlightServiceClient, logger *slog.Logger) *BookingService {
	if logger == nil {
		logger = slog.Default()
	}
	return &BookingService{
		repo:         repo,
		flightClient: flightClient,
		logger:       logger,
	}
}

func (s *BookingService) SearchFlights(ctx context.Context, origin, destination string, date *time.Time) ([]model.FlightView, error) {
	origin = strings.ToUpper(strings.TrimSpace(origin))
	destination = strings.ToUpper(strings.TrimSpace(destination))
	if len(origin) != 3 || len(destination) != 3 {
		return nil, fmt.Errorf("%w: origin and destination must be 3-letter IATA codes", model.ErrInvalidInput)
	}

	req := &flightv1.SearchFlightsRequest{
		Origin:      origin,
		Destination: destination,
	}
	if date != nil {
		req.Date = timestamppb.New(date.UTC())
	}

	resp, err := s.flightClient.SearchFlights(ctx, req)
	if err != nil {
		return nil, err
	}

	out := make([]model.FlightView, 0, len(resp.GetFlights()))
	for _, f := range resp.GetFlights() {
		out = append(out, model.FlightViewFromProto(f))
	}
	return out, nil
}

func (s *BookingService) GetFlight(ctx context.Context, flightID uuid.UUID) (*model.FlightView, error) {
	resp, err := s.flightClient.GetFlight(ctx, &flightv1.GetFlightRequest{
		FlightId: flightID.String(),
	})
	if err != nil {
		return nil, err
	}
	view := model.FlightViewFromProto(resp.GetFlight())
	return &view, nil
}

func (s *BookingService) UpdateFlight(ctx context.Context, flightID uuid.UUID, input model.UpdateFlightInput) (*model.FlightView, error) {
	if input.PriceMinor == nil && input.Status == nil {
		return nil, fmt.Errorf("%w: price_minor or status is required", model.ErrInvalidInput)
	}

	req := &flightv1.UpdateFlightRequest{
		FlightId: flightID.String(),
	}
	if input.PriceMinor != nil {
		if *input.PriceMinor <= 0 {
			return nil, fmt.Errorf("%w: price_minor must be > 0", model.ErrInvalidInput)
		}
		v := *input.PriceMinor
		req.PriceMinor = &v
	}
	if input.Status != nil {
		st, err := model.ParseProtoFlightStatus(strings.ToUpper(strings.TrimSpace(*input.Status)))
		if err != nil {
			return nil, fmt.Errorf("%w: invalid status", model.ErrInvalidInput)
		}
		req.Status = &st
	}

	resp, err := s.flightClient.UpdateFlight(ctx, req)
	if err != nil {
		return nil, err
	}
	view := model.FlightViewFromProto(resp.GetFlight())
	return &view, nil
}

// CreateBooking orchestrates booking creation across FlightService (gRPC) and booking-db:
//  1. Pre-generate booking_id (serves as ReserveSeats idempotency key).
//  2. GetFlight to validate flight & capture current price snapshot.
//  3. ReserveSeats atomically in FlightService.
//  4. Persist CONFIRMED booking in booking-db with total_price_minor = seat_count * price_minor.
//  5. Compensate via ReleaseReservation if step 4 fails.
func (s *BookingService) CreateBooking(ctx context.Context, input model.CreateBookingInput) (*model.Booking, error) {
	input.UserID = strings.TrimSpace(input.UserID)
	input.PassengerName = strings.TrimSpace(input.PassengerName)
	input.PassengerEmail = strings.TrimSpace(input.PassengerEmail)

	if input.UserID == "" {
		return nil, fmt.Errorf("%w: user_id is required", model.ErrInvalidInput)
	}
	if input.FlightID == uuid.Nil {
		return nil, fmt.Errorf("%w: flight_id is required", model.ErrInvalidInput)
	}
	if input.PassengerName == "" {
		return nil, fmt.Errorf("%w: passenger_name is required", model.ErrInvalidInput)
	}
	if input.PassengerEmail == "" || !strings.Contains(input.PassengerEmail, "@") {
		return nil, fmt.Errorf("%w: valid passenger_email is required", model.ErrInvalidInput)
	}
	if input.SeatCount <= 0 {
		return nil, fmt.Errorf("%w: seat_count must be > 0", model.ErrInvalidInput)
	}

	bookingID := uuid.New()

	flightResp, err := s.flightClient.GetFlight(ctx, &flightv1.GetFlightRequest{
		FlightId: input.FlightID.String(),
	})
	if err != nil {
		return nil, err
	}
	flight := flightResp.GetFlight()

	_, err = s.flightClient.ReserveSeats(ctx, &flightv1.ReserveSeatsRequest{
		FlightId:  input.FlightID.String(),
		BookingId: bookingID.String(),
		SeatCount: input.SeatCount,
	})
	if err != nil {
		return nil, err
	}

	totalPriceMinor := int64(input.SeatCount) * flight.GetPriceMinor()
	currency := strings.TrimSpace(flight.GetCurrency())
	if currency == "" {
		currency = "RUB"
	}

	booking := model.Booking{
		ID:              bookingID,
		UserID:          input.UserID,
		FlightID:        input.FlightID,
		PassengerName:   input.PassengerName,
		PassengerEmail:  input.PassengerEmail,
		SeatCount:       input.SeatCount,
		TotalPriceMinor: totalPriceMinor,
		Currency:        currency,
		Status:          model.BookingStatusConfirmed,
	}

	created, err := s.repo.Create(ctx, booking)
	if err != nil {
		s.logger.Error("booking_db_insert_failed_compensating",
			"booking_id", bookingID.String(),
			"flight_id", input.FlightID.String(),
			"error", err,
		)
		compCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, relErr := s.flightClient.ReleaseReservation(compCtx, &flightv1.ReleaseReservationRequest{
			BookingId: bookingID.String(),
		}); relErr != nil {
			s.logger.Error("booking_compensation_release_failed",
				"booking_id", bookingID.String(),
				"error", relErr,
			)
		} else {
			s.logger.Info("booking_compensation_release_succeeded",
				"booking_id", bookingID.String(),
			)
		}
		return nil, fmt.Errorf("persist booking: %w", err)
	}

	s.logger.Info("booking_created",
		"booking_id", created.ID.String(),
		"user_id", created.UserID,
		"flight_id", created.FlightID.String(),
		"seat_count", created.SeatCount,
		"total_price_minor", created.TotalPriceMinor,
	)

	return created, nil
}

func (s *BookingService) GetBooking(ctx context.Context, bookingID uuid.UUID) (*model.Booking, error) {
	return s.repo.GetByID(ctx, bookingID)
}

func (s *BookingService) ListBookings(ctx context.Context, userID string) ([]model.Booking, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, fmt.Errorf("%w: user_id query parameter is required", model.ErrInvalidInput)
	}
	return s.repo.ListByUserID(ctx, userID)
}

func (s *BookingService) CancelBooking(ctx context.Context, bookingID uuid.UUID) (*model.Booking, error) {
	existing, err := s.repo.GetByID(ctx, bookingID)
	if err != nil {
		return nil, err
	}
	if existing.Status != model.BookingStatusConfirmed {
		return nil, model.ErrAlreadyCancelled
	}

	_, err = s.flightClient.ReleaseReservation(ctx, &flightv1.ReleaseReservationRequest{
		BookingId: bookingID.String(),
	})
	if err != nil {
		return nil, err
	}

	cancelled, err := s.repo.MarkCancelled(ctx, bookingID)
	if err != nil {
		return nil, err
	}

	s.logger.Info("booking_cancelled",
		"booking_id", cancelled.ID.String(),
		"flight_id", cancelled.FlightID.String(),
	)

	return cancelled, nil
}

func (s *BookingService) PingDB(ctx context.Context) error {
	return s.repo.Ping(ctx)
}
