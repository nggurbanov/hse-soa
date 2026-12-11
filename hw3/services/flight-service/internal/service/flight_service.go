package service

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	flightv1 "soa-hw3/gen/flight/v1"
	"soa-hw3/services/flight-service/internal/cache"
	"soa-hw3/services/flight-service/internal/model"
	"soa-hw3/services/flight-service/internal/repository"
)

type FlightGRPCService struct {
	flightv1.UnimplementedFlightServiceServer
	repo   repository.FlightRepository
	cache  cache.FlightCache
	logger *slog.Logger
}

func NewFlightGRPCService(repo repository.FlightRepository, flightCache cache.FlightCache, logger *slog.Logger) *FlightGRPCService {
	if logger == nil {
		logger = slog.Default()
	}
	return &FlightGRPCService{
		repo:   repo,
		cache:  flightCache,
		logger: logger,
	}
}

func (s *FlightGRPCService) SearchFlights(ctx context.Context, req *flightv1.SearchFlightsRequest) (*flightv1.SearchFlightsResponse, error) {
	origin := strings.ToUpper(strings.TrimSpace(req.GetOrigin()))
	destination := strings.ToUpper(strings.TrimSpace(req.GetDestination()))

	if !isValidIATA(origin) {
		return nil, status.Error(codes.InvalidArgument, "origin must be a 3-letter IATA airport code")
	}
	if !isValidIATA(destination) {
		return nil, status.Error(codes.InvalidArgument, "destination must be a 3-letter IATA airport code")
	}
	if origin == destination {
		return nil, status.Error(codes.InvalidArgument, "origin and destination must differ")
	}

	var datePtr *time.Time
	dateKey := "all"
	if req.GetDate() != nil {
		if err := req.GetDate().CheckValid(); err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid date timestamp")
		}
		t := req.GetDate().AsTime().UTC()
		datePtr = &t
		dateKey = t.Format("2006-01-02")
	}

	if s.cache != nil {
		if cached, hit := s.cache.GetSearch(ctx, origin, destination, dateKey); hit {
			return toSearchResponse(cached), nil
		}
	}

	flights, err := s.repo.SearchFlights(ctx, origin, destination, datePtr)
	if err != nil {
		return nil, mapError(err)
	}

	if s.cache != nil {
		s.cache.SetSearch(ctx, origin, destination, dateKey, flights)
	}

	return toSearchResponse(flights), nil
}

func (s *FlightGRPCService) GetFlight(ctx context.Context, req *flightv1.GetFlightRequest) (*flightv1.GetFlightResponse, error) {
	flightID, err := uuid.Parse(strings.TrimSpace(req.GetFlightId()))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "flight_id must be a valid UUID")
	}

	if s.cache != nil {
		if cached, hit := s.cache.GetFlight(ctx, flightID.String()); hit {
			return &flightv1.GetFlightResponse{Flight: cached.ToProto()}, nil
		}
	}

	flight, err := s.repo.GetFlight(ctx, flightID)
	if err != nil {
		return nil, mapError(err)
	}

	if s.cache != nil {
		s.cache.SetFlight(ctx, flight)
	}

	return &flightv1.GetFlightResponse{Flight: flight.ToProto()}, nil
}

func (s *FlightGRPCService) ReserveSeats(ctx context.Context, req *flightv1.ReserveSeatsRequest) (*flightv1.ReserveSeatsResponse, error) {
	flightID, err := uuid.Parse(strings.TrimSpace(req.GetFlightId()))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "flight_id must be a valid UUID")
	}
	bookingID, err := uuid.Parse(strings.TrimSpace(req.GetBookingId()))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "booking_id must be a valid UUID")
	}
	if req.GetSeatCount() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "seat_count must be greater than 0")
	}

	res, err := s.repo.ReserveSeats(ctx, flightID, bookingID, req.GetSeatCount())
	if err != nil {
		return nil, mapError(err)
	}

	if s.cache != nil && !res.IdempotentHit {
		s.cache.InvalidateFlight(ctx, flightID.String(), res.OriginIATA, res.DestinationIATA)
	}

	s.logger.Info("seats_reserved",
		"flight_id", flightID.String(),
		"booking_id", bookingID.String(),
		"seat_count", req.GetSeatCount(),
		"remaining_seats", res.RemainingSeats,
		"idempotent_hit", res.IdempotentHit,
	)

	return &flightv1.ReserveSeatsResponse{
		Reservation:    res.Reservation.ToProto(),
		RemainingSeats: res.RemainingSeats,
	}, nil
}

func (s *FlightGRPCService) ReleaseReservation(ctx context.Context, req *flightv1.ReleaseReservationRequest) (*flightv1.ReleaseReservationResponse, error) {
	bookingID, err := uuid.Parse(strings.TrimSpace(req.GetBookingId()))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "booking_id must be a valid UUID")
	}

	res, err := s.repo.ReleaseReservation(ctx, bookingID)
	if err != nil {
		return nil, mapError(err)
	}

	if s.cache != nil && !res.IdempotentHit {
		s.cache.InvalidateFlight(ctx, res.FlightID.String(), res.OriginIATA, res.DestinationIATA)
	}

	s.logger.Info("reservation_released",
		"flight_id", res.FlightID.String(),
		"booking_id", bookingID.String(),
		"remaining_seats", res.RemainingSeats,
		"idempotent_hit", res.IdempotentHit,
	)

	return &flightv1.ReleaseReservationResponse{
		Reservation:    res.Reservation.ToProto(),
		RemainingSeats: res.RemainingSeats,
	}, nil
}

func (s *FlightGRPCService) UpdateFlight(ctx context.Context, req *flightv1.UpdateFlightRequest) (*flightv1.UpdateFlightResponse, error) {
	flightID, err := uuid.Parse(strings.TrimSpace(req.GetFlightId()))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "flight_id must be a valid UUID")
	}
	if req.PriceMinor == nil && req.Status == nil {
		return nil, status.Error(codes.InvalidArgument, "at least one of price_minor or status must be provided")
	}

	var priceMinor *int64
	if req.PriceMinor != nil {
		if *req.PriceMinor <= 0 {
			return nil, status.Error(codes.InvalidArgument, "price_minor must be greater than 0")
		}
		v := *req.PriceMinor
		priceMinor = &v
	}

	var statusVal *model.FlightStatus
	if req.Status != nil {
		converted, err := model.FlightStatusFromProto(*req.Status)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid flight status")
		}
		statusVal = &converted
	}

	updated, err := s.repo.UpdateFlight(ctx, flightID, priceMinor, statusVal)
	if err != nil {
		return nil, mapError(err)
	}

	if s.cache != nil {
		s.cache.InvalidateFlight(ctx, updated.ID.String(), updated.OriginIATA, updated.DestinationIATA)
	}

	s.logger.Info("flight_updated",
		"flight_id", updated.ID.String(),
		"price_minor", updated.PriceMinor,
		"status", updated.Status,
	)

	return &flightv1.UpdateFlightResponse{
		Flight: updated.ToProto(),
	}, nil
}

func toSearchResponse(flights []model.Flight) *flightv1.SearchFlightsResponse {
	pbFlights := make([]*flightv1.Flight, 0, len(flights))
	for _, f := range flights {
		pbFlights = append(pbFlights, f.ToProto())
	}
	return &flightv1.SearchFlightsResponse{Flights: pbFlights}
}

func isValidIATA(code string) bool {
	if len(code) != 3 {
		return false
	}
	for i := 0; i < 3; i++ {
		if code[i] < 'A' || code[i] > 'Z' {
			return false
		}
	}
	return true
}

func mapError(err error) error {
	switch {
	case errors.Is(err, model.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, model.ErrInsufficientSeats):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, model.ErrFlightNotScheduled),
		errors.Is(err, model.ErrReservationConflict),
		errors.Is(err, model.ErrInvalidTransition):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, model.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request canceled")
	default:
		return status.Errorf(codes.Unavailable, "flight storage temporarily unavailable: %v", err)
	}
}
