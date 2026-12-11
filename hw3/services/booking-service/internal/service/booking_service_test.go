package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	flightv1 "soa-hw3/gen/flight/v1"
	"soa-hw3/services/booking-service/internal/model"
)

type memoryBookingRepo struct {
	mu       sync.Mutex
	bookings map[uuid.UUID]model.Booking
	failNext error
}

func newMemoryBookingRepo() *memoryBookingRepo {
	return &memoryBookingRepo{
		bookings: make(map[uuid.UUID]model.Booking),
	}
}

func (r *memoryBookingRepo) Create(ctx context.Context, b model.Booking) (*model.Booking, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failNext != nil {
		err := r.failNext
		r.failNext = nil
		return nil, err
	}
	now := time.Now().UTC()
	b.CreatedAt = now
	b.UpdatedAt = now
	r.bookings[b.ID] = b
	cp := b
	return &cp, nil
}

func (r *memoryBookingRepo) GetByID(ctx context.Context, id uuid.UUID) (*model.Booking, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.bookings[id]
	if !ok {
		return nil, model.ErrNotFound
	}
	cp := b
	return &cp, nil
}

func (r *memoryBookingRepo) ListByUserID(ctx context.Context, userID string) ([]model.Booking, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]model.Booking, 0)
	for _, b := range r.bookings {
		if b.UserID == userID {
			out = append(out, b)
		}
	}
	return out, nil
}

func (r *memoryBookingRepo) MarkCancelled(ctx context.Context, id uuid.UUID) (*model.Booking, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.bookings[id]
	if !ok {
		return nil, model.ErrNotFound
	}
	if b.Status == model.BookingStatusCancelled {
		return nil, model.ErrAlreadyCancelled
	}
	b.Status = model.BookingStatusCancelled
	b.UpdatedAt = time.Now().UTC()
	r.bookings[id] = b
	cp := b
	return &cp, nil
}

func (r *memoryBookingRepo) Ping(ctx context.Context) error { return nil }

type mockFlightClient struct {
	getFlightFn          func(ctx context.Context, in *flightv1.GetFlightRequest) (*flightv1.GetFlightResponse, error)
	searchFlightsFn      func(ctx context.Context, in *flightv1.SearchFlightsRequest) (*flightv1.SearchFlightsResponse, error)
	reserveSeatsFn       func(ctx context.Context, in *flightv1.ReserveSeatsRequest) (*flightv1.ReserveSeatsResponse, error)
	releaseReservationFn func(ctx context.Context, in *flightv1.ReleaseReservationRequest) (*flightv1.ReleaseReservationResponse, error)
	updateFlightFn       func(ctx context.Context, in *flightv1.UpdateFlightRequest) (*flightv1.UpdateFlightResponse, error)
}

func (m *mockFlightClient) SearchFlights(ctx context.Context, in *flightv1.SearchFlightsRequest, opts ...grpc.CallOption) (*flightv1.SearchFlightsResponse, error) {
	return m.searchFlightsFn(ctx, in)
}
func (m *mockFlightClient) GetFlight(ctx context.Context, in *flightv1.GetFlightRequest, opts ...grpc.CallOption) (*flightv1.GetFlightResponse, error) {
	return m.getFlightFn(ctx, in)
}
func (m *mockFlightClient) ReserveSeats(ctx context.Context, in *flightv1.ReserveSeatsRequest, opts ...grpc.CallOption) (*flightv1.ReserveSeatsResponse, error) {
	return m.reserveSeatsFn(ctx, in)
}
func (m *mockFlightClient) ReleaseReservation(ctx context.Context, in *flightv1.ReleaseReservationRequest, opts ...grpc.CallOption) (*flightv1.ReleaseReservationResponse, error) {
	return m.releaseReservationFn(ctx, in)
}
func (m *mockFlightClient) UpdateFlight(ctx context.Context, in *flightv1.UpdateFlightRequest, opts ...grpc.CallOption) (*flightv1.UpdateFlightResponse, error) {
	return m.updateFlightFn(ctx, in)
}

func TestBookingService_CreateAndCancelFlow(t *testing.T) {
	repo := newMemoryBookingRepo()
	flightID := uuid.MustParse("11111111-1111-1111-1111-111111111101")

	var reservedBookingID string
	var releasedBookingID string
	client := &mockFlightClient{
		getFlightFn: func(ctx context.Context, in *flightv1.GetFlightRequest) (*flightv1.GetFlightResponse, error) {
			return &flightv1.GetFlightResponse{
				Flight: &flightv1.Flight{
					Id:             flightID.String(),
					PriceMinor:     550000,
					Currency:       "RUB",
					AvailableSeats: 150,
					Status:         flightv1.FlightStatus_FLIGHT_STATUS_SCHEDULED,
				},
			}, nil
		},
		reserveSeatsFn: func(ctx context.Context, in *flightv1.ReserveSeatsRequest) (*flightv1.ReserveSeatsResponse, error) {
			reservedBookingID = in.GetBookingId()
			return &flightv1.ReserveSeatsResponse{RemainingSeats: 148}, nil
		},
		releaseReservationFn: func(ctx context.Context, in *flightv1.ReleaseReservationRequest) (*flightv1.ReleaseReservationResponse, error) {
			releasedBookingID = in.GetBookingId()
			return &flightv1.ReleaseReservationResponse{RemainingSeats: 150}, nil
		},
	}

	svc := NewBookingService(repo, client, nil)
	booking, err := svc.CreateBooking(context.Background(), model.CreateBookingInput{
		UserID:         "user-42",
		FlightID:       flightID,
		PassengerName:  "Ivan Petrov",
		PassengerEmail: "ivan@example.com",
		SeatCount:      2,
	})
	if err != nil {
		t.Fatalf("CreateBooking failed: %v", err)
	}
	if booking.ID.String() != reservedBookingID {
		t.Fatalf("expected booking ID %s to match pre-generated reservation booking_id %s", booking.ID, reservedBookingID)
	}
	if booking.TotalPriceMinor != 1100000 || booking.Status != model.BookingStatusConfirmed {
		t.Fatalf("unexpected booking state: %+v", booking)
	}

	// Cancel booking -> calls ReleaseReservation and sets CANCELLED.
	cancelled, err := svc.CancelBooking(context.Background(), booking.ID)
	if err != nil {
		t.Fatalf("CancelBooking failed: %v", err)
	}
	if releasedBookingID != booking.ID.String() || cancelled.Status != model.BookingStatusCancelled {
		t.Fatalf("unexpected cancel outcome: released=%s booking=%+v", releasedBookingID, cancelled)
	}

	// Second cancel returns ErrAlreadyCancelled.
	_, err = svc.CancelBooking(context.Background(), booking.ID)
	if !errors.Is(err, model.ErrAlreadyCancelled) {
		t.Fatalf("expected ErrAlreadyCancelled on repeat cancel, got %v", err)
	}
}

func TestBookingService_CompensatesWhenLocalDBWriteFails(t *testing.T) {
	repo := newMemoryBookingRepo()
	repo.failNext = errors.New("simulated booking-db outage")

	flightID := uuid.MustParse("11111111-1111-1111-1111-111111111101")
	var reservedID, compensatedID string

	client := &mockFlightClient{
		getFlightFn: func(ctx context.Context, in *flightv1.GetFlightRequest) (*flightv1.GetFlightResponse, error) {
			return &flightv1.GetFlightResponse{
				Flight: &flightv1.Flight{Id: flightID.String(), PriceMinor: 550000, Currency: "RUB"},
			}, nil
		},
		reserveSeatsFn: func(ctx context.Context, in *flightv1.ReserveSeatsRequest) (*flightv1.ReserveSeatsResponse, error) {
			reservedID = in.GetBookingId()
			return &flightv1.ReserveSeatsResponse{RemainingSeats: 149}, nil
		},
		releaseReservationFn: func(ctx context.Context, in *flightv1.ReleaseReservationRequest) (*flightv1.ReleaseReservationResponse, error) {
			compensatedID = in.GetBookingId()
			return &flightv1.ReleaseReservationResponse{RemainingSeats: 150}, nil
		},
	}

	svc := NewBookingService(repo, client, nil)
	_, err := svc.CreateBooking(context.Background(), model.CreateBookingInput{
		UserID:         "user-42",
		FlightID:       flightID,
		PassengerName:  "Anna Smirnova",
		PassengerEmail: "anna@example.com",
		SeatCount:      1,
	})
	if err == nil {
		t.Fatal("expected error when local DB insert fails")
	}
	if reservedID == "" || compensatedID != reservedID {
		t.Fatalf("expected compensation ReleaseReservation(%s), got %q", reservedID, compensatedID)
	}
}

func TestBookingService_PropagatesResourceExhaustedWithoutWritingDB(t *testing.T) {
	repo := newMemoryBookingRepo()
	flightID := uuid.MustParse("11111111-1111-1111-1111-111111111105")

	client := &mockFlightClient{
		getFlightFn: func(ctx context.Context, in *flightv1.GetFlightRequest) (*flightv1.GetFlightResponse, error) {
			return &flightv1.GetFlightResponse{
				Flight: &flightv1.Flight{Id: flightID.String(), PriceMinor: 760000, Currency: "RUB"},
			}, nil
		},
		reserveSeatsFn: func(ctx context.Context, in *flightv1.ReserveSeatsRequest) (*flightv1.ReserveSeatsResponse, error) {
			return nil, status.Error(codes.ResourceExhausted, "insufficient available seats")
		},
	}

	svc := NewBookingService(repo, client, nil)
	_, err := svc.CreateBooking(context.Background(), model.CreateBookingInput{
		UserID:         "user-99",
		FlightID:       flightID,
		PassengerName:  "Petr Sidorov",
		PassengerEmail: "petr@example.com",
		SeatCount:      10,
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted, got %v", err)
	}
	if len(repo.bookings) != 0 {
		t.Fatalf("expected 0 persisted bookings on failed reserve, got %d", len(repo.bookings))
	}
}
