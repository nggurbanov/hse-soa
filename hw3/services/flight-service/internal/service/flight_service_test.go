package service

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	flightv1 "soa-hw3/gen/flight/v1"
	"soa-hw3/services/flight-service/internal/cache"
	"soa-hw3/services/flight-service/internal/model"
)

type memoryFlightRepo struct {
	mu           sync.Mutex
	flights      map[uuid.UUID]model.Flight
	reservations map[uuid.UUID]model.SeatReservation // keyed by booking_id
	getCalls     int
	searchCalls  int
}

func newMemoryFlightRepo() *memoryFlightRepo {
	f1 := model.Flight{
		ID:              uuid.MustParse("11111111-1111-1111-1111-111111111105"),
		FlightNumber:    "U6-305",
		AirlineCode:     "U6",
		AirlineName:     "Ural Airlines",
		OriginIATA:      "SVO",
		OriginCity:      "Moscow",
		DestinationIATA: "AER",
		DestinationCity: "Sochi",
		DepartureTime:   time.Date(2026, 6, 16, 18, 0, 0, 0, time.UTC),
		ArrivalTime:     time.Date(2026, 6, 16, 21, 40, 0, 0, time.UTC),
		TotalSeats:      3,
		AvailableSeats:  3,
		PriceMinor:      760000,
		Currency:        "RUB",
		Status:          model.FlightStatusScheduled,
	}
	return &memoryFlightRepo{
		flights:      map[uuid.UUID]model.Flight{f1.ID: f1},
		reservations: make(map[uuid.UUID]model.SeatReservation),
	}
}

func (r *memoryFlightRepo) SearchFlights(ctx context.Context, origin, destination string, date *time.Time) ([]model.Flight, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.searchCalls++
	out := make([]model.Flight, 0)
	for _, f := range r.flights {
		if f.OriginIATA == origin && f.DestinationIATA == destination && f.Status == model.FlightStatusScheduled {
			if date == nil || f.DepartureTime.UTC().Format("2006-01-02") == date.UTC().Format("2006-01-02") {
				out = append(out, f)
			}
		}
	}
	return out, nil
}

func (r *memoryFlightRepo) GetFlight(ctx context.Context, flightID uuid.UUID) (*model.Flight, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.getCalls++
	f, ok := r.flights[flightID]
	if !ok {
		return nil, model.ErrNotFound
	}
	cp := f
	return &cp, nil
}

func (r *memoryFlightRepo) ReserveSeats(ctx context.Context, flightID, bookingID uuid.UUID, seatCount int32) (*model.ReserveResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f, ok := r.flights[flightID]
	if !ok {
		return nil, model.ErrNotFound
	}
	if existing, exists := r.reservations[bookingID]; exists {
		if existing.Status == model.ReservationStatusActive && existing.FlightID == flightID && existing.SeatCount == seatCount {
			return &model.ReserveResult{
				Reservation:     existing,
				RemainingSeats:  f.AvailableSeats,
				OriginIATA:      f.OriginIATA,
				DestinationIATA: f.DestinationIATA,
				IdempotentHit:   true,
			}, nil
		}
		return nil, model.ErrReservationConflict
	}
	if f.Status != model.FlightStatusScheduled {
		return nil, model.ErrFlightNotScheduled
	}
	if f.AvailableSeats < seatCount {
		return nil, model.ErrInsufficientSeats
	}
	f.AvailableSeats -= seatCount
	r.flights[flightID] = f
	now := time.Now().UTC()
	res := model.SeatReservation{
		ID:        uuid.New(),
		FlightID:  flightID,
		BookingID: bookingID,
		SeatCount: seatCount,
		Status:    model.ReservationStatusActive,
		CreatedAt: now,
		UpdatedAt: now,
	}
	r.reservations[bookingID] = res
	return &model.ReserveResult{
		Reservation:     res,
		RemainingSeats:  f.AvailableSeats,
		OriginIATA:      f.OriginIATA,
		DestinationIATA: f.DestinationIATA,
		IdempotentHit:   false,
	}, nil
}

func (r *memoryFlightRepo) ReleaseReservation(ctx context.Context, bookingID uuid.UUID) (*model.ReleaseResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.reservations[bookingID]
	if !ok {
		return nil, model.ErrNotFound
	}
	f := r.flights[res.FlightID]
	if res.Status == model.ReservationStatusReleased {
		return &model.ReleaseResult{
			Reservation:     res,
			RemainingSeats:  f.AvailableSeats,
			FlightID:        f.ID,
			OriginIATA:      f.OriginIATA,
			DestinationIATA: f.DestinationIATA,
			IdempotentHit:   true,
		}, nil
	}
	if res.Status != model.ReservationStatusActive {
		return nil, model.ErrInvalidTransition
	}
	f.AvailableSeats += res.SeatCount
	r.flights[f.ID] = f
	res.Status = model.ReservationStatusReleased
	res.UpdatedAt = time.Now().UTC()
	r.reservations[bookingID] = res
	return &model.ReleaseResult{
		Reservation:     res,
		RemainingSeats:  f.AvailableSeats,
		FlightID:        f.ID,
		OriginIATA:      f.OriginIATA,
		DestinationIATA: f.DestinationIATA,
		IdempotentHit:   false,
	}, nil
}

func (r *memoryFlightRepo) UpdateFlight(ctx context.Context, flightID uuid.UUID, priceMinor *int64, st *model.FlightStatus) (*model.Flight, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f, ok := r.flights[flightID]
	if !ok {
		return nil, model.ErrNotFound
	}
	if priceMinor != nil {
		f.PriceMinor = *priceMinor
	}
	if st != nil {
		f.Status = *st
	}
	r.flights[flightID] = f
	cp := f
	return &cp, nil
}

func TestFlightGRPCService_CacheAsideIdempotencyAndInvalidation(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	repo := newMemoryFlightRepo()
	fc := cache.NewRedisFlightCacheWithClient(rdb, 5*time.Minute, nil)
	svc := NewFlightGRPCService(repo, fc, nil)

	flightID := "11111111-1111-1111-1111-111111111105"
	ctx := context.Background()

	// 1. GetFlight twice -> 2nd served from Redis cache (repo.getCalls == 1).
	resp1, err := svc.GetFlight(ctx, &flightv1.GetFlightRequest{FlightId: flightID})
	if err != nil || resp1.GetFlight().GetAvailableSeats() != 3 {
		t.Fatalf("GetFlight #1 failed: resp=%v err=%v", resp1, err)
	}
	resp2, err := svc.GetFlight(ctx, &flightv1.GetFlightRequest{FlightId: flightID})
	if err != nil || resp2.GetFlight().GetAvailableSeats() != 3 {
		t.Fatalf("GetFlight #2 failed: resp=%v err=%v", resp2, err)
	}
	if repo.getCalls != 1 {
		t.Fatalf("expected 1 DB GetFlight call (2nd from cache), got %d", repo.getCalls)
	}

	// 2. SearchFlights twice -> 2nd served from Redis cache (repo.searchCalls == 1).
	searchReq := &flightv1.SearchFlightsRequest{
		Origin:      "SVO",
		Destination: "AER",
		Date:        timestamppb.New(time.Date(2026, 6, 16, 0, 0, 0, 0, time.UTC)),
	}
	if _, err := svc.SearchFlights(ctx, searchReq); err != nil {
		t.Fatalf("SearchFlights #1 failed: %v", err)
	}
	if _, err := svc.SearchFlights(ctx, searchReq); err != nil {
		t.Fatalf("SearchFlights #2 failed: %v", err)
	}
	if repo.searchCalls != 1 {
		t.Fatalf("expected 1 DB SearchFlights call, got %d", repo.searchCalls)
	}

	// 3. Reserve 3 seats (all seats) -> succeeds, remaining == 0, invalidates cache.
	bookingID := uuid.New().String()
	res1, err := svc.ReserveSeats(ctx, &flightv1.ReserveSeatsRequest{
		FlightId:  flightID,
		BookingId: bookingID,
		SeatCount: 3,
	})
	if err != nil || res1.GetRemainingSeats() != 0 {
		t.Fatalf("ReserveSeats failed: resp=%v err=%v", res1, err)
	}

	// 4. Idempotent retry with SAME booking_id even when 0 seats remain -> returns existing ACTIVE reservation!
	res2, err := svc.ReserveSeats(ctx, &flightv1.ReserveSeatsRequest{
		FlightId:  flightID,
		BookingId: bookingID,
		SeatCount: 3,
	})
	if err != nil {
		t.Fatalf("idempotent ReserveSeats retry failed: %v", err)
	}
	if res2.GetReservation().GetId() != res1.GetReservation().GetId() || res2.GetRemainingSeats() != 0 {
		t.Fatalf("idempotent retry mismatch: got %+v vs %+v", res2, res1)
	}

	// 5. Another booking_id attempting to reserve 1 seat -> RESOURCE_EXHAUSTED!
	_, err = svc.ReserveSeats(ctx, &flightv1.ReserveSeatsRequest{
		FlightId:  flightID,
		BookingId: uuid.New().String(),
		SeatCount: 1,
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted, got %v", err)
	}

	// 6. Verify cache was invalidated by ReserveSeats: GetFlight & SearchFlights read fresh available_seats == 0 from DB.
	resp3, err := svc.GetFlight(ctx, &flightv1.GetFlightRequest{FlightId: flightID})
	if err != nil || resp3.GetFlight().GetAvailableSeats() != 0 {
		t.Fatalf("expected fresh available_seats=0 after invalidation, got resp=%v err=%v", resp3, err)
	}
	if repo.getCalls != 2 {
		t.Fatalf("expected 2nd DB GetFlight after invalidation, got %d", repo.getCalls)
	}
	sResp, err := svc.SearchFlights(ctx, searchReq)
	if err != nil || len(sResp.GetFlights()) != 1 || sResp.GetFlights()[0].GetAvailableSeats() != 0 {
		t.Fatalf("expected fresh search available_seats=0, got %v err=%v", sResp, err)
	}
	if repo.searchCalls != 2 {
		t.Fatalf("expected 2nd DB SearchFlights after invalidation, got %d", repo.searchCalls)
	}

	// 7. ReleaseReservation restores 3 seats and is idempotent on repeat.
	rel1, err := svc.ReleaseReservation(ctx, &flightv1.ReleaseReservationRequest{BookingId: bookingID})
	if err != nil || rel1.GetRemainingSeats() != 3 || rel1.GetReservation().GetStatus() != flightv1.ReservationStatus_RESERVATION_STATUS_RELEASED {
		t.Fatalf("ReleaseReservation #1 failed: resp=%v err=%v", rel1, err)
	}
	rel2, err := svc.ReleaseReservation(ctx, &flightv1.ReleaseReservationRequest{BookingId: bookingID})
	if err != nil || rel2.GetRemainingSeats() != 3 {
		t.Fatalf("idempotent ReleaseReservation #2 failed: resp=%v err=%v", rel2, err)
	}

	// 8. UpdateFlight updates price and invalidates cache.
	newPrice := int64(820000)
	upd, err := svc.UpdateFlight(ctx, &flightv1.UpdateFlightRequest{
		FlightId:   flightID,
		PriceMinor: &newPrice,
	})
	if err != nil || upd.GetFlight().GetPriceMinor() != 820000 {
		t.Fatalf("UpdateFlight failed: resp=%v err=%v", upd, err)
	}
	resp4, err := svc.GetFlight(ctx, &flightv1.GetFlightRequest{FlightId: flightID})
	if err != nil || resp4.GetFlight().GetPriceMinor() != 820000 || resp4.GetFlight().GetAvailableSeats() != 3 {
		t.Fatalf("expected fresh updated flight after UpdateFlight invalidation, got %v err=%v", resp4, err)
	}

	// 9. Redis goes down -> GetFlight still succeeds seamlessly via DB fallback.
	mr.Close()
	resp5, err := svc.GetFlight(ctx, &flightv1.GetFlightRequest{FlightId: flightID})
	if err != nil || resp5.GetFlight().GetPriceMinor() != 820000 {
		t.Fatalf("expected DB fallback when Redis is down, got %v err=%v", resp5, err)
	}
}
