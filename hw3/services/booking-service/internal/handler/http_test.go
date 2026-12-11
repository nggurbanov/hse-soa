package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	flightv1 "soa-hw3/gen/flight/v1"
	"soa-hw3/services/booking-service/internal/grpcclient"
	"soa-hw3/services/booking-service/internal/model"
	"soa-hw3/services/booking-service/internal/service"
)

type stubBookingRepo struct{}

func (stubBookingRepo) Create(ctx context.Context, b model.Booking) (*model.Booking, error) {
	return &b, nil
}
func (stubBookingRepo) GetByID(ctx context.Context, id uuid.UUID) (*model.Booking, error) {
	return nil, model.ErrNotFound
}
func (stubBookingRepo) ListByUserID(ctx context.Context, userID string) ([]model.Booking, error) {
	return []model.Booking{}, nil
}
func (stubBookingRepo) MarkCancelled(ctx context.Context, id uuid.UUID) (*model.Booking, error) {
	return nil, model.ErrNotFound
}
func (stubBookingRepo) Ping(ctx context.Context) error { return nil }

type failingFlightClient struct {
	err error
}

func (c failingFlightClient) SearchFlights(ctx context.Context, in *flightv1.SearchFlightsRequest, opts ...grpc.CallOption) (*flightv1.SearchFlightsResponse, error) {
	return nil, c.err
}
func (c failingFlightClient) GetFlight(ctx context.Context, in *flightv1.GetFlightRequest, opts ...grpc.CallOption) (*flightv1.GetFlightResponse, error) {
	return nil, c.err
}
func (c failingFlightClient) ReserveSeats(ctx context.Context, in *flightv1.ReserveSeatsRequest, opts ...grpc.CallOption) (*flightv1.ReserveSeatsResponse, error) {
	return nil, c.err
}
func (c failingFlightClient) ReleaseReservation(ctx context.Context, in *flightv1.ReleaseReservationRequest, opts ...grpc.CallOption) (*flightv1.ReleaseReservationResponse, error) {
	return nil, c.err
}
func (c failingFlightClient) UpdateFlight(ctx context.Context, in *flightv1.UpdateFlightRequest, opts ...grpc.CallOption) (*flightv1.UpdateFlightResponse, error) {
	return nil, c.err
}

type fixedCBState struct{ state grpcclient.CircuitState }

func (f fixedCBState) State() grpcclient.CircuitState { return f.state }

func TestHTTPHandler_CircuitBreakerOpenReturns503(t *testing.T) {
	svc := service.NewBookingService(stubBookingRepo{}, failingFlightClient{err: grpcclient.ErrCircuitOpen}, nil)
	h := NewHTTPHandler(svc, fixedCBState{state: grpcclient.StateOpen}, nil)
	router := h.Router()

	req := httptest.NewRequest(http.MethodGet, "/flights/11111111-1111-1111-1111-111111111101", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected HTTP 503 when circuit breaker is open, got %d (%s)", rec.Code, rec.Body.String())
	}
	var payload map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("invalid json response: %v", err)
	}
	if payload["code"] != "CIRCUIT_BREAKER_OPEN" {
		t.Fatalf("expected code CIRCUIT_BREAKER_OPEN, got %+v", payload)
	}

	// /health exposes circuit_breaker_state == OPEN
	hReq := httptest.NewRequest(http.MethodGet, "/health", nil)
	hRec := httptest.NewRecorder()
	router.ServeHTTP(hRec, hReq)
	if hRec.Code != http.StatusOK {
		t.Fatalf("expected /health 200, got %d", hRec.Code)
	}
	var healthBody map[string]any
	_ = json.Unmarshal(hRec.Body.Bytes(), &healthBody)
	if healthBody["circuit_breaker_state"] != "OPEN" {
		t.Fatalf("expected circuit_breaker_state=OPEN, got %+v", healthBody)
	}
}

func TestHTTPHandler_ResourceExhaustedReturns409(t *testing.T) {
	svc := service.NewBookingService(stubBookingRepo{}, failingFlightClient{
		err: status.Error(codes.ResourceExhausted, "insufficient available seats"),
	}, nil)
	h := NewHTTPHandler(svc, fixedCBState{state: grpcclient.StateClosed}, nil)
	router := h.Router()

	body := bytes.NewBufferString(`{
		"user_id": "u1",
		"flight_id": "11111111-1111-1111-1111-111111111105",
		"passenger_name": "Ivan",
		"passenger_email": "ivan@example.com",
		"seat_count": 5
	}`)
	req := httptest.NewRequest(http.MethodPost, "/bookings", body)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected HTTP 409 for ResourceExhausted, got %d (%s)", rec.Code, rec.Body.String())
	}
}
