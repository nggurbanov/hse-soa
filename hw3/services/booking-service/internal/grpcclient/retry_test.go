package grpcclient

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	flightv1 "soa-hw3/gen/flight/v1"
)

func TestRetryInterceptor_RetriesTransientErrorsWithExponentialBackoff(t *testing.T) {
	var sleeps []time.Duration
	interceptor := RetryUnaryClientInterceptor(RetryConfig{
		MaxAttempts:       3,
		InitialBackoff:    100 * time.Millisecond,
		BackoffMultiplier: 2.0,
		Sleep: func(ctx context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		},
	})

	attempts := 0
	err := interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			attempts++
			if attempts == 1 {
				return status.Error(codes.Unavailable, "transient 1")
			}
			if attempts == 2 {
				return status.Error(codes.DeadlineExceeded, "transient 2")
			}
			return nil
		})

	if err != nil {
		t.Fatalf("expected success on 3rd attempt, got %v", err)
	}
	if attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts)
	}
	wantSleeps := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}
	if len(sleeps) != len(wantSleeps) || sleeps[0] != wantSleeps[0] || sleeps[1] != wantSleeps[1] {
		t.Fatalf("expected backoff sleeps %v, got %v", wantSleeps, sleeps)
	}
}

func TestRetryInterceptor_BackoffSequence100_200_400(t *testing.T) {
	var sleeps []time.Duration
	cfg := RetryConfig{
		MaxAttempts:       4,
		InitialBackoff:    100 * time.Millisecond,
		BackoffMultiplier: 2.0,
		Sleep: func(ctx context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		},
	}
	interceptor := RetryUnaryClientInterceptor(cfg)

	attempts := 0
	err := interceptor(context.Background(), "/flight.v1.FlightService/ReserveSeats", nil, nil, nil,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			attempts++
			return status.Error(codes.Unavailable, "down")
		})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable, got %v", err)
	}
	if attempts != 4 {
		t.Fatalf("expected 4 attempts, got %d", attempts)
	}
	wantSleeps := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}
	for i, w := range wantSleeps {
		if i >= len(sleeps) || sleeps[i] != w {
			t.Fatalf("expected sleeps %v, got %v", wantSleeps, sleeps)
		}
	}
}

func TestRetryInterceptor_DoesNotRetryNonRetryableCodes(t *testing.T) {
	nonRetryable := []struct {
		name string
		err  error
	}{
		{"InvalidArgument", status.Error(codes.InvalidArgument, "bad")},
		{"NotFound", status.Error(codes.NotFound, "missing")},
		{"ResourceExhausted", status.Error(codes.ResourceExhausted, "no seats")},
		{"Unauthenticated", status.Error(codes.Unauthenticated, "bad key")},
		{"FailedPrecondition", status.Error(codes.FailedPrecondition, "conflict")},
		{"PermissionDenied", status.Error(codes.PermissionDenied, "denied")},
		{"Internal", status.Error(codes.Internal, "internal")},
		{"CircuitOpen", ErrCircuitOpen},
	}

	for _, tc := range nonRetryable {
		t.Run(tc.name, func(t *testing.T) {
			attempts := 0
			slept := 0
			interceptor := RetryUnaryClientInterceptor(RetryConfig{
				MaxAttempts:    3,
				InitialBackoff: 100 * time.Millisecond,
				Sleep: func(ctx context.Context, d time.Duration) error {
					slept++
					return nil
				},
			})

			err := interceptor(context.Background(), "/flight.v1.FlightService/ReserveSeats", nil, nil, nil,
				func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
					attempts++
					return tc.err
				})

			if !errors.Is(err, tc.err) {
				t.Fatalf("expected error %v, got %v", tc.err, err)
			}
			if attempts != 1 {
				t.Fatalf("expected 1 attempt (no retry) for %s, got %d", tc.name, attempts)
			}
			if slept != 0 {
				t.Fatalf("expected 0 sleeps for %s, got %d", tc.name, slept)
			}
		})
	}
}

type stubFlightServer struct {
	flightv1.UnimplementedFlightServiceServer
	calls       atomic.Int32
	failAll     atomic.Bool
	expectedKey string
}

func (s *stubFlightServer) GetFlight(ctx context.Context, req *flightv1.GetFlightRequest) (*flightv1.GetFlightResponse, error) {
	s.calls.Add(1)
	md, _ := metadata.FromIncomingContext(ctx)
	keys := md.Get(APIKeyMetadataHeader)
	if len(keys) == 0 || keys[0] != s.expectedKey {
		return nil, status.Error(codes.Unauthenticated, "invalid api key")
	}
	if s.failAll.Load() {
		return nil, status.Error(codes.Unavailable, "upstream down")
	}
	return &flightv1.GetFlightResponse{
		Flight: &flightv1.Flight{Id: req.GetFlightId(), FlightNumber: "SU-1001"},
	}, nil
}

func TestInterceptorChain_CircuitBreakerThenRetryThenAuth(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	stub := &stubFlightServer{expectedKey: "secret-key-123"}
	flightv1.RegisterFlightServiceServer(srv, stub)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	clock := newFakeClock(time.Now())
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 2,
		OpenTimeout:      15 * time.Second,
		WindowSize:       60 * time.Second,
		Now:              clock.Now,
	})
	retryInt := RetryUnaryClientInterceptor(RetryConfig{
		MaxAttempts:    3,
		InitialBackoff: time.Millisecond,
		Sleep:          func(ctx context.Context, d time.Duration) error { return nil },
	})
	authInt := APIKeyUnaryClientInterceptor("secret-key-123")

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(
			cb.UnaryClientInterceptor(),
			retryInt,
			authInt,
		),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := flightv1.NewFlightServiceClient(conn)

	// 1. Healthy call succeeds and attaches x-api-key.
	resp, err := client.GetFlight(context.Background(), &flightv1.GetFlightRequest{FlightId: "11111111-1111-1111-1111-111111111101"})
	if err != nil {
		t.Fatalf("expected healthy call to succeed, got %v", err)
	}
	if resp.GetFlight().GetFlightNumber() != "SU-1001" {
		t.Fatalf("unexpected flight number: %s", resp.GetFlight().GetFlightNumber())
	}

	// 2. Upstream starts failing -> 2 logical calls (each retried 3x = 6 server hits) trip CB to OPEN.
	stub.failAll.Store(true)
	stub.calls.Store(0)

	_, err = client.GetFlight(context.Background(), &flightv1.GetFlightRequest{FlightId: "11111111-1111-1111-1111-111111111101"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable on call 1, got %v", err)
	}
	_, err = client.GetFlight(context.Background(), &flightv1.GetFlightRequest{FlightId: "11111111-1111-1111-1111-111111111101"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable on call 2, got %v", err)
	}
	if got := stub.calls.Load(); got != 6 {
		t.Fatalf("expected 6 server hits (2 calls x 3 retries), got %d", got)
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected circuit breaker OPEN, got %s", cb.State())
	}

	// 3. While OPEN, next call MUST fail fast at CircuitBreaker without running Retry or hitting server.
	stub.calls.Store(0)
	_, err = client.GetFlight(context.Background(), &flightv1.GetFlightRequest{FlightId: "11111111-1111-1111-1111-111111111101"})
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}
	if got := stub.calls.Load(); got != 0 {
		t.Fatalf("expected 0 server hits while circuit OPEN, got %d", got)
	}

	// 4. Upstream recovers & OpenTimeout elapses -> HALF_OPEN probe succeeds -> CLOSED!
	stub.failAll.Store(false)
	clock.Advance(16 * time.Second)
	_, err = client.GetFlight(context.Background(), &flightv1.GetFlightRequest{FlightId: "11111111-1111-1111-1111-111111111101"})
	if err != nil {
		t.Fatalf("expected recovery probe to succeed, got %v", err)
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED after recovery, got %s", cb.State())
	}
}
