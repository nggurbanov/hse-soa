package grpcclient

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestCircuitBreakerFSM_ClosedToOpenToHalfOpenToClosed(t *testing.T) {
	clock := newFakeClock(time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC))
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 3,
		OpenTimeout:      15 * time.Second,
		WindowSize:       60 * time.Second,
		Now:              clock.Now,
		Logger:           logger,
	})
	interceptor := cb.UnaryClientInterceptor()

	// Business errors must NEVER trip the breaker even if > FailureThreshold.
	businessErrs := []error{
		status.Error(codes.NotFound, "not found"),
		status.Error(codes.InvalidArgument, "bad arg"),
		status.Error(codes.ResourceExhausted, "no seats"),
		status.Error(codes.FailedPrecondition, "not scheduled"),
		status.Error(codes.Unauthenticated, "bad key"),
	}
	for _, bErr := range businessErrs {
		err := interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil,
			func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
				return bErr
			})
		if !errors.Is(err, bErr) {
			t.Fatalf("expected error %v, got %v", bErr, err)
		}
		if cb.State() != StateClosed {
			t.Fatalf("business error %v unexpectedly tripped circuit breaker to %s", bErr, cb.State())
		}
	}

	// 3 infra failures trip CLOSED -> OPEN.
	infraErrs := []error{
		status.Error(codes.Unavailable, "down"),
		status.Error(codes.DeadlineExceeded, "timeout"),
		status.Error(codes.Internal, "internal"),
	}
	for i, iErr := range infraErrs {
		_ = interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil,
			func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
				return iErr
			})
		if i < 2 && cb.State() != StateClosed {
			t.Fatalf("expected CLOSED after %d failures, got %s", i+1, cb.State())
		}
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN after 3 infra failures, got %s", cb.State())
	}

	// While OPEN (< 15s), calls must fail fast without hitting invoker.
	invokerCalls := 0
	clock.Advance(10 * time.Second)
	err := interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			invokerCalls++
			return nil
		})
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected gRPC code Unavailable for ErrCircuitOpen, got %s", status.Code(err))
	}
	if invokerCalls != 0 {
		t.Fatalf("expected 0 invoker calls while OPEN, got %d", invokerCalls)
	}

	// After OpenTimeout (15s), first call enters HALF_OPEN and runs as probe;
	// concurrent second call while probe is in-flight must still fail fast.
	clock.Advance(6 * time.Second)
	probeEntered := make(chan struct{})
	releaseProbe := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	var probeErr error
	go func() {
		defer wg.Done()
		probeErr = interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil,
			func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
				close(probeEntered)
				<-releaseProbe
				return nil
			})
	}()

	<-probeEntered
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected HALF_OPEN while probe in-flight, got %s", cb.State())
	}

	concurrentErr := interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			t.Error("concurrent request should not invoke upstream while half-open probe is in flight")
			return nil
		})
	if !errors.Is(concurrentErr, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen for concurrent call in HALF_OPEN, got %v", concurrentErr)
	}

	close(releaseProbe)
	wg.Wait()

	if probeErr != nil {
		t.Fatalf("expected probe to succeed, got %v", probeErr)
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED after successful probe, got %s", cb.State())
	}

	logs := logBuf.String()
	for _, needle := range []string{`"from":"CLOSED","to":"OPEN"`, `"from":"OPEN","to":"HALF_OPEN"`, `"from":"HALF_OPEN","to":"CLOSED"`} {
		if !strings.Contains(logs, needle) {
			t.Errorf("expected transition log containing %s, got logs:\n%s", needle, logs)
		}
	}
}

func TestCircuitBreakerFSM_HalfOpenProbeFailsReturnsToOpen(t *testing.T) {
	clock := newFakeClock(time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC))
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 2,
		OpenTimeout:      15 * time.Second,
		WindowSize:       60 * time.Second,
		Now:              clock.Now,
	})
	interceptor := cb.UnaryClientInterceptor()

	failInvoker := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
		return status.Error(codes.Unavailable, "still down")
	}

	_ = interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil, failInvoker)
	_ = interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil, failInvoker)
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN, got %s", cb.State())
	}

	// Move past timeout so probe runs and fails -> should return to OPEN and reset timeout.
	clock.Advance(15 * time.Second)
	err := interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil, failInvoker)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable from failed probe, got %v", err)
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN after failed probe, got %s", cb.State())
	}

	// Immediately after failed probe, must reject fast again.
	clock.Advance(5 * time.Second)
	called := false
	err = interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			called = true
			return nil
		})
	if !errors.Is(err, ErrCircuitOpen) || called {
		t.Fatalf("expected fast-fail ErrCircuitOpen after failed probe, err=%v called=%v", err, called)
	}
}

func TestCircuitBreakerFSM_HalfOpenBusinessErrorClosesCircuit(t *testing.T) {
	clock := newFakeClock(time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC))
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 1,
		OpenTimeout:      10 * time.Second,
		WindowSize:       60 * time.Second,
		Now:              clock.Now,
	})
	interceptor := cb.UnaryClientInterceptor()

	_ = interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			return status.Error(codes.Unavailable, "down")
		})
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN, got %s", cb.State())
	}

	clock.Advance(10 * time.Second)
	err := interceptor(context.Background(), "/flight.v1.FlightService/GetFlight", nil, nil, nil,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			return status.Error(codes.NotFound, "flight does not exist")
		})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound, got %v", err)
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED after business error probe (upstream responded), got %s", cb.State())
	}
}

func TestCircuitBreakerSlidingWindowExpiry(t *testing.T) {
	clock := newFakeClock(time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC))
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 3,
		OpenTimeout:      15 * time.Second,
		WindowSize:       60 * time.Second,
		Now:              clock.Now,
	})
	interceptor := cb.UnaryClientInterceptor()
	failInvoker := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
		return status.Error(codes.Unavailable, "err")
	}

	// 2 failures at t=0
	_ = interceptor(context.Background(), "/m", nil, nil, nil, failInvoker)
	_ = interceptor(context.Background(), "/m", nil, nil, nil, failInvoker)
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED, got %s", cb.State())
	}

	// Advance past 60s window; old failures expire.
	clock.Advance(61 * time.Second)
	_ = interceptor(context.Background(), "/m", nil, nil, nil, failInvoker)
	_ = interceptor(context.Background(), "/m", nil, nil, nil, failInvoker)
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED after window expiry with only 2 recent failures, got %s", cb.State())
	}

	// 3rd failure within the new window trips OPEN.
	_ = interceptor(context.Background(), "/m", nil, nil, nil, failInvoker)
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN on 3rd failure within window, got %s", cb.State())
	}
}
