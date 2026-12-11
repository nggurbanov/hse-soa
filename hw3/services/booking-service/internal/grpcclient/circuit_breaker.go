package grpcclient

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type CircuitState string

const (
	StateClosed   CircuitState = "CLOSED"
	StateOpen     CircuitState = "OPEN"
	StateHalfOpen CircuitState = "HALF_OPEN"
)

type circuitOpenError struct{}

func (circuitOpenError) Error() string {
	return "circuit breaker is open: flight service temporarily unavailable"
}

func (circuitOpenError) GRPCStatus() *status.Status {
	return status.New(codes.Unavailable, "circuit breaker is open: flight service temporarily unavailable")
}

// ErrCircuitOpen is returned when the circuit breaker rejects a call fast-fail without calling upstream.
var ErrCircuitOpen error = circuitOpenError{}

type CircuitBreakerConfig struct {
	FailureThreshold int
	OpenTimeout      time.Duration
	WindowSize       time.Duration
	Now              func() time.Time
	Logger           *slog.Logger
}

func (c CircuitBreakerConfig) withDefaults() CircuitBreakerConfig {
	if c.FailureThreshold <= 0 {
		c.FailureThreshold = 5
	}
	if c.OpenTimeout <= 0 {
		c.OpenTimeout = 15 * time.Second
	}
	if c.WindowSize <= 0 {
		c.WindowSize = 60 * time.Second
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// IsCircuitBreakerFailure returns true ONLY for upstream availability / infrastructure errors:
// Unavailable, DeadlineExceeded, Internal, Unknown.
// Business/domain errors (NotFound, InvalidArgument, ResourceExhausted, FailedPrecondition,
// Unauthenticated, PermissionDenied, AlreadyExists, Canceled) do NOT trip the breaker.
func IsCircuitBreakerFailure(err error) bool {
	if err == nil || errors.Is(err, ErrCircuitOpen) {
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.Unknown:
		return true
	default:
		return false
	}
}

// CircuitBreaker implements a sliding-window CLOSED -> OPEN -> HALF_OPEN -> CLOSED/OPEN FSM
// strictly at the gRPC UnaryClientInterceptor layer.
type CircuitBreaker struct {
	cfg CircuitBreakerConfig

	mu               sync.Mutex
	state            CircuitState
	failures         []time.Time
	openedAt         time.Time
	halfOpenInFlight bool
}

func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	return &CircuitBreaker{
		cfg:   cfg.withDefaults(),
		state: StateClosed,
	}
}

func (cb *CircuitBreaker) State() CircuitState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

func (cb *CircuitBreaker) UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		probe, err := cb.beforeCall(method)
		if err != nil {
			return err
		}

		completed := false
		defer func() {
			if !completed && probe {
				cb.afterCall(method, true, status.Error(codes.Internal, "panic during half-open probe"))
			}
		}()

		callErr := invoker(ctx, method, req, reply, cc, opts...)
		completed = true
		cb.afterCall(method, probe, callErr)
		return callErr
	}
}

func (cb *CircuitBreaker) beforeCall(method string) (isHalfOpenProbe bool, err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.cfg.Now()

	switch cb.state {
	case StateClosed:
		return false, nil

	case StateOpen:
		if now.Sub(cb.openedAt) >= cb.cfg.OpenTimeout {
			cb.transitionLocked(StateHalfOpen, method, "open_timeout_elapsed", 0)
			cb.halfOpenInFlight = true
			return true, nil
		}
		cb.cfg.Logger.Warn("circuit_breaker_rejected",
			"state", cb.state,
			"method", method,
			"retry_after_ms", (cb.cfg.OpenTimeout - now.Sub(cb.openedAt)).Milliseconds(),
		)
		return false, ErrCircuitOpen

	case StateHalfOpen:
		if cb.halfOpenInFlight {
			cb.cfg.Logger.Warn("circuit_breaker_rejected",
				"state", cb.state,
				"method", method,
				"reason", "half_open_probe_in_flight",
			)
			return false, ErrCircuitOpen
		}
		cb.halfOpenInFlight = true
		return true, nil

	default:
		return false, nil
	}
}

func (cb *CircuitBreaker) afterCall(method string, isHalfOpenProbe bool, callErr error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.cfg.Now()
	isFailure := IsCircuitBreakerFailure(callErr)

	if isHalfOpenProbe || cb.state == StateHalfOpen {
		cb.halfOpenInFlight = false
		if isFailure {
			cb.openedAt = now
			cb.failures = nil
			cb.transitionLocked(StateOpen, method, "half_open_probe_failed", 1)
			return
		}
		cb.failures = nil
		cb.transitionLocked(StateClosed, method, "half_open_probe_succeeded", 0)
		return
	}

	if cb.state != StateClosed {
		return
	}

	cb.pruneLocked(now)
	if !isFailure {
		return
	}

	cb.failures = append(cb.failures, now)
	if len(cb.failures) >= cb.cfg.FailureThreshold {
		count := len(cb.failures)
		cb.openedAt = now
		cb.failures = nil
		cb.transitionLocked(StateOpen, method, "failure_threshold_reached", count)
	}
}

func (cb *CircuitBreaker) pruneLocked(now time.Time) {
	cutoff := now.Add(-cb.cfg.WindowSize)
	idx := 0
	for idx < len(cb.failures) && cb.failures[idx].Before(cutoff) {
		idx++
	}
	if idx > 0 {
		cb.failures = append([]time.Time(nil), cb.failures[idx:]...)
	}
}

func (cb *CircuitBreaker) transitionLocked(next CircuitState, method, reason string, failures int) {
	prev := cb.state
	cb.state = next
	cb.cfg.Logger.Warn("circuit_breaker_state_changed",
		"from", prev,
		"to", next,
		"method", method,
		"reason", reason,
		"failures_in_window", failures,
		"failure_threshold", cb.cfg.FailureThreshold,
		"open_timeout", cb.cfg.OpenTimeout.String(),
		"window_size", cb.cfg.WindowSize.String(),
	)
}
