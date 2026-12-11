package grpcclient

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type RetryConfig struct {
	MaxAttempts       int
	InitialBackoff    time.Duration
	BackoffMultiplier float64
	AttemptTimeout    time.Duration
	Sleep             func(ctx context.Context, d time.Duration) error
	Logger            *slog.Logger
}

func (c RetryConfig) withDefaults() RetryConfig {
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 3
	}
	if c.InitialBackoff <= 0 {
		c.InitialBackoff = 100 * time.Millisecond
	}
	if c.BackoffMultiplier <= 0 {
		c.BackoffMultiplier = 2.0
	}
	if c.Sleep == nil {
		c.Sleep = defaultSleep
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// BackoffDuration returns the exponential backoff delay for a 0-based retry index:
// 0 -> 100ms, 1 -> 200ms, 2 -> 400ms (with default settings).
func (c RetryConfig) BackoffDuration(retryIndex int) time.Duration {
	cfg := c.withDefaults()
	factor := math.Pow(cfg.BackoffMultiplier, float64(retryIndex))
	return time.Duration(float64(cfg.InitialBackoff) * factor)
}

// IsRetryableError returns true ONLY for transient transport/timeout errors:
// codes.Unavailable and codes.DeadlineExceeded (and NEVER for Circuit Breaker Open).
func IsRetryableError(err error) bool {
	if err == nil || errors.Is(err, ErrCircuitOpen) {
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	default:
		return false
	}
}

// RetryUnaryClientInterceptor retries transient RPC failures with exponential backoff.
// All FlightService RPCs are safe to retry: reads are pure, ReserveSeats/ReleaseReservation
// are idempotent by booking_id, and UpdateFlight sets absolute values.
func RetryUnaryClientInterceptor(cfg RetryConfig) grpc.UnaryClientInterceptor {
	c := cfg.withDefaults()

	return func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		var lastErr error

		for attempt := 1; attempt <= c.MaxAttempts; attempt++ {
			attemptCtx := ctx
			var cancel context.CancelFunc
			if c.AttemptTimeout > 0 {
				attemptCtx, cancel = context.WithTimeout(ctx, c.AttemptTimeout)
			}

			err := invoker(attemptCtx, method, req, reply, cc, opts...)
			if cancel != nil {
				cancel()
			}
			if err == nil {
				return nil
			}
			lastErr = err

			// Stop immediately if error is non-retryable, circuit breaker is open,
			// parent context is done, or we exhausted all attempts.
			if !IsRetryableError(err) || attempt == c.MaxAttempts || ctx.Err() != nil {
				return err
			}

			delay := c.BackoffDuration(attempt - 1)
			c.Logger.Warn("grpc_retry_attempt",
				"method", method,
				"attempt", attempt,
				"max_attempts", c.MaxAttempts,
				"code", status.Code(err).String(),
				"backoff_ms", delay.Milliseconds(),
			)

			if sleepErr := c.Sleep(ctx, delay); sleepErr != nil {
				return lastErr
			}
		}

		return lastErr
	}
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
