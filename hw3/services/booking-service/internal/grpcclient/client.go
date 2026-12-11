package grpcclient

import (
	"fmt"
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	flightv1 "soa-hw3/gen/flight/v1"
	"soa-hw3/services/booking-service/internal/config"
)

// NewFlightServiceClient creates a gRPC FlightServiceClient wired with the exact interceptor chain:
// CircuitBreaker -> Retry -> Auth.
func NewFlightServiceClient(cfg config.Config, logger *slog.Logger) (flightv1.FlightServiceClient, *grpc.ClientConn, *CircuitBreaker, error) {
	if logger == nil {
		logger = slog.Default()
	}

	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: cfg.CBFailureThreshold,
		OpenTimeout:      cfg.CBOpenTimeout,
		WindowSize:       cfg.CBWindowSize,
		Logger:           logger,
	})

	retryInterceptor := RetryUnaryClientInterceptor(RetryConfig{
		MaxAttempts:       cfg.GRPCRetryMaxAttempts,
		InitialBackoff:    cfg.GRPCRetryInitialBackoff,
		BackoffMultiplier: cfg.GRPCRetryBackoffMultiplier,
		AttemptTimeout:    cfg.GRPCCallTimeout,
		Logger:            logger,
	})

	authInterceptor := APIKeyUnaryClientInterceptor(cfg.GRPCAPIKey)

	conn, err := grpc.NewClient(
		cfg.FlightServiceAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(
			cb.UnaryClientInterceptor(),
			retryInterceptor,
			authInterceptor,
		),
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("create flight-service grpc client: %w", err)
	}

	return flightv1.NewFlightServiceClient(conn), conn, cb, nil
}
