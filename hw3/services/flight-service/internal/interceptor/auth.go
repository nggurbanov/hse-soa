package interceptor

import (
	"context"
	"crypto/subtle"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const APIKeyMetadataHeader = "x-api-key"

// APIKeyUnaryServerInterceptor enforces x-api-key gRPC metadata authentication on all FlightService RPCs.
// Standard gRPC health probes (/grpc.health.v1.Health/*) are exempted so container health checks work without secrets.
func APIKeyUnaryServerInterceptor(expectedKey string, logger *slog.Logger) grpc.UnaryServerInterceptor {
	if logger == nil {
		logger = slog.Default()
	}

	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return handler(ctx, req)
		}

		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			logger.Warn("grpc_auth_rejected", "method", info.FullMethod, "reason", "missing metadata")
			return nil, status.Error(codes.Unauthenticated, "missing x-api-key metadata")
		}

		values := md.Get(APIKeyMetadataHeader)
		if len(values) == 0 || values[0] == "" {
			logger.Warn("grpc_auth_rejected", "method", info.FullMethod, "reason", "missing api key")
			return nil, status.Error(codes.Unauthenticated, "missing x-api-key metadata")
		}

		provided := values[0]
		if subtle.ConstantTimeCompare([]byte(provided), []byte(expectedKey)) != 1 {
			logger.Warn("grpc_auth_rejected", "method", info.FullMethod, "reason", "invalid api key")
			return nil, status.Error(codes.Unauthenticated, "invalid x-api-key")
		}

		return handler(ctx, req)
	}
}

// LoggingUnaryServerInterceptor logs every incoming unary RPC with duration and status code.
func LoggingUnaryServerInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	if logger == nil {
		logger = slog.Default()
	}

	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		st := status.Convert(err)
		logger.Info("grpc_request",
			"method", info.FullMethod,
			"code", st.Code().String(),
			"duration_ms", time.Since(start).Milliseconds(),
		)
		return resp, err
	}
}
