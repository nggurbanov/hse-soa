package grpcclient

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const APIKeyMetadataHeader = "x-api-key"

// APIKeyUnaryClientInterceptor attaches the x-api-key gRPC metadata header to every outgoing unary RPC.
func APIKeyUnaryClientInterceptor(apiKey string) grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		if apiKey != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, APIKeyMetadataHeader, apiKey)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}
