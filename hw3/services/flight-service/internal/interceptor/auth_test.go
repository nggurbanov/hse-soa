package interceptor

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	flightv1 "soa-hw3/gen/flight/v1"
)

type okFlightServer struct {
	flightv1.UnimplementedFlightServiceServer
}

func (okFlightServer) GetFlight(ctx context.Context, req *flightv1.GetFlightRequest) (*flightv1.GetFlightResponse, error) {
	return &flightv1.GetFlightResponse{Flight: &flightv1.Flight{Id: req.GetFlightId()}}, nil
}

func (okFlightServer) SearchFlights(ctx context.Context, req *flightv1.SearchFlightsRequest) (*flightv1.SearchFlightsResponse, error) {
	return &flightv1.SearchFlightsResponse{}, nil
}

func (okFlightServer) ReserveSeats(ctx context.Context, req *flightv1.ReserveSeatsRequest) (*flightv1.ReserveSeatsResponse, error) {
	return &flightv1.ReserveSeatsResponse{}, nil
}

func (okFlightServer) ReleaseReservation(ctx context.Context, req *flightv1.ReleaseReservationRequest) (*flightv1.ReleaseReservationResponse, error) {
	return &flightv1.ReleaseReservationResponse{}, nil
}

func (okFlightServer) UpdateFlight(ctx context.Context, req *flightv1.UpdateFlightRequest) (*flightv1.UpdateFlightResponse, error) {
	return &flightv1.UpdateFlightResponse{}, nil
}

func TestAPIKeyUnaryServerInterceptor(t *testing.T) {
	const expectedKey = "super-secret-hw3-key"

	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer(grpc.UnaryInterceptor(APIKeyUnaryServerInterceptor(expectedKey, nil)))
	flightv1.RegisterFlightServiceServer(srv, okFlightServer{})
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, hs)

	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := flightv1.NewFlightServiceClient(conn)
	healthClient := healthpb.NewHealthClient(conn)

	// 1. Missing API key -> Unauthenticated on ALL FlightService RPCs.
	_, err = client.GetFlight(context.Background(), &flightv1.GetFlightRequest{FlightId: "1"})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("GetFlight without key: expected Unauthenticated, got %v", err)
	}
	_, err = client.SearchFlights(context.Background(), &flightv1.SearchFlightsRequest{Origin: "SVO", Destination: "LED"})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("SearchFlights without key: expected Unauthenticated, got %v", err)
	}
	_, err = client.ReserveSeats(context.Background(), &flightv1.ReserveSeatsRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("ReserveSeats without key: expected Unauthenticated, got %v", err)
	}
	_, err = client.ReleaseReservation(context.Background(), &flightv1.ReleaseReservationRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("ReleaseReservation without key: expected Unauthenticated, got %v", err)
	}
	_, err = client.UpdateFlight(context.Background(), &flightv1.UpdateFlightRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("UpdateFlight without key: expected Unauthenticated, got %v", err)
	}

	// 2. Wrong API key -> Unauthenticated.
	badCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(APIKeyMetadataHeader, "wrong-key"))
	_, err = client.GetFlight(badCtx, &flightv1.GetFlightRequest{FlightId: "1"})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("GetFlight with wrong key: expected Unauthenticated, got %v", err)
	}

	// 3. Valid API key -> OK.
	goodCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(APIKeyMetadataHeader, expectedKey))
	resp, err := client.GetFlight(goodCtx, &flightv1.GetFlightRequest{FlightId: "1"})
	if err != nil || resp.GetFlight().GetId() != "1" {
		t.Fatalf("GetFlight with valid key failed: resp=%v err=%v", resp, err)
	}

	// 4. gRPC Health probe works without API key.
	hResp, err := healthClient.Check(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil || hResp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("health check failed: resp=%v err=%v", hResp, err)
	}
}
