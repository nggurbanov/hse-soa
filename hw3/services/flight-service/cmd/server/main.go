package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	flightv1 "soa-hw3/gen/flight/v1"
	"soa-hw3/services/flight-service/internal/cache"
	"soa-hw3/services/flight-service/internal/config"
	"soa-hw3/services/flight-service/internal/db"
	"soa-hw3/services/flight-service/internal/interceptor"
	"soa-hw3/services/flight-service/internal/repository"
	"soa-hw3/services/flight-service/internal/service"
	"soa-hw3/services/flight-service/migrations"
)

func main() {
	healthcheck := flag.Bool("healthcheck", false, "run gRPC health probe against local server and exit")
	flag.Parse()

	cfg := config.Load()
	if *healthcheck {
		if err := runHealthcheck(cfg.GRPCPort); err != nil {
			fmt.Fprintf(os.Stderr, "healthcheck failed: %v\n", err)
			os.Exit(1)
		}
		os.Exit(0)
	}

	logger := newLogger(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.ConnectWithRetry(ctx, cfg.DatabaseURL, logger)
	if err != nil {
		logger.Error("failed to connect to flight-db", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := db.RunMigrations(ctx, pool, migrations.FS, logger); err != nil {
		logger.Error("failed to apply flight-db migrations", "error", err)
		os.Exit(1)
	}

	flightCache := cache.NewRedisFlightCache(cfg, logger)
	defer func() { _ = flightCache.Close() }()

	pingCtx, pingCancel := context.WithTimeout(ctx, 3*time.Second)
	if err := flightCache.Ping(pingCtx); err != nil {
		logger.Warn("redis ping failed at startup; continuing with graceful DB fallback", "error", err)
	} else {
		logger.Info("redis cache connected")
	}
	pingCancel()

	repo := repository.NewPostgresFlightRepository(pool)
	flightSvc := service.NewFlightGRPCService(repo, flightCache, logger)

	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			interceptor.LoggingUnaryServerInterceptor(logger),
			interceptor.APIKeyUnaryServerInterceptor(cfg.GRPCAPIKey, logger),
		),
	)

	flightv1.RegisterFlightServiceServer(grpcServer, flightSvc)

	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus(flightv1.FlightService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcServer, healthServer)

	reflection.Register(grpcServer)

	addr := ":" + cfg.GRPCPort
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Error("failed to listen", "addr", addr, "error", err)
		os.Exit(1)
	}

	go func() {
		<-ctx.Done()
		logger.Info("shutting down flight-service gRPC server")
		healthServer.Shutdown()
		grpcServer.GracefulStop()
	}()

	logger.Info("flight-service listening", "addr", addr)
	if err := grpcServer.Serve(lis); err != nil {
		logger.Error("grpc server error", "error", err)
		os.Exit(1)
	}
}

func runHealthcheck(port string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	conn, err := grpc.NewClient(
		"127.0.0.1:"+port,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	resp, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		return err
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		return fmt.Errorf("unexpected health status: %s", resp.GetStatus())
	}
	return nil
}

func newLogger(levelStr string) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(strings.TrimSpace(levelStr)) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
}
