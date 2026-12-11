package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"soa-hw3/services/booking-service/internal/config"
	"soa-hw3/services/booking-service/internal/db"
	"soa-hw3/services/booking-service/internal/grpcclient"
	"soa-hw3/services/booking-service/internal/handler"
	"soa-hw3/services/booking-service/internal/repository"
	"soa-hw3/services/booking-service/internal/service"
	"soa-hw3/services/booking-service/migrations"
)

func main() {
	healthcheck := flag.Bool("healthcheck", false, "run HTTP health check against local server and exit")
	flag.Parse()

	cfg := config.Load()
	if *healthcheck {
		if err := runHealthcheck(cfg.Port); err != nil {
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
		logger.Error("failed to connect to booking-db", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := db.RunMigrations(ctx, pool, migrations.FS, logger); err != nil {
		logger.Error("failed to apply booking-db migrations", "error", err)
		os.Exit(1)
	}

	flightClient, grpcConn, cb, err := grpcclient.NewFlightServiceClient(cfg, logger)
	if err != nil {
		logger.Error("failed to initialize flight-service gRPC client", "error", err)
		os.Exit(1)
	}
	defer func() { _ = grpcConn.Close() }()

	repo := repository.NewPostgresBookingRepository(pool)
	bookingSvc := service.NewBookingService(repo, flightClient, logger)
	httpHandler := handler.NewHTTPHandler(bookingSvc, cb, logger)

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           httpHandler.Router(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		logger.Info("shutting down booking-service HTTP server")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	logger.Info("booking-service listening",
		"addr", srv.Addr,
		"flight_service_addr", cfg.FlightServiceAddr,
		"cb_failure_threshold", cfg.CBFailureThreshold,
		"cb_open_timeout", cfg.CBOpenTimeout.String(),
		"cb_window_size", cfg.CBWindowSize.String(),
		"retry_max_attempts", cfg.GRPCRetryMaxAttempts,
	)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("http server error", "error", err)
		os.Exit(1)
	}
}

func runHealthcheck(port string) error {
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://127.0.0.1:" + port + "/health")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected health status code: %d", resp.StatusCode)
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
