package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Port                       string
	DatabaseURL                string
	FlightServiceAddr          string
	GRPCAPIKey                 string
	GRPCCallTimeout            time.Duration
	GRPCRetryMaxAttempts       int
	GRPCRetryInitialBackoff    time.Duration
	GRPCRetryBackoffMultiplier float64
	CBFailureThreshold         int
	CBOpenTimeout              time.Duration
	CBWindowSize               time.Duration
	LogLevel                   string
}

func Load() Config {
	return Config{
		Port:                       getEnv("PORT", "8083"),
		DatabaseURL:                getEnv("DATABASE_URL", "postgres://booking:booking@localhost:5433/booking_db?sslmode=disable"),
		FlightServiceAddr:          getEnv("FLIGHT_SERVICE_ADDR", "localhost:50051"),
		GRPCAPIKey:                 getEnv("GRPC_API_KEY", "dev-secret-api-key"),
		GRPCCallTimeout:            getDuration("GRPC_CALL_TIMEOUT", 2*time.Second),
		GRPCRetryMaxAttempts:       getInt("GRPC_RETRY_MAX_ATTEMPTS", 3),
		GRPCRetryInitialBackoff:    getDuration("GRPC_RETRY_INITIAL_BACKOFF", 100*time.Millisecond),
		GRPCRetryBackoffMultiplier: getFloat("GRPC_RETRY_BACKOFF_MULTIPLIER", 2.0),
		CBFailureThreshold:         getInt("CB_FAILURE_THRESHOLD", 5),
		CBOpenTimeout:              getDuration("CB_OPEN_TIMEOUT", 15*time.Second),
		CBWindowSize:               getDuration("CB_WINDOW_SIZE", 60*time.Second),
		LogLevel:                   getEnv("LOG_LEVEL", "info"),
	}
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

func getInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func getFloat(key string, fallback float64) float64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f <= 0 {
		return fallback
	}
	return f
}

func getDuration(key string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}
