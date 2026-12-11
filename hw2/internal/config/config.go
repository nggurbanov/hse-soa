package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config holds runtime configuration loaded from environment variables.
type Config struct {
	Port                  string
	DatabaseURL           string
	JWTSecret             string
	JWTAccessTTL          time.Duration
	JWTRefreshTTL         time.Duration
	OrderRateLimitMinutes int
}

// Load reads configuration from environment variables with safe local defaults.
func Load() (Config, error) {
	cfg := Config{
		Port:                  getEnv("PORT", "8082"),
		DatabaseURL:           getEnv("DATABASE_URL", "postgres://marketplace:marketplace@localhost:5432/marketplace?sslmode=disable"),
		JWTSecret:             getEnv("JWT_SECRET", "dev-marketplace-secret-key-change-in-production"),
		JWTAccessTTL:          15 * time.Minute,
		JWTRefreshTTL:         7 * 24 * time.Hour,
		OrderRateLimitMinutes: 1,
	}

	if v := os.Getenv("JWT_ACCESS_TTL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("invalid JWT_ACCESS_TTL %q: %w", v, err)
		}
		cfg.JWTAccessTTL = d
	}

	if v := os.Getenv("JWT_REFRESH_TTL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("invalid JWT_REFRESH_TTL %q: %w", v, err)
		}
		cfg.JWTRefreshTTL = d
	}

	if v := os.Getenv("ORDER_RATE_LIMIT_MINUTES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return Config{}, fmt.Errorf("invalid ORDER_RATE_LIMIT_MINUTES %q: must be non-negative integer", v)
		}
		cfg.OrderRateLimitMinutes = n
	}

	return cfg, nil
}

// OrderRateLimitDuration returns the configured order cooldown duration.
func (c Config) OrderRateLimitDuration() time.Duration {
	return time.Duration(c.OrderRateLimitMinutes) * time.Minute
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
