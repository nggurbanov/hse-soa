package config

import (
	"os"
	"strings"
	"time"
)

type Config struct {
	GRPCPort              string
	DatabaseURL           string
	GRPCAPIKey            string
	RedisSentinelAddrs    []string
	RedisMasterName       string
	RedisAddr             string
	RedisPassword         string
	RedisSentinelPassword string
	RedisCacheTTL         time.Duration
	RedisDialTimeout      time.Duration
	RedisReadTimeout      time.Duration
	RedisWriteTimeout     time.Duration
	LogLevel              string
}

func Load() Config {
	return Config{
		GRPCPort:              getEnv("GRPC_PORT", "50051"),
		DatabaseURL:           getEnv("DATABASE_URL", "postgres://flight:flight@localhost:5434/flight_db?sslmode=disable"),
		GRPCAPIKey:            getEnv("GRPC_API_KEY", "dev-secret-api-key"),
		RedisSentinelAddrs:    parseCSV(os.Getenv("REDIS_SENTINEL_ADDRS")),
		RedisMasterName:       getEnv("REDIS_MASTER_NAME", "mymaster"),
		RedisAddr:             os.Getenv("REDIS_ADDR"),
		RedisPassword:         os.Getenv("REDIS_PASSWORD"),
		RedisSentinelPassword: os.Getenv("REDIS_SENTINEL_PASSWORD"),
		RedisCacheTTL:         getDuration("REDIS_CACHE_TTL", 5*time.Minute),
		RedisDialTimeout:      getDuration("REDIS_DIAL_TIMEOUT", 2*time.Second),
		RedisReadTimeout:      getDuration("REDIS_READ_TIMEOUT", 1*time.Second),
		RedisWriteTimeout:     getDuration("REDIS_WRITE_TIMEOUT", 1*time.Second),
		LogLevel:              getEnv("LOG_LEVEL", "info"),
	}
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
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

func parseCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
