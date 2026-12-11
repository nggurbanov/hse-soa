package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"soa-hw3/services/flight-service/internal/config"
	"soa-hw3/services/flight-service/internal/model"
)

type FlightCache interface {
	GetFlight(ctx context.Context, flightID string) (*model.Flight, bool)
	SetFlight(ctx context.Context, flight *model.Flight)
	GetSearch(ctx context.Context, origin, destination, dateKey string) ([]model.Flight, bool)
	SetSearch(ctx context.Context, origin, destination, dateKey string, flights []model.Flight)
	InvalidateFlight(ctx context.Context, flightID, origin, destination string)
	Ping(ctx context.Context) error
	Close() error
}

// FlightKey returns the canonical cache key for a single flight: flight:{id}.
func FlightKey(id string) string {
	return "flight:" + strings.TrimSpace(id)
}

// SearchKey returns the canonical cache key for a route search: search:{origin}:{destination}:{date}.
func SearchKey(origin, destination, dateKey string) string {
	if strings.TrimSpace(dateKey) == "" {
		dateKey = "all"
	}
	return fmt.Sprintf("search:%s:%s:%s",
		strings.ToUpper(strings.TrimSpace(origin)),
		strings.ToUpper(strings.TrimSpace(destination)),
		strings.TrimSpace(dateKey),
	)
}

// SearchPattern returns the SCAN match pattern for invalidating all dates of a route.
func SearchPattern(origin, destination string) string {
	return fmt.Sprintf("search:%s:%s:*",
		strings.ToUpper(strings.TrimSpace(origin)),
		strings.ToUpper(strings.TrimSpace(destination)),
	)
}

type RedisFlightCache struct {
	client redis.UniversalClient
	ttl    time.Duration
	logger *slog.Logger
}

// NewRedisFlightCache builds a Sentinel-aware FailoverClient (preferred) or falls back
// to a single-node Redis client when REDIS_SENTINEL_ADDRS is unset.
func NewRedisFlightCache(cfg config.Config, logger *slog.Logger) *RedisFlightCache {
	if logger == nil {
		logger = slog.Default()
	}

	var client redis.UniversalClient
	switch {
	case len(cfg.RedisSentinelAddrs) > 0:
		logger.Info("initializing redis sentinel failover client",
			"master_name", cfg.RedisMasterName,
			"sentinel_addrs", cfg.RedisSentinelAddrs,
			"ttl", cfg.RedisCacheTTL.String(),
		)
		client = redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:       cfg.RedisMasterName,
			SentinelAddrs:    cfg.RedisSentinelAddrs,
			Password:         cfg.RedisPassword,
			SentinelPassword: cfg.RedisSentinelPassword,
			DialTimeout:      cfg.RedisDialTimeout,
			ReadTimeout:      cfg.RedisReadTimeout,
			WriteTimeout:     cfg.RedisWriteTimeout,
		})
	case strings.TrimSpace(cfg.RedisAddr) != "":
		logger.Info("initializing single-node redis client (fallback mode)",
			"addr", cfg.RedisAddr,
			"ttl", cfg.RedisCacheTTL.String(),
		)
		client = redis.NewClient(&redis.Options{
			Addr:         cfg.RedisAddr,
			Password:     cfg.RedisPassword,
			DialTimeout:  cfg.RedisDialTimeout,
			ReadTimeout:  cfg.RedisReadTimeout,
			WriteTimeout: cfg.RedisWriteTimeout,
		})
	default:
		logger.Warn("redis cache disabled: neither REDIS_SENTINEL_ADDRS nor REDIS_ADDR is set")
		return &RedisFlightCache{
			client: nil,
			ttl:    cfg.RedisCacheTTL,
			logger: logger,
		}
	}

	return NewRedisFlightCacheWithClient(client, cfg.RedisCacheTTL, logger)
}

// NewRedisFlightCacheWithClient constructs a cache backed by a pre-built UniversalClient (ideal for tests).
func NewRedisFlightCacheWithClient(client redis.UniversalClient, ttl time.Duration, logger *slog.Logger) *RedisFlightCache {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &RedisFlightCache{
		client: client,
		ttl:    ttl,
		logger: logger,
	}
}

func (c *RedisFlightCache) GetFlight(ctx context.Context, flightID string) (*model.Flight, bool) {
	if c == nil || c.client == nil {
		return nil, false
	}

	key := FlightKey(flightID)
	val, err := c.client.Get(ctx, key).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			c.logger.Info("cache_miss", "operation", "GetFlight", "key", key)
			return nil, false
		}
		c.logger.Warn("cache_error", "operation", "GetFlight", "key", key, "error", err, "fallback", "db")
		return nil, false
	}

	var flight model.Flight
	if err := json.Unmarshal([]byte(val), &flight); err != nil {
		c.logger.Warn("cache_corrupt_payload", "operation", "GetFlight", "key", key, "error", err, "fallback", "db")
		return nil, false
	}

	c.logger.Info("cache_hit", "operation", "GetFlight", "key", key)
	return &flight, true
}

func (c *RedisFlightCache) SetFlight(ctx context.Context, flight *model.Flight) {
	if c == nil || c.client == nil || flight == nil {
		return
	}

	key := FlightKey(flight.ID.String())
	payload, err := json.Marshal(flight)
	if err != nil {
		c.logger.Warn("cache_marshal_error", "operation", "SetFlight", "key", key, "error", err)
		return
	}

	if err := c.client.Set(ctx, key, payload, c.ttl).Err(); err != nil {
		c.logger.Warn("cache_error", "operation", "SetFlight", "key", key, "error", err)
		return
	}
	c.logger.Debug("cache_set", "operation", "SetFlight", "key", key, "ttl", c.ttl.String())
}

func (c *RedisFlightCache) GetSearch(ctx context.Context, origin, destination, dateKey string) ([]model.Flight, bool) {
	if c == nil || c.client == nil {
		return nil, false
	}

	key := SearchKey(origin, destination, dateKey)
	val, err := c.client.Get(ctx, key).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			c.logger.Info("cache_miss", "operation", "SearchFlights", "key", key)
			return nil, false
		}
		c.logger.Warn("cache_error", "operation", "SearchFlights", "key", key, "error", err, "fallback", "db")
		return nil, false
	}

	var flights []model.Flight
	if err := json.Unmarshal([]byte(val), &flights); err != nil {
		c.logger.Warn("cache_corrupt_payload", "operation", "SearchFlights", "key", key, "error", err, "fallback", "db")
		return nil, false
	}
	if flights == nil {
		flights = []model.Flight{}
	}

	c.logger.Info("cache_hit", "operation", "SearchFlights", "key", key, "count", len(flights))
	return flights, true
}

func (c *RedisFlightCache) SetSearch(ctx context.Context, origin, destination, dateKey string, flights []model.Flight) {
	if c == nil || c.client == nil {
		return
	}
	if flights == nil {
		flights = []model.Flight{}
	}

	key := SearchKey(origin, destination, dateKey)
	payload, err := json.Marshal(flights)
	if err != nil {
		c.logger.Warn("cache_marshal_error", "operation", "SetSearch", "key", key, "error", err)
		return
	}

	if err := c.client.Set(ctx, key, payload, c.ttl).Err(); err != nil {
		c.logger.Warn("cache_error", "operation", "SetSearch", "key", key, "error", err)
		return
	}
	c.logger.Debug("cache_set", "operation", "SetSearch", "key", key, "ttl", c.ttl.String(), "count", len(flights))
}

func (c *RedisFlightCache) InvalidateFlight(ctx context.Context, flightID, origin, destination string) {
	if c == nil || c.client == nil {
		return
	}

	keysToDelete := []string{FlightKey(flightID)}
	pattern := SearchPattern(origin, destination)

	var cursor uint64
	for {
		matched, nextCursor, err := c.client.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			c.logger.Warn("cache_error", "operation", "InvalidateFlightScan", "pattern", pattern, "error", err)
			break
		}
		keysToDelete = append(keysToDelete, matched...)
		cursor = nextCursor
		if cursor == 0 {
			break
		}
	}

	if err := c.client.Del(ctx, keysToDelete...).Err(); err != nil {
		c.logger.Warn("cache_error", "operation", "InvalidateFlightDel", "keys", keysToDelete, "error", err)
		return
	}

	c.logger.Info("cache_invalidated",
		"flight_key", FlightKey(flightID),
		"search_pattern", pattern,
		"deleted_keys", keysToDelete,
	)
}

func (c *RedisFlightCache) Ping(ctx context.Context) error {
	if c == nil || c.client == nil {
		return nil
	}
	return c.client.Ping(ctx).Err()
}

func (c *RedisFlightCache) Close() error {
	if c == nil || c.client == nil {
		return nil
	}
	return c.client.Close()
}
