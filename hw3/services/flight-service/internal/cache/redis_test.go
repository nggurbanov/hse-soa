package cache

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"soa-hw3/services/flight-service/internal/model"
)

func sampleFlight(id uuid.UUID, origin, dest string, seats int32, price int64) model.Flight {
	return model.Flight{
		ID:              id,
		FlightNumber:    "SU-1001",
		AirlineCode:     "SU",
		AirlineName:     "Aeroflot",
		OriginIATA:      origin,
		OriginCity:      "Moscow",
		DestinationIATA: dest,
		DestinationCity: "Saint Petersburg",
		DepartureTime:   time.Date(2026, 6, 15, 8, 0, 0, 0, time.UTC),
		ArrivalTime:     time.Date(2026, 6, 15, 9, 30, 0, 0, time.UTC),
		TotalSeats:      150,
		AvailableSeats:  seats,
		PriceMinor:      price,
		Currency:        "RUB",
		Status:          model.FlightStatusScheduled,
	}
}

func TestRedisCache_FlightHitMissAndTTL(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	c := NewRedisFlightCacheWithClient(rdb, 5*time.Minute, logger)

	id := uuid.MustParse("11111111-1111-1111-1111-111111111101")
	f := sampleFlight(id, "SVO", "LED", 150, 550000)

	// First read -> miss
	if got, hit := c.GetFlight(context.Background(), id.String()); hit || got != nil {
		t.Fatalf("expected cache miss, got hit=%v flight=%v", hit, got)
	}
	if !strings.Contains(logBuf.String(), `"msg":"cache_miss"`) {
		t.Fatalf("expected cache_miss log, got: %s", logBuf.String())
	}

	// Set & read -> hit
	c.SetFlight(context.Background(), &f)
	got, hit := c.GetFlight(context.Background(), id.String())
	if !hit || got == nil {
		t.Fatalf("expected cache hit, got hit=%v", hit)
	}
	if got.ID != f.ID || got.AvailableSeats != 150 || got.PriceMinor != 550000 {
		t.Fatalf("cached flight mismatch: %+v", got)
	}
	if !strings.Contains(logBuf.String(), `"msg":"cache_hit"`) {
		t.Fatalf("expected cache_hit log, got: %s", logBuf.String())
	}

	// Verify exact key name and TTL expiration
	if !mr.Exists("flight:" + id.String()) {
		t.Fatalf("expected redis key flight:%s to exist", id)
	}
	mr.FastForward(6 * time.Minute)
	if _, hit := c.GetFlight(context.Background(), id.String()); hit {
		t.Fatalf("expected cache miss after TTL expiry")
	}
}

func TestRedisCache_SearchAndTargetedInvalidation(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	c := NewRedisFlightCacheWithClient(rdb, 5*time.Minute, nil)
	id1 := uuid.MustParse("11111111-1111-1111-1111-111111111101")
	id2 := uuid.MustParse("11111111-1111-1111-1111-111111111104")

	fSVOLED := sampleFlight(id1, "SVO", "LED", 150, 550000)
	fSVOAER := sampleFlight(id2, "SVO", "AER", 180, 890000)

	c.SetFlight(context.Background(), &fSVOLED)
	c.SetSearch(context.Background(), "SVO", "LED", "2026-06-15", []model.Flight{fSVOLED})
	c.SetSearch(context.Background(), "SVO", "LED", "all", []model.Flight{fSVOLED})
	c.SetSearch(context.Background(), "SVO", "AER", "2026-06-16", []model.Flight{fSVOAER})

	// Invalidate SVO->LED flight
	c.InvalidateFlight(context.Background(), id1.String(), "SVO", "LED")

	if _, hit := c.GetFlight(context.Background(), id1.String()); hit {
		t.Fatal("expected flight:{id1} to be invalidated")
	}
	if _, hit := c.GetSearch(context.Background(), "SVO", "LED", "2026-06-15"); hit {
		t.Fatal("expected search:SVO:LED:2026-06-15 to be invalidated")
	}
	if _, hit := c.GetSearch(context.Background(), "SVO", "LED", "all"); hit {
		t.Fatal("expected search:SVO:LED:all to be invalidated")
	}
	// Unrelated route cache entry must remain intact
	if got, hit := c.GetSearch(context.Background(), "SVO", "AER", "2026-06-16"); !hit || len(got) != 1 {
		t.Fatalf("expected unrelated search:SVO:AER:2026-06-16 to stay cached, hit=%v len=%d", hit, len(got))
	}
}

func TestRedisCache_GracefulFallbackWhenRedisDown(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{
		Addr:        mr.Addr(),
		DialTimeout: 100 * time.Millisecond,
		ReadTimeout: 100 * time.Millisecond,
		MaxRetries:  0,
	})
	t.Cleanup(func() { _ = rdb.Close() })

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	c := NewRedisFlightCacheWithClient(rdb, 5*time.Minute, logger)

	// Shut down Redis to simulate outage.
	mr.Close()

	id := uuid.MustParse("11111111-1111-1111-1111-111111111101")
	f := sampleFlight(id, "SVO", "LED", 150, 550000)

	// None of these may panic or block; reads fall back to DB cleanly.
	if got, hit := c.GetFlight(context.Background(), id.String()); hit || got != nil {
		t.Fatalf("expected graceful miss when Redis down, got hit=%v", hit)
	}
	if got, hit := c.GetSearch(context.Background(), "SVO", "LED", "2026-06-15"); hit || got != nil {
		t.Fatalf("expected graceful search miss when Redis down, got hit=%v", hit)
	}
	c.SetFlight(context.Background(), &f)
	c.SetSearch(context.Background(), "SVO", "LED", "2026-06-15", []model.Flight{f})
	c.InvalidateFlight(context.Background(), id.String(), "SVO", "LED")

	if !strings.Contains(logBuf.String(), `"msg":"cache_error"`) || !strings.Contains(logBuf.String(), `"fallback":"db"`) {
		t.Fatalf("expected cache_error fallback=db logs, got:\n%s", logBuf.String())
	}
}
