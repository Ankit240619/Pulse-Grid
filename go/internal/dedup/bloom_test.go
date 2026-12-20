package dedup

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"pulsegrid/internal/testenv"
)

// Integration test against REDIS_ADDR (default: compose stack); skipped when
// Redis is unreachable.
func TestRotatingBloom(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:16379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		testenv.Unavailable(t, "redis unavailable: %v", err)
	}
	prefix := "test:bf:" + t.Name() + ":"
	b := New(rdb, Options{Prefix: prefix, Bucket: 10 * time.Minute, Window: time.Hour, ErrorRate: 0.001, Capacity: 1000})
	clock := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	b.now = func() time.Time { return clock }
	t.Cleanup(func() {
		keys, _ := rdb.Keys(ctx, prefix+"*").Result()
		if len(keys) > 0 {
			rdb.Del(ctx, keys...)
		}
	})

	// Lookups against buckets that don't exist yet must not error.
	got, err := b.MExists(ctx, []string{"a", "b"})
	if err != nil || got[0] || got[1] {
		t.Fatalf("empty filter: %v %v", got, err)
	}
	if err := b.MAdd(ctx, []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if err := b.MAdd(ctx, []string{"c"}); err != nil { // second add to existing bucket
		t.Fatal(err)
	}

	clock = clock.Add(55 * time.Minute) // still inside the 1h window
	got, _ = b.MExists(ctx, []string{"a", "b", "c"})
	if !got[0] || got[1] || !got[2] {
		t.Fatalf("within window: %v", got)
	}

	clock = clock.Add(30 * time.Minute) // 85 min later: bucket aged out of lookup
	got, _ = b.MExists(ctx, []string{"a"})
	if got[0] {
		t.Fatal("ids older than the window should not be found")
	}
	if ttl := rdb.TTL(ctx, b.key(clock.Add(-85*time.Minute))).Val(); ttl <= 0 {
		t.Fatalf("bucket key must have a TTL, got %v", ttl)
	}
}
