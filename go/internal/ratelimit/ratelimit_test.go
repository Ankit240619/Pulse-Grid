package ratelimit

import (
	"context"
	"os"
	"testing"

	"github.com/redis/go-redis/v9"

	"pulsegrid/internal/testenv"
)

// Integration test: runs against REDIS_ADDR (e.g. the compose stack's
// localhost:16379) and is skipped when Redis is unreachable.
func TestLimiter(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:16379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		testenv.Unavailable(t, "redis unavailable at %s: %v", addr, err)
	}
	l := New(rdb, 1, 10) // 1 token/s, burst 10
	l.prefix = "rl:test:" + t.Name() + ":"
	t.Cleanup(func() { rdb.Del(ctx, l.prefix+"c1") })

	r, err := l.Allow(ctx, "c1", 6)
	if err != nil || !r.Allowed || r.Remaining != 4 {
		t.Fatalf("first take: %+v %v", r, err)
	}
	r, _ = l.Allow(ctx, "c1", 6)
	if r.Allowed {
		t.Fatalf("second take should be limited: %+v", r)
	}
	if r.RetryAfter <= 0 {
		t.Fatalf("expected Retry-After, got %v", r.RetryAfter)
	}
	r, _ = l.Allow(ctx, "c1", 4)
	if !r.Allowed {
		t.Fatalf("remaining tokens should be usable: %+v", r)
	}
}
